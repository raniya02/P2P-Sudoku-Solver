"""The sudoku application layer on top of the Kademlia node.

Roles a node can play (all at once):
  owner  — one of the k nodes closest to a *puzzle* id: stores the puzzle;
           the closest owner cleans it up, expands the first layers of the
           search tree and publishes the leaves as subtasks.  The owners are
           the root of the dead-end tree: when every first-layer branch has
           been reported dead, the puzzle is unsolvable.
  guard  — one of the k nodes closest to a *subtask* id: stores the task,
           hands it out on request, tracks its lease while it is assigned,
           and reopens it if the worker stops heartbeating.  Guards also
           track the task's children; when all of them are dead ends, they
           report the task dead to *its* parent's guards — dead-end
           information folds up the task tree to the puzzle owners
           (distributed termination detection a la Dijkstra-Scholten).
  worker — every node: when idle, looks up a random id, asks the alpha
           closest nodes for an open task.  A worker does NOT solve its
           subtask to completion: it propagates constraints and, if the
           branch is still open, expands the *next* x layers of the search
           tree and publishes the leaves as new subtasks ("split").  A branch
           that propagation completes is the solution; one that contradicts
           is reported exhausted.  A found solution is gossiped (flooded)
           through the whole network.
"""

import asyncio
import hashlib
import json
import logging
import os
import random
import threading
import time
from dataclasses import dataclass, field

from . import puzzle as pz
from .kademlia import KademliaNode
from .routing import short_id
from .rpc import RPCError

STATUS_RANK = {"open": 0, "assigned": 1, "done": 2}


def task_id_of(puzzle_id, assignments):
    """Deterministic subtask id: hash of puzzle id + branch assignments.
    Determinism makes a duplicated expansion idempotent (same ids, stores merge).
    """
    payload = format(puzzle_id, "040x") + json.dumps(assignments, separators=(",", ":"))
    return int.from_bytes(hashlib.sha1(payload.encode()).digest(), "big")


@dataclass
class Task:
    task_id: int
    puzzle_id: int
    grid: list          # the cleaned-up root puzzle
    assignments: list   # the branch: [[r, c, v], ...]
    parent_id: int = 0  # parent task id; the puzzle id for first-layer tasks
    status: str = "open"
    version: int = 0    # bumped on every reopen; guards accept only newer state
    assigned_to: str = ""
    lease_deadline: float = 0.0
    result: str = ""
    # dead-end bookkeeping (replicated with the task, merged as unions, so
    # newly adopted guards inherit the aggregation state):
    children: set = field(default_factory=set)       # ids this task split into
    dead_children: set = field(default_factory=set)  # of those, reported dead
    split_done: bool = False   # the child list above is complete
    reported_dead: bool = False  # local flag: we already reported this upward

    def to_wire(self):
        return {"task_id": format(self.task_id, "040x"),
                "puzzle_id": format(self.puzzle_id, "040x"),
                "parent_id": format(self.parent_id, "040x"),
                "grid": self.grid, "assignments": self.assignments,
                "status": self.status, "version": self.version,
                "assigned_to": self.assigned_to, "result": self.result,
                "children": [format(t, "040x") for t in self.children],
                "dead_children": [format(t, "040x") for t in self.dead_children],
                "split_done": self.split_done}

    @staticmethod
    def from_wire(w):
        return Task(task_id=int(w["task_id"], 16), puzzle_id=int(w["puzzle_id"], 16),
                    parent_id=int(w.get("parent_id", "0"), 16),
                    grid=w["grid"], assignments=w["assignments"],
                    status=w.get("status", "open"), version=int(w.get("version", 0)),
                    assigned_to=w.get("assigned_to", ""), result=w.get("result", ""),
                    children={int(t, 16) for t in w.get("children", [])},
                    dead_children={int(t, 16) for t in w.get("dead_children", [])},
                    split_done=bool(w.get("split_done", False)))

    def newer_than(self, version, status):
        """True if our local state should win against (version, status)."""
        return (self.version, STATUS_RANK[self.status]) >= (version, STATUS_RANK[status])

    def branch_str(self):
        return ",".join(f"({r},{c})={v}" for r, c, v in self.assignments) or "<root>"


@dataclass
class PuzzleRecord:
    puzzle_id: int
    grid: list
    # The puzzle is the root of the dead-end tree: its children are the
    # first-layer subtasks.  All of them reported dead => unsolvable.
    children: set = field(default_factory=set)
    dead_children: set = field(default_factory=set)
    expanded: bool = False          # initial expansion happened (somewhere)
    created: float = field(default_factory=time.time)
    processing: bool = False


class SudokuNode(KademliaNode):
    def __init__(self, *args, worker=True, **kwargs):
        super().__init__(*args, **kwargs)
        self.worker_enabled = worker
        self.tasks = {}        # task_id -> Task (tasks we guard)
        self.task_order = []   # insertion order, for "first open task"
        self.puzzles = {}      # puzzle_id -> PuzzleRecord (puzzles we own)
        self.solutions = {}    # puzzle_id -> {"status": ..., "grid": ...}
        self.seen_gossip = set()
        self.current_task_id = None
        self._stop_events = {}  # puzzle_id -> threading.Event for running solves
        self.stats = {"solved": 0, "exhausted": 0, "split": 0,
                      "expanded": 0, "reassigned": 0,
                      # how each worked task was acquired (for evaluation)
                      "acq_continue": 0, "acq_own": 0,
                      "acq_sticky": 0, "acq_steal": 0}
        self.last_victim = None  # last guard that gave us work (sticky hint)

    async def start(self):
        await super().start()
        if self.worker_enabled:
            self._spawn(self._worker_loop())
        self._spawn(self._lease_loop())
        self._spawn(self._republish_loop())
        self._spawn(self._expansion_watch_loop())

    # ================================================================
    # Step 1+2: puzzle submission -> stored at the k closest nodes
    # ================================================================

    async def rpc_submit(self, args, sender_id):
        """Entry point for external clients: store the puzzle in the DHT."""
        grid = pz.parse_grid(pz.grid_to_text(args["grid"]))  # validates shape/values
        if not pz.check_consistent(grid):
            return {"error": "puzzle has conflicting clues"}
        pid = pz.puzzle_id_of(grid)
        if pid in self.solutions:
            return {"puzzle_id": format(pid, "040x"), "note": "already solved"}
        owners = await self.lookup(pid)
        owner_ids = [format(c.node_id, "040x") for c in owners]
        payload = {"puzzle_id": format(pid, "040x"), "grid": grid,
                   "owners": owner_ids, "expanded": False}
        await asyncio.gather(
            *[self._safe_call(o, "store_puzzle", payload) for o in owners])
        self.log.info("puzzle %s submitted — owners: %s",
                      short_id(pid), ", ".join(i[:8] for i in owner_ids))
        return {"puzzle_id": format(pid, "040x")}

    async def rpc_store_puzzle(self, args, sender_id):
        pid = int(args["puzzle_id"], 16)
        rec = self.puzzles.get(pid)
        if rec is None:
            rec = PuzzleRecord(puzzle_id=pid, grid=args["grid"])
            self.puzzles[pid] = rec
            side = len(rec.grid)
            self.log.info("now owner of puzzle %s (%dx%d, %d clues)",
                          short_id(pid), side, side, pz.clue_count(rec.grid))
        if args.get("expanded"):
            rec.expanded = True
        rec.children.update(int(t, 16) for t in args.get("children", []))
        rec.dead_children.update(int(t, 16) for t in args.get("dead_children", []))
        self._check_puzzle_dead(rec)
        # Step 3: the *closest* owner processes the puzzle
        owners = args.get("owners") or []
        if (not rec.expanded and not rec.processing
                and pid not in self.solutions
                and owners and int(owners[0], 16) == self.node_id):
            rec.processing = True
            asyncio.ensure_future(self._process_puzzle(rec))
        return {"ok": True}

    # ================================================================
    # Steps 3+4: clean-up, expand x layers, publish subtasks
    # ================================================================

    async def _process_puzzle(self, rec):
        try:
            await self._expand_and_publish(rec)
        except Exception:
            self.log.exception("expansion of puzzle %s failed", short_id(rec.puzzle_id))
            rec.processing = False

    def _expand(self, grid, layers):
        """Expand `layers` layers of the search tree below an (already
        propagated, incomplete) grid.  Branch on the first empty cell, one
        child per legal value, propagating and pruning contradictions.

        Returns (solution, branches): a solved grid if propagation completed
        a branch, else a list of (assignments, propagated_grid) leaves
        (empty list = every branch contradicts).
        """
        frontier = [([], grid)]
        for _ in range(layers):
            nxt = []
            for assignments, cur in frontier:
                r, c = pz.first_empty(cur)
                for v in sorted(pz.candidates(cur, r, c)):
                    g2 = [row[:] for row in cur]
                    g2[r][c] = v
                    g2 = pz.propagate(g2)
                    if g2 is None:
                        continue  # contradiction: prune this branch
                    branch = assignments + [[r, c, v]]
                    if pz.is_complete(g2):
                        return g2, []
                    nxt.append((branch, g2))
            frontier = nxt
            if not frontier:
                break
        return None, frontier

    async def _publish_tasks(self, puzzle_id, root, branch_list, parent_id,
                             claim_first=False):
        """Store one subtask per branch at its k closest guards.  parent_id is
        the task these branches were split from (the puzzle id for layer one),
        so guards know where to send dead-end reports.

        With claim_first, the leftmost child is published *already assigned to
        us* (work-first: the splitter keeps diving, siblings are up for
        stealing).  Guards adopting an assigned task start a lease, so if we
        die before heartbeating, the claim expires and the task reopens.
        Returns (all child ids, the claimed Task or None).
        """
        child_ids = []
        claimed = None
        for i, assignments in enumerate(branch_list):
            tid = task_id_of(puzzle_id, assignments)
            child_ids.append(tid)
            task = Task(task_id=tid, puzzle_id=puzzle_id, grid=root,
                        assignments=assignments, parent_id=parent_id)
            if claim_first and i == 0:
                task.status = "assigned"
                task.assigned_to = self.short_id
                claimed = task
            guards = await self.lookup(tid)
            await asyncio.gather(
                *[self._safe_call(g, "store_task", task.to_wire()) for g in guards])
        return child_ids, claimed

    async def _expand_and_publish(self, rec):
        pid = rec.puzzle_id
        self.log.info("I am the closest owner of puzzle %s — cleaning up", short_id(pid))
        root = pz.propagate(rec.grid)
        if root is None:
            await self._gossip_new("unsolvable", pid)
            return
        filled = pz.clue_count(root) - pz.clue_count(rec.grid)
        self.log.info("clean-up filled %d cells without branching", filled)
        if pz.is_complete(root):
            self.log.info("clean-up alone solved puzzle %s!", short_id(pid))
            await self._gossip_new("solved", pid, root)
            return
        solution, branches = self._expand(root, self.config.expand_layers)
        if solution is not None:
            self.log.info("found solution while expanding puzzle %s", short_id(pid))
            await self._gossip_new("solved", pid, solution)
            return
        if not branches:
            await self._gossip_new("unsolvable", pid)
            return
        rec.expanded = True
        self.stats["expanded"] += 1
        self.log.info("expanded %d layers -> publishing %d subtasks",
                      self.config.expand_layers, len(branches))
        child_ids, _ = await self._publish_tasks(pid, root, [a for a, _ in branches],
                                                 parent_id=pid)
        # tell all owners (ourselves included) which subtasks exist now
        children_hex = [format(t, "040x") for t in child_ids]
        owners = await self.lookup(pid)
        await asyncio.gather(*[
            self._safe_call(o, "puzzle_update",
                            {"puzzle_id": format(pid, "040x"),
                             "children": children_hex})
            for o in owners])

    async def rpc_puzzle_update(self, args, sender_id):
        rec = self.puzzles.get(int(args["puzzle_id"], 16))
        if rec is not None:
            rec.expanded = True
            rec.children.update(int(t, 16) for t in args.get("children", []))
            self._check_puzzle_dead(rec)
        return {"ok": True}

    # ================================================================
    # Guard side: store tasks, hand them out, sync state, track leases
    # ================================================================

    async def rpc_store_task(self, args, sender_id):
        t = Task.from_wire(args)
        existing = self.tasks.get(t.task_id)
        if existing is None:
            if t.puzzle_id in self.solutions:
                t.status, t.result = "done", "cancelled"
            if t.status == "assigned":
                # adopting a task that is already assigned (e.g. via republish):
                # start a fresh lease instead of instantly declaring the worker
                # dead — its heartbeats will reach us on their next round
                t.lease_deadline = time.time() + self.config.lease_timeout
            self.tasks[t.task_id] = t
            self.task_order.append(t.task_id)
            self.log.info("now guard of subtask %s of puzzle %s  branch %s",
                          short_id(t.task_id), short_id(t.puzzle_id), t.branch_str())
            self._check_task_dead(t)  # adopted state may already be conclusive
        else:
            if not existing.newer_than(t.version, t.status):
                existing.status, existing.version = t.status, t.version
                existing.assigned_to, existing.result = t.assigned_to, t.result
                if t.status == "assigned":
                    existing.lease_deadline = time.time() + self.config.lease_timeout
            # dead-end bookkeeping always merges as a union, regardless of
            # status version: it only ever grows and is safe to combine
            existing.children |= t.children
            existing.dead_children |= t.dead_children
            existing.split_done |= t.split_done
            if existing.parent_id == 0:
                existing.parent_id = t.parent_id
            self._check_task_dead(existing)
        return {"ok": True}

    async def rpc_get_task(self, args, sender_id):
        """Step 5: a worker asks us for something to do -> first open task."""
        for tid in self.task_order:
            t = self.tasks[tid]
            if t.status == "open" and t.puzzle_id not in self.solutions:
                return {"task": t.to_wire()}
        return {"task": None}

    async def rpc_accept_task(self, args, sender_id):
        """Step 6: the worker ACKs the task -> assign, start lease, tell guards."""
        t = self.tasks.get(int(args["task_id"], 16))
        if t is None or t.status != "open" or t.puzzle_id in self.solutions:
            return {"granted": False}
        t.status = "assigned"
        t.assigned_to = (sender_id or "")[:8]
        t.lease_deadline = time.time() + self.config.lease_timeout
        self.log.info("assigned subtask %s to %s — lease started",
                      short_id(t.task_id), t.assigned_to)
        asyncio.ensure_future(self._sync_task_to_guards(t))
        return {"granted": True}

    async def rpc_task_update(self, args, sender_id):
        """Guard-to-guard state sync (assigned / reopened / done)."""
        t = self.tasks.get(int(args["task_id"], 16))
        if t is None:
            return {"ok": False}
        version, status = int(args["version"]), args["status"]
        if not t.newer_than(version, status):
            t.version, t.status = version, status
            t.result = args.get("result", t.result)
            if status == "assigned":
                t.assigned_to = args.get("assigned_to", "")
                # every guard tracks its own lease -> any guard detects a dead
                # worker, even if the assigning guard (or the worker) dies
                t.lease_deadline = time.time() + self.config.lease_timeout
        return {"ok": True}

    async def rpc_heartbeat(self, args, sender_id):
        t = self.tasks.get(int(args["task_id"], 16))
        if t is None:
            return {"ok": False, "known": False}
        if t.status == "assigned":
            t.lease_deadline = time.time() + self.config.lease_timeout
        return {"ok": t.status == "assigned", "status": t.status}

    async def rpc_task_done(self, args, sender_id):
        t = self.tasks.get(int(args["task_id"], 16))
        if t is None:
            return {"ok": False}
        result = args.get("result", "")
        if result == "split":
            t.children.update(int(x, 16) for x in args.get("children", []))
            t.split_done = True
        if not t.newer_than(t.version, "done"):
            t.status, t.result = "done", result
            self.log.info("subtask %s done (%s)", short_id(t.task_id), t.result)
        self._check_task_dead(t)
        return {"ok": True}

    async def _sync_task_to_guards(self, t):
        guards = await self.lookup(t.task_id)
        payload = {"task_id": format(t.task_id, "040x"), "status": t.status,
                   "version": t.version, "assigned_to": t.assigned_to,
                   "result": t.result}
        await asyncio.gather(*[
            self._safe_call(g, "task_update", payload)
            for g in guards if g.node_id != self.node_id])

    async def _lease_loop(self):
        """Reopen assigned tasks whose worker stopped heartbeating."""
        while True:
            await asyncio.sleep(self.config.lease_check_interval)
            now = time.time()
            for t in self.tasks.values():
                if (t.status == "assigned" and t.puzzle_id not in self.solutions
                        and now > t.lease_deadline):
                    t.status = "open"
                    t.version += 1
                    self.stats["reassigned"] += 1
                    self.log.warning("lease expired on subtask %s (worker %s presumed "
                                     "dead) — reopening", short_id(t.task_id), t.assigned_to)
                    t.assigned_to = ""
                    asyncio.ensure_future(self._sync_task_to_guards(t))

    # ================================================================
    # Worker side (steps 5+6): find work via random lookup, solve, report
    # ================================================================

    async def _worker_loop(self):
        await asyncio.sleep(1 + random.random() * 2)  # let the network form
        while True:
            worked = False
            try:
                if self.current_task_id is None:
                    task = await self._acquire_task()
                    if task is not None:
                        await self._work_branch(task)
                        worked = True
            except Exception:
                self.log.exception("worker loop error")
            if worked:
                await asyncio.sleep(0.05)  # more work is likely: look again now
            else:
                await asyncio.sleep(self.config.worker_poll * (0.5 + random.random()))

    async def _acquire_task(self):
        """The work-acquisition ladder (each level togglable in Config):

          1. own branch   — not here: after a split, _work_branch continues
                            with the leftmost child directly
          2. own queue    — an open task we guard ourselves, newest first
                            (remote askers are served the *oldest*, so the
                            two ends rarely collide: a work-stealing deque)
          3. sticky victim— re-ask the last guard that gave us work
          4. random steal — the original design: random id, ask the alpha
                            closest peers in order of closeness

        With all toggles off only level 4 runs (for evaluation baselines).
        Returns an accepted Task, or None if no work was found anywhere.
        """
        cfg = self.config
        if cfg.serve_own_queue:
            for tid in reversed(self.task_order):
                t = self.tasks[tid]
                if t.status != "open" or t.puzzle_id in self.solutions:
                    continue
                # the normal accept path, so fellow guards are notified and
                # start their lease timers exactly as for a remote worker
                ack = await self.call(self.contact, "accept_task",
                                      {"task_id": format(tid, "040x")})
                if (ack or {}).get("granted"):
                    self.stats["acq_own"] += 1
                    self.log.info("taking subtask %s from own queue  branch %s",
                                  short_id(tid), t.branch_str())
                    return Task.from_wire(t.to_wire())
        if cfg.sticky_victim and self.last_victim is not None:
            task = await self._try_steal_from(self.last_victim)
            if task is not None:
                self.stats["acq_sticky"] += 1
                return task
            self.last_victim = None  # victim ran dry: forget it
        target = random.getrandbits(cfg.id_bits)
        peers = await self.lookup(target)
        for contact in peers[:cfg.alpha]:
            task = await self._try_steal_from(contact)
            if task is not None:
                self.stats["acq_steal"] += 1
                if cfg.sticky_victim:
                    self.last_victim = contact
                return task
        return None

    async def _try_steal_from(self, contact):
        """Ask one guard for its first open task and try to accept it."""
        try:
            resp = await self.call(contact, "get_task")
        except (RPCError, OSError):
            return None
        wire = (resp or {}).get("task")
        if not wire:
            return None
        try:
            ack = await self.call(contact, "accept_task",
                                  {"task_id": wire["task_id"]})
        except (RPCError, OSError):
            return None
        if not (ack or {}).get("granted"):
            return None  # someone else grabbed it in between
        task = Task.from_wire(wire)
        self.log.info("stole subtask %s from %s  branch %s",
                      short_id(task.task_id), contact.short(), task.branch_str())
        return task

    async def _work_branch(self, task):
        """Ladder level 1: work a task, and if it splits, dive depth-first
        into our own leftmost child until the branch is fully resolved."""
        while task is not None and not self.stopped:
            task = await self._work_on(task)

    async def _work_on(self, task):
        """Process one subtask: propagate the branch, and either report it
        exhausted (contradiction), gossip the solution (complete), or expand
        the next `expand_layers` layers and publish the leaves as new subtasks.
        Returns the claimed leftmost child to continue with, or None.
        """
        self.current_task_id = task.task_id
        stop = threading.Event()
        self._stop_events[task.puzzle_id] = stop
        if task.puzzle_id in self.solutions:
            stop.set()
        guards = await self.lookup(task.task_id)
        hb = asyncio.ensure_future(self._heartbeat_loop(task.task_id, guards))
        t0 = time.time()
        result, solution, children = "cancelled", None, []
        try:
            try:
                # work_delay simulates genuinely hard branches so the
                # cooperation is watchable in demos (runs in a thread,
                # interruptible by the stop event)
                if self.config.work_delay > 0:
                    await asyncio.get_running_loop().run_in_executor(
                        None, self._delay_job, stop)
                if task.puzzle_id in self.solutions:
                    result = "cancelled"
                else:
                    grid = pz.propagate(
                        pz.apply_assignments(task.grid, task.assignments))
                    if grid is None:
                        result = "exhausted"
                    elif pz.is_complete(grid):
                        result, solution = "solved", grid
                    else:
                        solution, branches = self._expand(
                            grid, self.config.expand_layers)
                        if solution is not None:
                            result = "solved"
                        elif not branches:
                            result = "exhausted"
                        else:
                            result = "split"
                            children = [task.assignments + b for b, _ in branches]
            except pz.SolveAborted:
                result = "cancelled"
        finally:
            hb.cancel()
            self._stop_events.pop(task.puzzle_id, None)
            self.current_task_id = None
        if self.stopped:
            return None
        elapsed = time.time() - t0

        if result == "solved":
            assert pz.is_valid_solution(solution, task.grid), "invalid solution produced"
            self.stats["solved"] += 1
            self.log.info(">>> SOLVED puzzle %s via subtask %s in %.2fs — gossiping!",
                          short_id(task.puzzle_id), short_id(task.task_id), elapsed)
            await self._gossip_new("solved", task.puzzle_id, solution)
            await self._report_done(task, guards, "solved")
        elif result == "split":
            # publish the children first: if we die in between, our lease
            # expires, the task is redone, and deterministic child ids make
            # the duplicate publication merge instead of multiply
            claim = (self.config.continue_own_branch
                     and task.puzzle_id not in self.solutions)
            child_ids, claimed = await self._publish_tasks(
                task.puzzle_id, task.grid, children,
                parent_id=task.task_id, claim_first=claim)
            self.stats["split"] += 1
            self.log.info("split subtask %s into %d children (depth now %d) in %.2fs",
                          short_id(task.task_id), len(child_ids),
                          len(children[0]), elapsed)
            await self._report_done(task, guards, "split", child_ids)
            if claimed is not None:
                self.stats["acq_continue"] += 1
                self.log.info("continuing depth-first with own child %s",
                              short_id(claimed.task_id))
                return claimed
        elif result == "exhausted":
            self.stats["exhausted"] += 1
            self.log.info("subtask %s exhausted, no solution in branch %s (%.2fs)",
                          short_id(task.task_id), task.branch_str(), elapsed)
            await self._report_done(task, guards, "exhausted")
        else:
            self.log.info("stopped work on subtask %s (solution arrived elsewhere)",
                          short_id(task.task_id))
            await self._report_done(task, guards, "cancelled")
        return None

    def _delay_job(self, stop):
        if stop.wait(self.config.work_delay):
            raise pz.SolveAborted()

    async def _heartbeat_loop(self, task_id, guards):
        payload = {"task_id": format(task_id, "040x")}
        while True:
            await asyncio.sleep(self.config.heartbeat_interval)
            try:
                # re-lookup so guards that adopted the task after we started
                # (churn, republish) also receive our heartbeats
                guards = await self.lookup(task_id)
            except Exception:
                pass  # keep the previous guard list
            await asyncio.gather(
                *[self._safe_call(g, "heartbeat", payload) for g in guards])

    async def _report_done(self, task, guards, result, children=None):
        payload = {"task_id": format(task.task_id, "040x"), "result": result}
        if children:
            payload["children"] = [format(t, "040x") for t in children]
        await asyncio.gather(
            *[self._safe_call(g, "task_done", payload) for g in guards])

    # ================================================================
    # Dead-end propagation: exhausted branches fold up the task tree.
    # A task is dead if a worker exhausted it directly, or if it was split
    # and every child has been reported dead.  Its guards then report it
    # dead to the guards of its *parent* (dedup at the receiver, so it is
    # safe that all k guards report independently).  The information climbs
    # to the puzzle owners: all first-layer branches dead => unsolvable.
    # ================================================================

    async def rpc_dead_end(self, args, sender_id):
        target = int(args["target_id"], 16)
        child = int(args["child_id"], 16)
        t = self.tasks.get(target)
        if t is not None:
            t.dead_children.add(child)
            self._check_task_dead(t)
            return {"ok": True}
        rec = self.puzzles.get(target)
        if rec is not None:
            rec.dead_children.add(child)
            self._check_puzzle_dead(rec)
            return {"ok": True}
        return {"ok": False, "known": False}

    def _check_task_dead(self, t):
        if t.reported_dead or t.puzzle_id in self.solutions:
            return
        exhausted = t.result == "exhausted"
        # dead children may arrive before the split report that names them,
        # so completion is only judged once the child list is known complete
        folded = t.split_done and t.children and t.children <= t.dead_children
        if not (exhausted or folded):
            return
        t.reported_dead = True
        t.status, t.result = "done", "exhausted"
        if folded:
            self.log.info("all %d children of subtask %s are dead ends — "
                          "reporting up to parent %s", len(t.children),
                          short_id(t.task_id), short_id(t.parent_id))
        asyncio.ensure_future(self._report_dead_end(t))

    async def _report_dead_end(self, t):
        targets = await self.lookup(t.parent_id)
        payload = {"target_id": format(t.parent_id, "040x"),
                   "child_id": format(t.task_id, "040x")}
        await asyncio.gather(
            *[self._safe_call(c, "dead_end", payload) for c in targets])

    def _check_puzzle_dead(self, rec):
        if (rec.expanded and rec.children and rec.children <= rec.dead_children
                and rec.puzzle_id not in self.solutions):
            self.log.warning("all %d top-level branches of puzzle %s are dead "
                             "ends — unsolvable", len(rec.children),
                             short_id(rec.puzzle_id))
            asyncio.ensure_future(self._gossip_new("unsolvable", rec.puzzle_id))

    # ================================================================
    # Step 7: gossip the solution (flooding with dedup by message id)
    # ================================================================

    async def _gossip_new(self, kind, puzzle_id, grid=None):
        gid = os.urandom(8).hex()
        self.seen_gossip.add(gid)
        self._apply_gossip(kind, puzzle_id, grid)
        await self._forward_gossip(gid, kind, puzzle_id, grid)

    async def rpc_gossip(self, args, sender_id):
        gid = args["gossip_id"]
        if gid in self.seen_gossip:
            return {"ok": True}
        self.seen_gossip.add(gid)
        kind, grid = args["kind"], args.get("grid")
        pid = int(args["puzzle_id"], 16)
        if kind == "solved" and not pz.check_consistent(grid):
            return {"error": "invalid solution gossiped"}  # don't spread garbage
        self.log.info("gossip received: puzzle %s is %s", short_id(pid), kind)
        self._apply_gossip(kind, pid, grid)
        asyncio.ensure_future(self._forward_gossip(gid, kind, pid, grid))
        return {"ok": True}

    def _apply_gossip(self, kind, puzzle_id, grid):
        # ts: when this node learned the verdict (lets the demo report the
        # true network-wide solve time instead of its poll granularity)
        self.solutions[puzzle_id] = {"status": kind, "grid": grid,
                                     "ts": time.time()}
        ev = self._stop_events.get(puzzle_id)
        if ev is not None:
            ev.set()  # cancel our own in-progress solve for this puzzle
        for t in self.tasks.values():
            if t.puzzle_id == puzzle_id and t.status != "done":
                t.status, t.result = "done", "cancelled"

    async def _forward_gossip(self, gid, kind, puzzle_id, grid):
        msg = {"gossip_id": gid, "kind": kind,
               "puzzle_id": format(puzzle_id, "040x"), "grid": grid}
        await asyncio.gather(*[
            self._safe_call(c, "gossip", msg) for c in self.table.all_contacts()])

    # ================================================================
    # Maintenance: republish (handles churn) and expansion takeover
    # ================================================================

    async def _republish_loop(self):
        """Periodically re-store everything we hold at the *current* k closest
        nodes.  This is how the DHT survives churn: newly joined closer nodes
        become guards/owners, and replicas lost to departed nodes are replaced.
        """
        while True:
            await asyncio.sleep(self.config.republish_interval * (0.7 + random.random() * 0.6))
            try:
                for t in list(self.tasks.values()):
                    guards = await self.lookup(t.task_id)
                    await asyncio.gather(*[
                        self._safe_call(g, "store_task", t.to_wire())
                        for g in guards if g.node_id != self.node_id])
                for rec in list(self.puzzles.values()):
                    owners = await self.lookup(rec.puzzle_id)
                    payload = {"puzzle_id": format(rec.puzzle_id, "040x"),
                               "grid": rec.grid,
                               "owners": [format(c.node_id, "040x") for c in owners],
                               "expanded": rec.expanded,
                               "children": [format(t, "040x") for t in rec.children],
                               "dead_children": [format(t, "040x")
                                                 for t in rec.dead_children]}
                    await asyncio.gather(*[
                        self._safe_call(o, "store_puzzle", payload)
                        for o in owners if o.node_id != self.node_id])
            except Exception:
                self.log.exception("republish failed")

    async def _expansion_watch_loop(self):
        """If the closest owner died before publishing subtasks, take over."""
        while True:
            await asyncio.sleep(5)
            for rec in list(self.puzzles.values()):
                if (not rec.expanded and not rec.processing
                        and rec.puzzle_id not in self.solutions
                        and time.time() - rec.created > self.config.expand_takeover_timeout):
                    try:
                        owners = await self.lookup(rec.puzzle_id)
                    except Exception:
                        continue
                    if owners and owners[0].node_id == self.node_id:
                        self.log.warning("expansion of puzzle %s stalled — taking over",
                                         short_id(rec.puzzle_id))
                        rec.processing = True
                        asyncio.ensure_future(self._process_puzzle(rec))

    # ================================================================
    # Introspection (for clients and the demo script)
    # ================================================================

    async def rpc_get_solution(self, args, sender_id):
        sol = self.solutions.get(int(args["puzzle_id"], 16))
        if sol is None:
            return {"status": "pending"}
        return {"status": sol["status"], "grid": sol["grid"]}

    async def rpc_status(self, args, sender_id):
        counts = {"open": 0, "assigned": 0, "done": 0}
        for t in self.tasks.values():
            counts[t.status] += 1
        return {"id": self.short_id, "tasks": counts, "stats": self.stats,
                "peers": len(self.table),
                "working_on": short_id(self.current_task_id) if self.current_task_id else None}

    # ================================================================

    async def _safe_call(self, contact, method, args):
        try:
            return await self.call(contact, method, args)
        except (RPCError, OSError):
            return None

    async def stop(self):
        # unblock solver threads so they exit instead of lingering
        for ev in self._stop_events.values():
            ev.set()
        await super().stop()
