"""One-command demo: spin up a whole network in one process, submit a puzzle,
watch the peers cooperate, print the verified solution.

  python3 -m p2psudoku.demo puzzles/16x16.txt --nodes 10
  python3 -m p2psudoku.demo puzzles/25x25.txt --nodes 12 --chaos   # kill a busy node mid-solve
"""

import argparse
import asyncio
import logging
import random
import time

from . import puzzle as pz
from .config import Config
from .node import SudokuNode, STATUS_RANK


def unique_task_counts(nodes):
    """Aggregate task status across the network, deduplicating the k replicas
    (a task counts once, with the most advanced status any guard knows)."""
    best = {}
    for n in nodes:
        if n.stopped:
            continue
        for t in n.tasks.values():
            cur = best.get(t.task_id)
            if cur is None or STATUS_RANK[t.status] > STATUS_RANK[cur]:
                best[t.task_id] = t.status
    counts = {"open": 0, "assigned": 0, "done": 0}
    for s in best.values():
        counts[s] += 1
    return counts


async def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("puzzle", help="path to a puzzle file")
    ap.add_argument("--nodes", type=int, default=10)
    ap.add_argument("--k", type=int, default=3)
    ap.add_argument("--alpha", type=int, default=3)
    ap.add_argument("--layers", type=int, default=2)
    ap.add_argument("--timeout", type=float, default=600)
    ap.add_argument("--chaos", action="store_true",
                    help="kill a node while it is solving, to demo lease recovery")
    ap.add_argument("--slow", type=float, default=0.0, metavar="SECONDS",
                    help="make every subtask take at least this long "
                         "(simulates hard branches; makes --chaos meaningful)")
    ap.add_argument("--solution", default=None,
                    help="known solution file (any format) to compare against")
    ap.add_argument("--solo", action="store_true",
                    help="no network at all: solve on this machine with the "
                         "sequential solver (the single-peer baseline)")
    ap.add_argument("--strategy", choices=["ladder", "random"], default="ladder",
                    help="work acquisition: 'ladder' = own branch -> own queue "
                         "-> sticky victim -> random steal; 'random' = plain "
                         "random search per task (original design, baseline)")
    ap.add_argument("--seed", type=int, default=None,
                    help="seed node ids and randomness for reproducible A/B runs")
    ap.add_argument("--quiet", action="store_true", help="only warnings from nodes")
    args = ap.parse_args()

    logging.basicConfig(level=logging.WARNING if args.quiet else logging.INFO,
                        datefmt="%H:%M:%S",
                        format="%(asctime)s %(name)-14s %(message)s")
    if args.seed is not None:
        random.seed(args.seed)
    ladder = args.strategy == "ladder"
    cfg = Config(k=args.k, alpha=args.alpha, expand_layers=args.layers,
                 work_delay=args.slow, continue_own_branch=ladder,
                 serve_own_queue=ladder, sticky_victim=ladder)

    with open(args.puzzle) as f:
        grid = pz.parse_grid(f.read())
    side = len(grid)
    expected = None
    if args.solution:
        with open(args.solution) as f:
            expected = pz.parse_grid(f.read())
        if not pz.is_valid_solution(expected, grid):
            raise SystemExit("the provided solution does not fit the puzzle "
                             "(wrong size, broken constraints, or clue mismatch)")

    if args.solo:
        print(f"=== SOLO: one peer, sequential solver, no network "
              f"({side}x{side}, {pz.clue_count(grid)} clues) ===\n"
              + pz.format_grid(grid) + "\n")
        t0 = time.perf_counter()
        sol = pz.solve(grid)
        dt = time.perf_counter() - t0
        if sol is None:
            print(f"=== UNSOLVABLE — proven in {dt:.3f}s ===")
        else:
            ok = pz.is_valid_solution(sol, grid)
            print(f"=== SOLVED in {dt:.3f}s — "
                  f"verification: {'VALID ✓' if ok else 'INVALID ✗'} ===\n")
            print(pz.format_grid(sol))
            if expected is not None:
                print("\nmatches the provided solution exactly ✓" if sol == expected
                      else "\nvalid, but differs from the provided solution — "
                           "the puzzle has multiple solutions")
        return

    print(f"=== starting a network of {args.nodes} peers "
          f"(k={cfg.k}, alpha={cfg.alpha}) ===")
    nodes = []
    for _ in range(args.nodes):
        node_id = random.getrandbits(cfg.id_bits) if args.seed is not None else None
        node = SudokuNode(config=cfg, node_id=node_id)
        await node.start()
        if nodes:
            await node.join((nodes[0].host, nodes[0].port))
        nodes.append(node)
    await asyncio.sleep(1.0)  # let routing tables settle

    entry = random.choice(nodes)
    print(f"\n=== submitting {side}x{side} puzzle ({pz.clue_count(grid)} clues) "
          f"via node {entry.short_id} ===\n" + pz.format_grid(grid) + "\n")
    resp = await entry.rpc_submit({"grid": grid}, None)
    if "error" in resp:
        raise SystemExit(f"puzzle rejected: {resp['error']}")
    pid_hex = resp["puzzle_id"]

    chaos_done = not args.chaos
    t0 = time.time()
    pid = int(pid_hex, 16)
    result = None
    result_time = None
    last_status = t0
    while time.time() - t0 < args.timeout:
        # poll often for an accurate time; print the status line only every 2s
        await asyncio.sleep(0.25)
        alive = [n for n in nodes if not n.stopped]
        res = await random.choice(alive).rpc_get_solution({"puzzle_id": pid_hex}, None)
        if res["status"] != "pending":
            result = res
            # the true solve moment: the earliest gossip arrival at any node
            stamps = [n.solutions[pid]["ts"] for n in nodes
                      if pid in n.solutions and n.solutions[pid].get("ts")]
            result_time = (min(stamps) if stamps else time.time()) - t0
            break
        now = time.time()
        if now - last_status < 2:
            continue
        last_status = now
        counts = unique_task_counts(nodes)
        busy = sum(1 for n in alive if n.current_task_id)
        print(f"    [{now - t0:5.1f}s] subtasks: {counts['open']} open, "
              f"{counts['assigned']} assigned, {counts['done']} done | "
              f"{busy}/{len(alive)} peers solving")
        if not chaos_done and now - t0 > 6:
            victims = [n for n in alive if n.current_task_id and n is not nodes[0]]
            if victims:
                victim = random.choice(victims)
                print(f"\n    XXX CHAOS: killing node {victim.short_id} while it is "
                      f"solving a subtask — watch the lease expire XXX\n")
                await victim.stop()
                chaos_done = True

    print()
    if result is None:
        print(f"=== no result within {args.timeout}s ===")
    elif result["status"] == "solved":
        sol = result["grid"]
        ok = pz.is_valid_solution(sol, grid)
        print(f"=== SOLVED in {result_time:.2f}s — "
              f"verification: {'VALID ✓' if ok else 'INVALID ✗'} ===\n")
        print(pz.format_grid(sol))
        if expected is not None:
            if sol == expected:
                print("\nmatches the provided solution exactly ✓")
            else:
                print("\nvalid, but differs from the provided solution — "
                      "the puzzle has multiple solutions")
    else:
        print(f"=== network verdict: UNSOLVABLE ({result_time:.2f}s) ===")
        if expected is not None:
            print("WARNING: a solution was provided, so this verdict is "
                  "wrong — check the input files")

    print("\n=== who did what ===")
    for n in nodes:
        s = n.stats
        dead = "  [killed]" if n.stopped else ""
        print(f"  node {n.short_id}: expanded {s['expanded']} puzzles, split "
              f"{s['split']} subtasks, solved {s['solved']}, exhausted "
              f"{s['exhausted']} branches, reopened {s['reassigned']} leases{dead}")

    tot = {k: sum(n.stats[k] for n in nodes) for k in nodes[0].stats}
    worked = tot["acq_continue"] + tot["acq_own"] + tot["acq_sticky"] + tot["acq_steal"]
    print(f"\n=== evaluation (strategy: {args.strategy}"
          + (f", seed {args.seed}" if args.seed is not None else "") + ") ===")
    print(f"  time to result:     "
          + (f"{result_time:.2f}s" if result_time is not None else "timeout"))
    print(f"  tasks worked:       {worked}  (own-branch {tot['acq_continue']}, "
          f"own-queue {tot['acq_own']}, sticky-victim {tot['acq_sticky']}, "
          f"random-steal {tot['acq_steal']})")
    print(f"  tasks split/exhausted/solved: {tot['split']}/{tot['exhausted']}/{tot['solved']}")
    print(f"  kademlia lookups:   {sum(n.lookups_done for n in nodes)}")
    print(f"  RPC requests sent:  {sum(n.rpc_sent for n in nodes)}")

    for n in nodes:
        if not n.stopped:
            await n.stop()
    await asyncio.sleep(0.2)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\ndemo aborted")
