# P2P Sudoku Solver

A peer-to-peer sudoku solver on a **self-built Kademlia DHT** (no external
libraries — Python 3.10+ standard library only). Big sudokus (16x16, 25x25, …)
are submitted to the network, split into search-tree branches, and solved
cooperatively by the peers.

## How it works

Every entity has a 160-bit SHA-1 ID in the Kademlia XOR metric space:
nodes (random ID), puzzles (`sha1(grid)`), and subtasks
(`sha1(puzzle_id + branch)`).

1. **Submission** — a client submits a puzzle to any node; that node looks up
   the `k` (=3) nodes closest to the puzzle ID and stores it there
   (the **owners**).
2. **Clean-up & expansion** — the *closest* owner runs constraint propagation
   ("fill every cell that has only one legal value"), then expands the first
   `x` (=2) layers of the search tree: take the first empty cell
   (left-to-right, top-to-bottom), branch on every legal value, repeat for the
   next empty cell. Contradictory branches are pruned immediately.
3. **Publishing** — each leaf of the expansion (root puzzle + its branch
   assignments) becomes a **subtask**, stored at the `k` nodes closest to the
   subtask ID (its **guards**).
4. **Work acquisition** — an idle worker climbs a ladder (each level a Config
   toggle, all off = plain random search for A/B evaluation):
   1. *own branch* — after splitting a task, keep its leftmost child
      (published pre-assigned) and dive depth-first; siblings stay stealable,
   2. *own queue* — an open task the node guards itself, **newest first**
      (remote askers are served the **oldest**, so the two ends rarely
      collide — the classic work-stealing deque discipline),
   3. *sticky victim* — re-ask the last guard that gave us work,
   4. *random steal* — pick a random ID, look up the `alpha` (=3) closest
      nodes, ask them in order of closeness (the original design).
   Guarding a task and working on it are deliberately decoupled. With one
   peer, this ladder degenerates into ordinary sequential depth-first search;
   the network is just DFS whose stack others can steal from.
5. **Recursive splitting** — a worker does *not* solve its subtask to
   completion. It applies the branch, runs constraint propagation, and then:
   a contradiction ⇒ report the branch **exhausted**; a completed grid ⇒
   that's the **solution**; otherwise expand the *next* `x` layers and
   publish the leaves as new subtasks (**split**), reporting the child task
   IDs back to the task's guards. So every peer only ever works `x` layers
   of the tree, and the whole search is carried by the DHT.
6. **Leases & heartbeats** — when a worker ACKs a task, the guard marks it
   `assigned`, starts a lease, and syncs the new state to the other guards.
   The worker heartbeats **all** guards while working. If heartbeats stop,
   any guard reopens the task (with a bumped version number), and someone
   else picks it up.
7. **Results** — a full solution is **gossiped** (flooded, deduplicated by
   message ID) through the whole network; every node cancels its now-pointless
   work on that puzzle. Unsolvability is detected **hierarchically**: every
   task knows its parent (the puzzle itself for first-layer tasks), and its
   guards track which children it was split into and which of those were
   reported dead. A task is dead when a worker exhausts it directly, or when
   *all* of its children are dead — its guards then report it dead to the
   guards of its parent, so dead-end information folds up the task tree until
   the puzzle owners see every first-layer branch die and gossip "unsolvable".
   This is distributed termination detection in the spirit of
   Dijkstra–Scholten (1980).

### Design decisions worth knowing (and defending in the demo)

* **Heartbeats go to all k guards, and every guard runs its own lease timer.**
  This kills two failure modes at once: the assigning guard dying (nobody
  would monitor the worker), and a node assigning a task *to itself* (its own
  heartbeat proves nothing — the other k−1 guards catch its death).
* **Task state carries a version counter.** "assigned → open" on lease expiry
  is a *downgrade*, so plain status-priority merging would let a stale
  "assigned" resurrect a dead assignment. Guards accept only newer
  `(version, status)` pairs.
* **At-least-once execution.** Two workers can race for the same task via
  different guards. We don't prevent it: subtasks are idempotent, duplicated
  work is only wasted CPU, never a wrong result.
* **Deterministic subtask IDs** (`sha1(puzzle_id + branch)`) make even a
  *duplicated expansion* idempotent — replicas of the same subtask merge in
  the DHT instead of multiplying.
* **The dead-end tree is hardened against the usual failures.** All k guards
  report a dead task upward independently (receivers deduplicate via sets, so
  a single reporter dying loses nothing); a "child X is dead" report arriving
  *before* the split report that names X is buffered and reconciled when the
  child list arrives (completion is only judged once the list is known
  complete); and the children/dead-children bookkeeping replicates with the
  task on republish, so newly adopted guards inherit the aggregation state.
  If a worker dies after publishing children but before reporting the split,
  its lease expires, the task is redone, and deterministic child IDs make the
  duplicate publication merge instead of multiply.
* **Churn** — Kademlia's k-buckets handle *routing* churn automatically;
  *data* survives churn through periodic **republish**: every guard/owner
  re-stores its data at the currently k-closest nodes, so newly joined closer
  nodes become replicas and lost replicas get replaced. Worker death is
  covered by leases; a stalled expansion (closest owner died at the wrong
  moment) is covered by a takeover timeout on the other owners.

## Layout

| file | contents |
|---|---|
| `p2psudoku/config.py` | **all tunable parameters** (k, alpha, layers, lease/heartbeat timing, strategy toggles) |
| `p2psudoku/puzzle.py` | grid parsing/printing, hashing, constraint propagation, bitmask backtracking solver, solution counting |
| `p2psudoku/rpc.py` | JSON-over-UDP request/response layer |
| `p2psudoku/routing.py` | k-bucket routing table with least-recently-seen eviction |
| `p2psudoku/kademlia.py` | the DHT node: PING / FIND_NODE, iterative lookups, join, refresh |
| `p2psudoku/node.py` | **the sudoku layer** (the heart of the project): owners, guards, workers, leases, splitting, dead-end tree, gossip |
| `p2psudoku/demo.py` | whole network in one process + a puzzle, one command |
| `p2psudoku/run_node.py` | one peer per process (multi-terminal demo) |
| `p2psudoku/submit.py` | external client: submit a puzzle, wait for the answer |
| `p2psudoku/genpuzzle.py` | puzzle generator: unique-solution (default), multi-solution, unsolvable |
| `puzzles/` | samples: `9x9/16x16/25x25.txt` (+ `*.solution.txt`), `16x16_hard.txt` (~1000-task stress workload), `9x9_unsolvable.txt` (fixed-work evaluation workload) |
| `EVALUATION.md` | the recommended evaluation plan: experiments, parameters, run counts |

### Where is what implemented?

* **Kademlia**: iterative lookup `kademlia.py: lookup()`, join `join()`,
  bucket maintenance `routing.py` + `kademlia.py: _contact_seen()`
* **Puzzle submission & owners**: `node.py: rpc_submit`, `rpc_store_puzzle`
* **Clean-up + initial expansion**: `node.py: _expand_and_publish`, `_expand`
* **Task guarding & hand-out**: `node.py: rpc_store_task`, `rpc_get_task`, `rpc_accept_task`
* **Leases & heartbeats**: `node.py: _lease_loop`, `rpc_heartbeat`, `_heartbeat_loop`
* **Worker ladder**: `node.py: _acquire_task` (levels 2–4), `_work_branch`/`_work_on` (level 1)
* **Splitting**: `node.py: _work_on` (split path), `_publish_tasks`
* **Dead-end tree / unsolvability**: `node.py: rpc_dead_end`, `_check_task_dead`, `_check_puzzle_dead`
* **Gossip**: `node.py: rpc_gossip`, `_gossip_new`, `_apply_gossip`
* **Churn handling**: `node.py: _republish_loop`, `_expansion_watch_loop`
* **Solver / propagation**: `puzzle.py: solve`, `propagate`, `_assign`, `_hidden_singles`

### RPC reference

All messages are single JSON datagrams (`rpc.py`); every handler is an
`rpc_<name>` method in `kademlia.py`/`node.py`.

| RPC | sender → receiver | purpose |
|---|---|---|
| `ping` | any → any | liveness + learn the node id |
| `find_node` | any → any | Kademlia: your k closest contacts to a target id |
| `submit` | client → any node | inject a puzzle from outside |
| `store_puzzle` | node → owner | replicate a puzzle at the k closest (owners) |
| `puzzle_update` | expander → owners | the ids of the first-layer subtasks |
| `store_task` | publisher/guard → guard | replicate a subtask (incl. dead-end bookkeeping) |
| `get_task` | worker → guard | ask for the first (oldest) open task |
| `accept_task` | worker → guard | ACK: assign + start the lease |
| `task_update` | guard → fellow guards | sync assigned / reopened state (versioned) |
| `heartbeat` | worker → all guards | keep the lease alive while working |
| `task_done` | worker → all guards | result: solved / exhausted / split (+ children) |
| `dead_end` | guards → parent's guards | fold "this branch is dead" up the tree |
| `gossip` | everyone → everyone | flood solution / unsolvable verdict (dedup by id) |
| `get_solution` | client → any node | poll for the result |
| `status` | anyone → node | task counts + stats (introspection) |

## Running it — command cookbook

No installation needed (Python ≥ 3.10, standard library only). From the
project root:

```bash
# one-command demos (whole network in one process)
python3 -m p2psudoku.demo puzzles/9x9.txt   --nodes 8
python3 -m p2psudoku.demo puzzles/16x16.txt --nodes 10
python3 -m p2psudoku.demo puzzles/25x25.txt --nodes 12

# verify the answer against the official solution
python3 -m p2psudoku.demo puzzles/16x16.txt --solution puzzles/16x16.solution.txt

# a puzzle that genuinely keeps the whole network busy (~1000 subtasks)
python3 -m p2psudoku.demo puzzles/16x16_hard.txt --nodes 10

# single-peer baseline: sequential solver, no network at all
python3 -m p2psudoku.demo puzzles/25x25.txt --solo
# one peer running the full protocol alone (DHT overhead, no parallelism)
python3 -m p2psudoku.demo puzzles/25x25.txt --nodes 1

# unsolvable puzzle -> watch dead ends fold up the tree to the verdict
python3 -m p2psudoku.demo puzzles/9x9_unsolvable.txt --nodes 8 --layers 1

# fault tolerance: every subtask takes >=0.5s, a busy node is killed mid-task
# -> its lease expires at the surviving guards -> the task is reassigned
python3 -m p2psudoku.demo puzzles/16x16_hard.txt --nodes 10 --slow 0.5 --chaos

# strategy comparison (see EVALUATION.md for the full plan)
python3 -m p2psudoku.demo puzzles/16x16_hard.txt --seed 1 --strategy ladder --quiet
python3 -m p2psudoku.demo puzzles/16x16_hard.txt --seed 1 --strategy random --quiet
```

Useful flags on `demo.py`: `--nodes N`, `--k`, `--alpha`, `--layers X`
(expansion depth), `--slow SECONDS` (minimum work per subtask), `--chaos`,
`--strategy ladder|random`, `--seed N` (reproducible runs), `--solution FILE`,
`--timeout SECONDS`, `--quiet`.

Multi-process (more convincing live — and you can Ctrl-C any node to
demonstrate lease recovery or guard churn by hand):

```bash
python3 -m p2psudoku.run_node --port 9000                             # terminal 1
python3 -m p2psudoku.run_node --port 9001 --bootstrap 127.0.0.1:9000  # terminal 2
python3 -m p2psudoku.run_node --port 9002 --bootstrap 127.0.0.1:9000  # terminal 3 …
#   (optional per node: --slow, --strategy, --no-worker = store/guard only)

python3 -m p2psudoku.submit puzzles/16x16.txt --node 127.0.0.1:9001 \
        --solution puzzles/16x16.solution.txt                         # client
```

## Puzzles

Generate your own — **proper (exactly one solution) by default**: clues are
carved from a complete grid one at a time, keeping only removals that
preserve uniqueness. `--allow-multiple` skips the check (multi-solution,
useful for stress tests). `--solution-out` also writes the solution:

```bash
python3 -m p2psudoku.genpuzzle --size 25 --empty 0.5 --seed 1 \
        --out puzzles/mine.txt --solution-out puzzles/mine.solution.txt
```

The bundled `puzzles/*.txt` are unique-solution puzzles with their solutions
next to them (`*.solution.txt`). For evaluation there is also
`--unsolvable`, which derives a *consistent but unsolvable* puzzle (two clues
swapped so that no direct conflict exists, clean-up does not expose the
contradiction, and only exhaustive search proves emptiness) — the fixed-work
workload used throughout `EVALUATION.md`:

```bash
python3 -m p2psudoku.genpuzzle --size 9 --empty 0.68 --seed 2 --unsolvable --out puzzles/mine_unsolvable.txt
```

**External puzzles** (from books, websites, datasets) work directly — the
parser auto-detects the common formats:

* whitespace-separated numbers, `0` or `.` for empty (our native format)
* one long digit string per puzzle or per row, `0`/`.` empty
  (the usual 9x9 dataset format, e.g. `..3.2.6..9..3.5..1...`)
* one character per cell with letters for values ≥ 10 (`A`=10, `B`=11, …),
  `.`/`*`/`_` for empty — the usual 16x16/25x25 "monster" notation. If the
  text contains both a `0` and an empty marker, values are read as 0-based
  (common for hex sudokus) and shifted up automatically.

If the source provides the official solution, pass it along and the result
is checked against it (works on `demo.py` and `submit.py` alike):

```bash
python3 -m p2psudoku.demo puzzles/16x16.txt --solution puzzles/16x16.solution.txt
```

A proper puzzle must match the official solution exactly; for a
multi-solution puzzle the network may legitimately find a different valid
grid, and the output says so explicitly. `puzzle.count_solutions(grid)`
verifies uniqueness of any imported puzzle (`1` = proper).

## Evaluating the strategies

`--strategy ladder` (default) vs `--strategy random` (the original
plain-random-search design) on the same workload; `--seed` fixes node IDs and
randomness so both runs see the same topology. Every run prints an evaluation
block: time to result, how each task was acquired, and total lookups / RPCs.

```bash
python3 -m p2psudoku.demo puzzles/16x16_hard.txt --nodes 10 --seed 1 --strategy ladder --quiet
python3 -m p2psudoku.demo puzzles/16x16_hard.txt --nodes 10 --seed 1 --strategy random --quiet
```

The cleanest comparison workload is an *unsolvable* puzzle (the network must
exhaust the whole tree, so total work is fixed and luck plays no role);
solvable puzzles measure time-to-first-solution, which has more variance.
Typical result: the ladder halves wall time on fixed workloads (3–4x on
time-to-solution), cuts RPCs substantially, and works each task exactly once
(random search races duplicate a few percent). The three ladder levels can
also be toggled individually in `config.py` for an ablation study.

**The full evaluation plan — which experiments, which parameters, how many
runs, what to report — is in [EVALUATION.md](EVALUATION.md).**

## Knobs

`k`, `alpha`, expansion depth (`--layers`), lease/heartbeat timing and
republish interval live in `p2psudoku/config.py`; the important ones are also
CLI flags on `demo.py` / `run_node.py`.

`--slow N` makes every subtask take at least N seconds (simulating genuinely
hard branches). Be upfront about this in the demo: a decent solver cracks
most 16x16/25x25 instances in well under a second on one machine — the point
of the project is *distributing a backtracking search over a DHT*, and the
delay makes the cooperation (and fault tolerance) visible at human timescales.

## Known limitations / future work

* Assignment is at-least-once; a distributed lock (or guard consensus) could
  make it exactly-once, at significant complexity cost.
* Branching picks the *first* empty cell (per the design); picking the
  most-constrained cell would produce fewer, better subtasks.
* Always-split trades network traffic for perfect decomposition: every tree
  layer costs DHT lookups and k stores. A hybrid ("try to solve within a time
  budget, split only if not done") would be far more efficient on genuinely
  hard instances — `puzzle.solve()` is kept in the code as the single-machine
  baseline for comparison.
* A dead-end report can land on a node that is not (yet) a guard of the
  parent, due to diverging lookup results; it is ignored there. Redundant
  reporters and republish make eventual delivery very likely, but there is
  no hard guarantee — an acknowledgement/retry scheme would close this.
* Gossip floods the whole routing table; fanout sampling would scale better.
* No security whatsoever: any peer could gossip a fake (but verifiable —
  receivers do check constraint consistency) solution, hoard tasks, or lie
  about exhaustion. Byzantine tolerance is out of scope.
