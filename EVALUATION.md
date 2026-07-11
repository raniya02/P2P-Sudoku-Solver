# Evaluation plan

How to evaluate the system cleanly for the report/presentation: which
experiments, which parameters, how many runs, and what to watch out for.

## Metrics — where the numbers come from

Every `demo.py` run prints an evaluation block:

* **time to result** — submission until the first node applied the
  solution/verdict gossip (measured from the gossip arrival timestamp,
  so it is accurate to milliseconds; the on-screen status line still
  updates only every 2 s).
* **tasks worked** — total tasks processed, broken down by acquisition level
  (own-branch / own-queue / sticky-victim / random-steal).
  On an *unsolvable* workload the search tree has a fixed size, so
  `tasks worked − tree size` = **duplicated work** from assignment races.
* **kademlia lookups / RPC requests sent** — the network cost.

The logs (run without `--quiet`) add per-event data: `lease expired` lines
(fault recovery and spurious reopens), `split subtask … (depth now D)`
(tree depth over time), `stole subtask` (steal traffic).

## Methodology rules

1. **Repetitions**: 10 runs per configuration (5 for runs > 2 min), using
   seeds 1–10 (`--seed N`). Report the **median** plus min–max. Never report
   a single run — asyncio timing makes runs vary even with a fixed seed.
2. **Fair pairs**: compare strategies/parameters with the *same seeds*, so
   both see identical node ids and topology.
3. **Quiet machine**: `--quiet`, close other applications, plug the laptop
   in. All nodes share one Python process (GIL + one event loop), so CPU
   contention *is* part of what you measure — keep it constant.
4. **Node count ceiling**: stay ≤ ~20 in-process nodes on a MacBook Air;
   beyond that the shared event loop distorts timing more than the protocol
   does. Use multi-process nodes for anything latency-sensitive.
5. **Timeout sizing** with `--slow`: expected floor ≈
   `tasks × slow / nodes` seconds, plus the sequential depth of the solution
   dive (`depth × slow`). E.g. 16x16_hard (~1000 tasks) with `--slow 2` and
   10 nodes needs ≥ 300 s; size `--timeout` generously.

## Workloads

| workload | why |
|---|---|
| `puzzles/9x9_unsolvable.txt` (`--layers 1`) | **fixed total work** (~210-task tree must be fully exhausted) — the cleanest A/B basis |
| `puzzles/16x16_hard.txt` | large solvable tree (~1000 tasks): time-to-solution, stress, chaos |
| `puzzles/9x9/16x16/25x25.txt` (+ solutions) | correctness demos: unique answer, verified against the official solution; all three are hard enough that the initial expander must publish subtasks (it can never finish alone) |
| `genpuzzle --unsolvable` / `--allow-multiple` with other seeds | more instances of the above, to show results aren't instance-specific |

## Experiments

### E0 — Single peer vs. the swarm (the honest baseline)

Three configurations on the same puzzle, e.g. `puzzles/25x25.txt` and
`puzzles/16x16_hard.txt`:

```bash
python3 -m p2psudoku.demo puzzles/16x16_hard.txt --solo        # sequential solver, no network
python3 -m p2psudoku.demo puzzles/16x16_hard.txt --nodes 1     # full protocol, one peer
python3 -m p2psudoku.demo puzzles/16x16_hard.txt --nodes 10    # the swarm
```

This isolates the two costs separately: solo → nodes 1 shows the price of
the *protocol* (materializing the tree in the DHT, even with zero network
hops beyond the loopback); nodes 1 → nodes 10 shows what *parallelism*
buys back. Expect solo to win outright on plain puzzles — that is the
expected result, not a failure (see the honesty note in the README).
Repeat with `--slow 0.5` to see the ordering invert once per-branch work
dominates coordination.

### E1 — Strategy A/B (the headline result)

```bash
for s in 1 2 3 4 5 6 7 8 9 10; do
  python3 -m p2psudoku.demo puzzles/9x9_unsolvable.txt --nodes 8 --layers 1 \
          --seed $s --strategy ladder --quiet --timeout 120
  python3 -m p2psudoku.demo puzzles/9x9_unsolvable.txt --nodes 8 --layers 1 \
          --seed $s --strategy random --quiet --timeout 120
done
```

Repeat with `puzzles/16x16_hard.txt --nodes 10` (time-to-solution view).
Report per strategy: median time, tasks worked (→ duplicated work), RPCs.
Expected: ladder ~2x faster on fixed work, 3–4x on time-to-solution (the
depth-first dive also *searches in a better order*), far fewer RPCs, and
zero duplicated tasks vs. a few percent for random.

### E2 — Ladder ablation (which level contributes what?)

The levels are independent booleans in `config.py`
(`continue_own_branch`, `serve_own_queue`, `sticky_victim`). Measure on the
unsolvable workload, 5 seeds each, these five configurations:
none (= random), each level alone, all three (= ladder).
Expected: own-branch gives the biggest single win (it also removes one
guard-notification round per task), own-queue second, sticky marginal.

### E3 — Scalability (speedup curve)

Fixed workload, growing network: `--nodes 4, 8, 12, 16, 20`, 5 seeds each,
on `9x9_unsolvable --layers 1`, in two variants:

* `--slow 0.5` → work-dominated: expect near-linear speedup (this is the
  honest "the swarm helps" plot).
* no `--slow`  → overhead-dominated: expect a flat or even *rising* curve —
  report this too; explaining *why* (coordination cost vs. task size) is
  worth more than hiding it.

### E4 — Expansion depth (`--layers 1, 2, 3`)

On `16x16_hard`, 5 seeds per value. Trade-off to show: more layers = fewer,
coarser splits (less DHT traffic per unit of work) but a bigger fan-out per
split and fewer chances to steal. Metric: time, tasks worked, RPCs/task.

### E5 — Replication factor (`--k 1, 2, 3, 5`)

On `16x16_hard`, 5 seeds per value. Metrics: RPCs (storage/sync cost grows
with k) and, with `--chaos`, whether the run still terminates:
**k=1 + chaos is expected to fail sometimes** (the killed node may be the
*only* guard of a task → the subtree is lost and the run hangs until
timeout). That failure *is* the result — it demonstrates why k > 1 exists.

### E6 — Fault tolerance & lease timing

`16x16_hard --nodes 10 --slow 0.5 --chaos`, 10 runs. From the logs measure
**recovery latency**: timestamp of the kill (`XXX CHAOS` line) to the
reassignment of the victim's task (`stole/taking subtask <id>` after the
`lease expired` lines). Then vary `lease_timeout` in `config.py`
(6 s / 12 s / 24 s): short leases recover faster but cause more *spurious*
reopens (count `lease expired` lines naming workers that were still alive);
long leases are calm but slow to recover. Plot both against the timeout.

### E7 — Churn (qualitative, multi-process)

Start 6 `run_node` terminals, submit via `submit.py`, then during the run:
Ctrl-C one node (worker death → lease recovery), Ctrl-C a second one
(guard death → republish re-replicates its tasks), and start a brand-new
node with `--bootstrap` (join → receives replicas via republish within
~20 s, watch for its "now guard of subtask" lines). Screenshot the logs;
this needs no numbers to be convincing.

## Reporting template

| experiment | config | median time | min–max | tasks worked | RPCs | notes |
|---|---|---|---|---|---|---|
| E1 | ladder, seed 1–10 | … | … | … | … | 0 duplicates |
| E1 | random, seed 1–10 | … | … | … | … | … |

## Known pitfalls

* "Time to result" is accurate (gossip-arrival timestamp), but the status
  *printout* only refreshes every 2 s — don't read progress off the screen.
* `--chaos` needs a run that lasts > 6 s and busy workers at kill time;
  on too-easy puzzles it never triggers (use `16x16_hard`, some `--slow`).
* Under heavy load a lease can fire before a freshly claimed task's first
  heartbeat lands → one duplicated task. That's the at-least-once safety
  net, not a bug; it shows up as a tiny duplicate count in E1/E3.
* Solvable-puzzle timings have inherently high variance (whoever's branch
  contains the solution wins); that's why E1's primary basis is unsolvable.
* Rarely (order of 1 in 10–20 runs), an unsolvable run times out without a
  verdict: a dead-end report landed only on non-guards and the fold-up
  stalled. This is the documented "no hard delivery guarantee" limitation —
  count it as a timeout in your tables and reference the limitation; it is
  expected behavior, not a broken run.
