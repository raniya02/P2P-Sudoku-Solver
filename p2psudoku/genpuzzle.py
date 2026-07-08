"""Generate sudoku puzzles of any (b*b)^2 size.

By default the puzzle is *proper*: it has exactly one solution.  Starting
from a complete grid, clues are removed one at a time in random order, and a
removal is kept only if it preserves uniqueness (a removal is safe iff no
solution exists with a *different* value in that cell — the standard check).
--allow-multiple skips the check and simply blanks cells, which is faster and
yields (easier) multi-solution puzzles, useful for stress tests.

Usage:
  python3 -m p2psudoku.genpuzzle --size 16 --empty 0.55 --seed 42 \\
          --out puzzles/16x16.txt --solution-out puzzles/16x16.solution.txt
"""

import argparse
import random

from . import puzzle as pz


def generate_full_grid(side, rng):
    b = pz.box_size(side)

    def pattern(r, c):
        return (b * (r % b) + r // b + c) % side

    def shuffled_indices():
        groups = list(range(b))
        rng.shuffle(groups)
        idx = []
        for g in groups:
            inner = list(range(b))
            rng.shuffle(inner)
            idx.extend(g * b + i for i in inner)
        return idx

    rows, cols = shuffled_indices(), shuffled_indices()
    nums = list(range(1, side + 1))
    rng.shuffle(nums)
    return [[nums[pattern(r, c)] for c in cols] for r in rows]


def carve_unique(grid, target_empties, rng):
    """Blank up to target_empties cells of a full grid, keeping the puzzle
    proper (exactly one solution) at every step.  Returns cells removed.

    Invariant: the grid is unique before each removal, so removing clue v at
    (r, c) keeps it unique iff no solution assigns a different value there.
    """
    side = len(grid)
    cells = [(r, c) for r in range(side) for c in range(side)]
    rng.shuffle(cells)
    removed = 0
    for r, c in cells:
        if removed >= target_empties:
            break
        v = grid[r][c]
        grid[r][c] = 0
        unique = True
        for v2 in sorted(pz.candidates(grid, r, c) - {v}):
            g2 = [row[:] for row in grid]
            g2[r][c] = v2
            if pz.solve(g2) is not None:
                unique = False
                break
        if unique:
            removed += 1
        else:
            grid[r][c] = v  # this clue is load-bearing: keep it
    return removed


def generate_puzzle(side, empty_fraction, rng):
    """Multi-solution variant (no uniqueness check), kept for stress tests."""
    grid = generate_full_grid(side, rng)
    cells = [(r, c) for r in range(side) for c in range(side)]
    rng.shuffle(cells)
    for r, c in cells[:round(empty_fraction * side * side)]:
        grid[r][c] = 0
    return grid


def make_unsolvable(side, empty_fraction, rng, attempts=100000):
    """A consistent-but-unsolvable puzzle: the fixed-work evaluation workload
    (the network must exhaust the entire search tree to give its verdict).

    Method: generate a puzzle, swap two random clues, and keep the result
    only if (a) no two clues conflict directly, (b) clean-up alone does NOT
    expose the contradiction, (c) the first empty cell still branches (so
    real subtasks reach the workers), and (d) exhaustive search proves there
    is no solution.  Works best for --size 9; larger sizes are rare finds.
    """
    for _ in range(attempts):
        g = generate_puzzle(side, empty_fraction, rng)
        cells = [(r, c) for r in range(side) for c in range(side) if g[r][c]]
        rng.shuffle(cells)
        (r1, c1), (r2, c2) = cells[0], cells[1]
        g[r1][c1], g[r2][c2] = g[r2][c2], g[r1][c1]
        if not pz.check_consistent(g):
            continue
        p = pz.propagate(g)
        if p is None or pz.is_complete(p):
            continue
        r, c = pz.first_empty(p)
        branches = 0
        for v in sorted(pz.candidates(p, r, c)):
            g2 = [row[:] for row in p]
            g2[r][c] = v
            g2 = pz.propagate(g2)
            if g2 is not None and not pz.is_complete(g2):
                branches += 1
        if branches < 2:
            continue
        if pz.solve(g) is None:
            return g
    return None


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--size", type=int, default=16, help="grid side (9, 16, 25, ...)")
    ap.add_argument("--empty", type=float, default=0.55,
                    help="target fraction of cells to blank (uniqueness may "
                         "stop the carving earlier)")
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--allow-multiple", action="store_true",
                    help="skip the uniqueness check (faster, multi-solution)")
    ap.add_argument("--unsolvable", action="store_true",
                    help="produce a consistent but UNSOLVABLE puzzle (the "
                         "fixed-work evaluation workload; use --size 9 and "
                         "--empty around 0.68)")
    ap.add_argument("--out", default=None, help="puzzle output file (default: stdout)")
    ap.add_argument("--solution-out", default=None,
                    help="also write the solution grid to this file")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    if args.unsolvable:
        if args.solution_out:
            raise SystemExit("--solution-out makes no sense with --unsolvable")
        grid = make_unsolvable(args.size, args.empty, rng)
        if grid is None:
            raise SystemExit("no unsolvable instance found — try another seed "
                             "or a higher --empty")
        text = pz.grid_to_text(grid)
        if args.out:
            with open(args.out, "w") as f:
                f.write(text + "\n")
            print(f"wrote {args.size}x{args.size} consistent-but-unsolvable "
                  f"puzzle with {pz.clue_count(grid)} clues to {args.out}")
        else:
            print(text)
        return

    full = generate_full_grid(args.size, rng)
    target = round(args.empty * args.size * args.size)
    if args.allow_multiple:
        grid = [row[:] for row in full]
        cells = [(r, c) for r in range(args.size) for c in range(args.size)]
        rng.shuffle(cells)
        for r, c in cells[:target]:
            grid[r][c] = 0
        kind = "multi-solution"
    else:
        grid = [row[:] for row in full]
        removed = carve_unique(grid, target, rng)
        kind = "unique-solution"
        if removed < target:
            kind += f" (carving stopped at {removed}/{target} empties " \
                    "to preserve uniqueness)"

    text = pz.grid_to_text(grid)
    if args.out:
        with open(args.out, "w") as f:
            f.write(text + "\n")
        print(f"wrote {args.size}x{args.size} {kind} puzzle with "
              f"{pz.clue_count(grid)} clues to {args.out}")
    else:
        print(text)
    if args.solution_out:
        with open(args.solution_out, "w") as f:
            f.write(pz.grid_to_text(full) + "\n")
        print(f"wrote solution to {args.solution_out}")


if __name__ == "__main__":
    main()
