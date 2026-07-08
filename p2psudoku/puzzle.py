"""Sudoku grids: parsing, hashing, constraint propagation and solving.

A grid is a list of `side` rows, each a list of `side` ints; 0 means empty.
Works for any (b*b) x (b*b) size: 9x9, 16x16, 25x25, ...
"""

import hashlib
import math
import sys


class SolveAborted(Exception):
    """The solve was cancelled from outside (someone else found the solution)."""


# ---------------------------------------------------------------- geometry

_peer_cache = {}


def box_size(side):
    b = math.isqrt(side)
    if b * b != side:
        raise ValueError(f"grid side {side} is not a perfect square")
    return b


def peers_of(side):
    """For every cell, the tuple of cells sharing its row, column or box."""
    if side not in _peer_cache:
        b = box_size(side)
        peers = []
        for r in range(side):
            row = []
            for c in range(side):
                s = {(r, cc) for cc in range(side)}
                s |= {(rr, c) for rr in range(side)}
                br, bc = (r // b) * b, (c // b) * b
                s |= {(br + i, bc + j) for i in range(b) for j in range(b)}
                s.discard((r, c))
                row.append(tuple(s))
            peers.append(row)
        _peer_cache[side] = peers
    return _peer_cache[side]


_unit_cache = {}


def units_of(side):
    """All rows, columns and boxes, each as a tuple of cells."""
    if side not in _unit_cache:
        b = box_size(side)
        units = []
        for r in range(side):
            units.append(tuple((r, c) for c in range(side)))
        for c in range(side):
            units.append(tuple((r, c) for r in range(side)))
        for br in range(0, side, b):
            for bc in range(0, side, b):
                units.append(tuple((br + i, bc + j)
                                   for i in range(b) for j in range(b)))
        _unit_cache[side] = tuple(units)
    return _unit_cache[side]


# ---------------------------------------------------------------- I/O

def _grid_from_values(vals):
    n = len(vals)
    side = math.isqrt(n)
    if side * side != n:
        raise ValueError(f"{n} values do not form a square grid")
    box_size(side)  # validates that boxes exist for this side
    if any(v < 0 or v > side for v in vals):
        raise ValueError(f"cell values must be 0..{side}")
    return [vals[i * side:(i + 1) * side] for i in range(side)]


def parse_grid(text):
    """Parse a puzzle in any of the common text formats (auto-detected):

    - our native format: whitespace-separated numbers, 0 or '.' for empty
    - dataset style: one long digit string (or one per row), 0/'.' for empty,
      e.g. "..3.2.6..9..3.5..1..." or "530070000" lines
    - hex / "monster" style: one character per cell, letters for values >= 10
      (A=10, B=11, ...), '.', '*' or '_' for empty.  If the text contains both
      a '0' and an explicit empty marker, values are taken as 0-based (common
      for 16x16 hex sudokus) and shifted up by one.

    Size is inferred from the cell count (81 -> 9x9, 256 -> 16x16, ...).
    """
    tokens = text.split()
    if not tokens:
        raise ValueError("empty puzzle")
    if len(tokens) >= 2 and all(t == "." or t.isdigit() for t in tokens):
        try:  # native format: one number (or '.') per cell
            return _grid_from_values([0 if t == "." else int(t) for t in tokens])
        except ValueError:
            pass  # e.g. 9 rows of "530070000": fall through to character mode
    chars = "".join(tokens)
    zero_based = "0" in chars and any(c in "._*" for c in chars)
    cells = []
    for ch in chars:
        if ch in "._*":
            cells.append(None)
        elif ch.isdigit():
            cells.append(int(ch))
        elif ch.isalpha():
            cells.append(ord(ch.upper()) - ord("A") + 10)
        else:
            raise ValueError(f"unexpected character {ch!r} in puzzle")
    if zero_based:
        vals = [0 if v is None else v + 1 for v in cells]
    else:
        vals = [0 if v in (None, 0) else v for v in cells]
    return _grid_from_values(vals)


def grid_to_text(grid):
    """Plain machine-readable form (round-trips through parse_grid)."""
    side = len(grid)
    w = len(str(side))
    return "\n".join(" ".join(str(v).rjust(w) for v in row) for row in grid)


def format_grid(grid):
    """Human-friendly form with box separators, for terminal output."""
    side = len(grid)
    b = box_size(side)
    w = len(str(side))
    hline = "+".join(["-" * ((w + 1) * b + 1)] * b)
    out = []
    for r, row in enumerate(grid):
        if r % b == 0 and r > 0:
            out.append(hline)
        cells = []
        for c, v in enumerate(row):
            if c % b == 0 and c > 0:
                cells.append("|")
            cells.append((str(v) if v else ".").rjust(w))
        out.append(" ".join(cells))
    return "\n".join(out)


def canonical(grid):
    return ";".join(",".join(map(str, row)) for row in grid)


def puzzle_id_of(grid):
    """A puzzle's DHT key: SHA-1 of its canonical text form."""
    return int.from_bytes(hashlib.sha1(canonical(grid).encode()).digest(), "big")


def clue_count(grid):
    return sum(1 for row in grid for v in row if v)


# ---------------------------------------------------------------- basics

def first_empty(grid):
    """First empty cell, scanning left-to-right then top-to-bottom."""
    for r, row in enumerate(grid):
        for c, v in enumerate(row):
            if v == 0:
                return (r, c)
    return None


def is_complete(grid):
    return first_empty(grid) is None


def candidates(grid, r, c):
    """Legal values for cell (r, c) under row/column/box constraints."""
    side = len(grid)
    used = {grid[pr][pc] for pr, pc in peers_of(side)[r][c]}
    return set(range(1, side + 1)) - used


def check_consistent(grid):
    """True if no filled cell conflicts with a peer."""
    side = len(grid)
    peers = peers_of(side)
    for r in range(side):
        for c in range(side):
            v = grid[r][c]
            if v and any(grid[pr][pc] == v for pr, pc in peers[r][c]):
                return False
    return True


def apply_assignments(grid, assignments):
    """Return a copy of grid with the branch assignments [(r, c, v), ...] set."""
    g = [row[:] for row in grid]
    for r, c, v in assignments:
        g[r][c] = v
    return g


# ---------------------------------------------------------------- solving
#
# The solver keeps, for every cell, a bitmask of still-possible values
# (bit v-1 set = value v possible).  Assigning a value removes its bit from
# all peers; any peer reduced to a single bit is assigned in turn ("naked
# single" propagation).  This incremental scheme is what makes 25x25 feasible
# in pure Python — recomputing candidate sets from scratch is far too slow.

def _assign(values, masks, r, c, v, peers):
    """Assign v to (r, c), propagating naked singles.  False on contradiction."""
    queue = [(r, c, v)]
    while queue:
        r, c, v = queue.pop()
        bit = 1 << (v - 1)
        if values[r][c]:
            if values[r][c] == v:
                continue
            return False
        if not masks[r][c] & bit:
            return False
        values[r][c] = v
        masks[r][c] = bit
        for pr, pc in peers[r][c]:
            if values[pr][pc]:
                if values[pr][pc] == v:
                    return False
                continue
            m = masks[pr][pc]
            if m & bit:
                m &= ~bit
                if m == 0:
                    return False
                masks[pr][pc] = m
                if m & (m - 1) == 0:  # single candidate left: assign it too
                    queue.append((pr, pc, m.bit_length()))
    return True


def _hidden_singles(values, masks, side, peers):
    """For every unit: any value that fits in only one cell gets assigned
    there ("hidden single").  Loops until quiescent.  False on contradiction.
    Essential for 25x25 — naked singles alone leave far too much branching.
    """
    full = (1 << side) - 1
    while True:
        changed = False
        for unit in units_of(side):
            once = multi = 0
            for r, c in unit:
                m = masks[r][c]
                multi |= once & m
                once |= m
            if once != full:
                return False  # some value has no home in this unit
            hidden = once & ~multi
            while hidden:
                bit = hidden & -hidden
                hidden ^= bit
                for r, c in unit:
                    if masks[r][c] & bit:
                        if not values[r][c]:
                            if not _assign(values, masks, r, c,
                                           bit.bit_length(), peers):
                                return False
                            changed = True
                        break
        if not changed:
            return True


def _build_state(grid):
    """(values, masks) with all clues assigned and singles propagated,
    or None if the grid is contradictory."""
    side = len(grid)
    peers = peers_of(side)
    full = (1 << side) - 1
    values = [[0] * side for _ in range(side)]
    masks = [[full] * side for _ in range(side)]
    for r in range(side):
        for c in range(side):
            v = grid[r][c]
            if v and not _assign(values, masks, r, c, v, peers):
                return None
    if not _hidden_singles(values, masks, side, peers):
        return None
    return values, masks


def propagate(grid):
    """Constraint propagation ("clean-up"): repeatedly fill every cell that has
    exactly one legal candidate.  Returns a new grid, or None on contradiction.
    """
    state = _build_state(grid)
    return None if state is None else state[0]


def solve(grid, should_stop=None):
    """Backtracking + propagation + most-constrained-cell heuristic (MRV).

    Returns a solved grid, or None if the branch has no solution.
    Raises SolveAborted if should_stop() becomes true (cooperative cancel).
    """
    side = len(grid)
    peers = peers_of(side)
    sys.setrecursionlimit(max(10000, side * side * 8))
    state = _build_state(grid)
    if state is None:
        return None

    def _search(values, masks):
        if should_stop is not None and should_stop():
            raise SolveAborted()
        # find the empty cell with the fewest candidates
        best = None
        best_n = side + 1
        for r in range(side):
            row_v, row_m = values[r], masks[r]
            for c in range(side):
                if row_v[c] == 0:
                    n = row_m[c].bit_count()
                    if n < best_n:
                        best, best_n = (r, c), n
                        if n == 2:  # minimum possible after propagation
                            break
            if best_n == 2:
                break
        if best is None:
            return values  # complete
        r, c = best
        m = masks[r][c]
        while m:
            bit = m & -m
            m ^= bit
            v2 = [row[:] for row in values]
            m2 = [row[:] for row in masks]
            if (_assign(v2, m2, r, c, bit.bit_length(), peers)
                    and _hidden_singles(v2, m2, side, peers)):
                res = _search(v2, m2)
                if res is not None:
                    return res
        return None

    return _search(*state)


def count_solutions(grid, limit=2):
    """Count solutions, stopping as soon as `limit` are found.  The default
    limit=2 answers "is this puzzle proper (exactly one solution)?" as
    cheaply as possible."""
    side = len(grid)
    peers = peers_of(side)
    sys.setrecursionlimit(max(10000, side * side * 8))
    state = _build_state(grid)
    if state is None:
        return 0
    count = 0

    def _search(values, masks):
        nonlocal count
        best = None
        best_n = side + 1
        for r in range(side):
            row_v, row_m = values[r], masks[r]
            for c in range(side):
                if row_v[c] == 0:
                    n = row_m[c].bit_count()
                    if n < best_n:
                        best, best_n = (r, c), n
                        if n == 2:
                            break
            if best_n == 2:
                break
        if best is None:
            count += 1
            return count >= limit
        r, c = best
        m = masks[r][c]
        while m:
            bit = m & -m
            m ^= bit
            v2 = [row[:] for row in values]
            m2 = [row[:] for row in masks]
            if (_assign(v2, m2, r, c, bit.bit_length(), peers)
                    and _hidden_singles(v2, m2, side, peers)):
                if _search(v2, m2):
                    return True
        return False

    _search(*state)
    return count


def is_valid_solution(sol, clues):
    """Full check: complete, all constraints hold, and all clues preserved."""
    side = len(clues)
    if len(sol) != side or any(len(row) != side for row in sol):
        return False
    if any(not (1 <= v <= side) for row in sol for v in row):
        return False
    if not check_consistent(sol):
        return False
    return all(clues[r][c] in (0, sol[r][c])
               for r in range(side) for c in range(side))
