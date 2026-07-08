"""Submit a puzzle to a running network from outside and wait for the answer.

  python3 -m p2psudoku.submit puzzles/16x16.txt --node 127.0.0.1:9000
"""

import argparse
import asyncio
import time

from . import puzzle as pz
from .rpc import client_call


def parse_addr(s):
    host, port = s.rsplit(":", 1)
    return (host, int(port))


async def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("puzzle", help="path to a puzzle file")
    ap.add_argument("--node", type=parse_addr, required=True,
                    help="host:port of any node in the network")
    ap.add_argument("--solution", default=None,
                    help="known solution file (any format) to compare against")
    ap.add_argument("--timeout", type=float, default=600)
    args = ap.parse_args()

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
    print(f"submitting {side}x{side} puzzle ({pz.clue_count(grid)} clues) "
          f"to {args.node[0]}:{args.node[1]}\n")
    print(pz.format_grid(grid), "\n")

    resp = await client_call(args.node, "submit", {"grid": grid}, timeout=15)
    if "error" in resp:
        raise SystemExit(f"rejected: {resp['error']}")
    pid = resp["puzzle_id"]
    print(f"accepted — puzzle id {pid[:8]}…  waiting for the network…")

    t0 = time.time()
    while time.time() - t0 < args.timeout:
        await asyncio.sleep(2)
        try:
            res = await client_call(args.node, "get_solution", {"puzzle_id": pid})
        except Exception:
            continue  # entry node might be busy/restarting; keep polling
        status = res.get("status")
        if status == "solved":
            sol = res["grid"]
            print(f"\nSOLVED after {time.time() - t0:.1f}s:\n")
            print(pz.format_grid(sol))
            assert pz.is_valid_solution(sol, grid), "network returned an invalid solution!"
            print("\nsolution verified against the original clues ✓")
            if expected is not None:
                if sol == expected:
                    print("matches the provided solution exactly ✓")
                else:
                    print("valid, but differs from the provided solution — "
                          "the puzzle has multiple solutions")
            return
        if status == "unsolvable":
            print(f"\nnetwork determined the puzzle is UNSOLVABLE "
                  f"({time.time() - t0:.1f}s)")
            if expected is not None:
                print("WARNING: a solution was provided, so this verdict is "
                      "wrong — check the input files")
            return
        print(f"  … still working ({time.time() - t0:.0f}s)")
    raise SystemExit("timed out waiting for a solution")


if __name__ == "__main__":
    asyncio.run(main())
