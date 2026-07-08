"""Run a single peer as its own process.  Start several in separate terminals
to get a real multi-process network (and kill some to demo fault tolerance).

  terminal 1:  python3 -m p2psudoku.run_node --port 9000
  terminal 2:  python3 -m p2psudoku.run_node --port 9001 --bootstrap 127.0.0.1:9000
  terminal 3:  python3 -m p2psudoku.run_node --port 9002 --bootstrap 127.0.0.1:9000
  ...then:     python3 -m p2psudoku.submit puzzles/16x16.txt --node 127.0.0.1:9000
"""

import argparse
import asyncio
import logging

from .config import Config
from .node import SudokuNode


def parse_addr(s):
    host, port = s.rsplit(":", 1)
    return (host, int(port))


async def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=0, help="0 = pick a free port")
    ap.add_argument("--bootstrap", type=parse_addr, default=None,
                    help="host:port of any node already in the network")
    ap.add_argument("--no-worker", action="store_true",
                    help="store/guard only, never solve subtasks")
    ap.add_argument("--k", type=int, default=3)
    ap.add_argument("--alpha", type=int, default=3)
    ap.add_argument("--layers", type=int, default=2)
    ap.add_argument("--slow", type=float, default=0.0, metavar="SECONDS",
                    help="make every subtask take at least this long")
    ap.add_argument("--strategy", choices=["ladder", "random"], default="ladder",
                    help="work acquisition strategy (see demo.py --help)")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, datefmt="%H:%M:%S",
                        format="%(asctime)s %(name)-14s %(message)s")
    ladder = args.strategy == "ladder"
    cfg = Config(k=args.k, alpha=args.alpha, expand_layers=args.layers,
                 work_delay=args.slow, continue_own_branch=ladder,
                 serve_own_queue=ladder, sticky_victim=ladder)
    node = SudokuNode(host=args.host, port=args.port, config=cfg,
                      worker=not args.no_worker)
    await node.start()
    if args.bootstrap:
        await node.join(args.bootstrap)
    else:
        node.log.info("started as bootstrap node — point other nodes at "
                      "--bootstrap %s:%d", node.host, node.port)
    try:
        await asyncio.Event().wait()  # run forever
    finally:
        await node.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nnode stopped")
