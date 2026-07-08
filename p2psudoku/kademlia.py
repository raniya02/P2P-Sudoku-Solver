"""Self-built Kademlia node: PING / FIND_NODE, iterative lookups, join, refresh.

Application-level RPCs (sudoku tasks etc.) are added by subclassing and
defining more `rpc_<name>` coroutine methods.
"""

import asyncio
import logging
import os
import random

from .config import Config
from .routing import Contact, RoutingTable, short_id
from .rpc import RPCProtocol, RPCError


class KademliaNode:
    def __init__(self, host="127.0.0.1", port=0, config=None, node_id=None):
        self.config = config or Config()
        self.host = host
        self.port = port
        self.node_id = node_id if node_id is not None else \
            int.from_bytes(os.urandom(self.config.id_bits // 8), "big")
        self.table = RoutingTable(self.node_id, self.config.k, self.config.id_bits)
        self.protocol = None
        self.transport = None
        self.stopped = False
        self._bg_tasks = []
        self._evicting = set()
        self.rpc_sent = 0      # outgoing remote RPC requests (for evaluation)
        self.lookups_done = 0  # iterative lookups performed (for evaluation)
        self.log = logging.getLogger(f"node.{self.short_id}")

    @property
    def short_id(self):
        return short_id(self.node_id)

    @property
    def contact(self):
        return Contact(self.node_id, self.host, self.port)

    # ------------------------------------------------------------ lifecycle

    async def start(self):
        loop = asyncio.get_running_loop()
        self.transport, self.protocol = await loop.create_datagram_endpoint(
            lambda: RPCProtocol(self), local_addr=(self.host, self.port))
        self.port = self.transport.get_extra_info("sockname")[1]
        self._spawn(self._refresh_loop())
        self.log.info("listening on %s:%d", self.host, self.port)

    async def stop(self):
        self.stopped = True
        for t in self._bg_tasks:
            t.cancel()
        self._bg_tasks.clear()
        if self.transport is not None:
            self.transport.close()

    def _spawn(self, coro):
        task = asyncio.ensure_future(coro)
        self._bg_tasks.append(task)
        return task

    async def join(self, bootstrap_addr):
        """Join the network via a known node: ping it, then look up our own id."""
        res = await self.protocol.call(
            bootstrap_addr, "ping", {}, self._sender(), self.config.rpc_timeout)
        boot = Contact(int(res["id"], 16), bootstrap_addr[0], bootstrap_addr[1])
        self._contact_seen(boot)
        await self.lookup(self.node_id)
        self.log.info("joined network via %s:%d — %d peers in routing table",
                      bootstrap_addr[0], bootstrap_addr[1], len(self.table))

    # ------------------------------------------------------------ plumbing

    def _sender(self):
        return format(self.node_id, "040x")

    async def call(self, contact, method, args=None):
        """RPC to another node (or to ourselves via a local shortcut)."""
        args = args or {}
        if contact.node_id == self.node_id:
            return await self.handle_rpc(method, args, self._sender(),
                                         (self.host, self.port))
        self.rpc_sent += 1
        try:
            return await self.protocol.call(
                contact.addr, method, args, self._sender(), self.config.rpc_timeout)
        except RPCError:
            self.table.remove(contact.node_id)  # unresponsive: drop from table
            raise

    async def handle_rpc(self, method, args, sender_id, addr):
        if sender_id:
            self._contact_seen(Contact(int(sender_id, 16), addr[0], addr[1]))
        handler = getattr(self, "rpc_" + str(method), None)
        if handler is None:
            return {"error": f"unknown method {method!r}"}
        return await handler(args, sender_id)

    def _contact_seen(self, contact):
        lru = self.table.add(contact)
        if lru is not None and lru.node_id not in self._evicting:
            # bucket full: ping the least-recently-seen contact; if it is dead,
            # evict it and admit the new one (classic Kademlia policy)
            self._evicting.add(lru.node_id)
            asyncio.ensure_future(self._evict_check(lru, contact))

    async def _evict_check(self, lru, new):
        try:
            await self.call(lru, "ping")
        except (RPCError, OSError):
            self.table.add(new)  # call() already removed the dead contact
        finally:
            self._evicting.discard(lru.node_id)

    # ------------------------------------------------------------ core RPCs

    async def rpc_ping(self, args, sender_id):
        return {"id": format(self.node_id, "040x")}

    async def rpc_find_node(self, args, sender_id):
        target = int(args["target"], 16)
        contacts = self.table.closest(target, self.config.k)
        return {"contacts": [c.to_wire() for c in contacts]}

    # ------------------------------------------------------------ lookup

    async def lookup(self, target):
        """Iterative FIND_NODE: returns the k closest known contacts to target,
        possibly including ourselves.  Queries alpha nodes in parallel until
        the k closest candidates have all been queried.
        """
        k, alpha = self.config.k, self.config.alpha
        self.lookups_done += 1
        candidates = {c.node_id: c for c in self.table.closest(target, k)}
        candidates[self.node_id] = self.contact
        queried = set()
        while True:
            ordered = sorted(candidates.values(), key=lambda c: c.node_id ^ target)
            batch = [c for c in ordered[:k] if c.node_id not in queried][:alpha]
            if not batch:
                break
            queried.update(c.node_id for c in batch)
            results = await asyncio.gather(
                *[self._find_node_on(c, target) for c in batch],
                return_exceptions=True)
            for c, res in zip(batch, results):
                if isinstance(res, Exception):
                    candidates.pop(c.node_id, None)  # unreachable
                    continue
                for wire in res:
                    nc = Contact.from_wire(wire)
                    candidates.setdefault(nc.node_id, nc)
        ordered = sorted(candidates.values(), key=lambda c: c.node_id ^ target)
        return ordered[:k]

    async def _find_node_on(self, contact, target):
        if contact.node_id == self.node_id:
            return [c.to_wire() for c in self.table.closest(target, self.config.k)]
        res = await self.call(contact, "find_node",
                              {"target": format(target, "040x")})
        return res.get("contacts", [])

    # ------------------------------------------------------------ maintenance

    async def _refresh_loop(self):
        while True:
            await asyncio.sleep(self.config.refresh_interval * (0.7 + random.random() * 0.6))
            try:
                await self.lookup(random.getrandbits(self.config.id_bits))
            except Exception:
                pass
