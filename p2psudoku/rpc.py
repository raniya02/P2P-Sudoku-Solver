"""Minimal JSON-over-UDP RPC layer.

Wire format (single datagram each way):
  request:  {"t": "q", "i": <msgid>, "m": <method>, "a": <args>, "s": <sender id hex | null>}
  response: {"t": "r", "i": <msgid>, "v": <result>}

Requests are matched to responses by the random message id.  The sender field
carries only the node id; host/port are taken from the datagram source address
(they can't be spoofed as easily, and our nodes send from their listen socket).
"""

import asyncio
import json
import os


class RPCError(Exception):
    pass


class RPCProtocol(asyncio.DatagramProtocol):
    def __init__(self, node):
        self.node = node  # object with async handle_rpc(method, args, sender_id, addr)
        self.transport = None
        self.pending = {}  # msgid -> Future

    def connection_made(self, transport):
        self.transport = transport

    def connection_lost(self, exc):
        for fut in self.pending.values():
            if not fut.done():
                fut.set_exception(RPCError("transport closed"))
        self.pending.clear()

    def datagram_received(self, data, addr):
        try:
            msg = json.loads(data.decode())
        except (ValueError, UnicodeDecodeError):
            return
        kind = msg.get("t")
        if kind == "q" and self.node is not None:
            asyncio.ensure_future(self._handle_request(msg, addr))
        elif kind == "r":
            fut = self.pending.pop(msg.get("i"), None)
            if fut is not None and not fut.done():
                fut.set_result(msg.get("v"))

    async def _handle_request(self, msg, addr):
        try:
            result = await self.node.handle_rpc(
                msg.get("m"), msg.get("a") or {}, msg.get("s"), addr)
        except Exception as exc:  # never let a bad request kill the node
            result = {"error": f"{type(exc).__name__}: {exc}"}
        self.send({"t": "r", "i": msg.get("i"), "v": result}, addr)

    def send(self, obj, addr):
        if self.transport is None or self.transport.is_closing():
            return
        data = json.dumps(obj, separators=(",", ":")).encode()
        self.transport.sendto(data, addr)

    async def call(self, addr, method, args, sender_id, timeout):
        msgid = os.urandom(8).hex()
        fut = asyncio.get_running_loop().create_future()
        self.pending[msgid] = fut
        self.send({"t": "q", "i": msgid, "m": method, "a": args, "s": sender_id}, addr)
        try:
            return await asyncio.wait_for(fut, timeout)
        except asyncio.TimeoutError:
            self.pending.pop(msgid, None)
            raise RPCError(f"timeout calling {method} on {addr[0]}:{addr[1]}")


async def client_call(addr, method, args, timeout=5.0):
    """One-shot call from a non-node client (e.g. the submit script)."""
    loop = asyncio.get_running_loop()
    transport, proto = await loop.create_datagram_endpoint(
        lambda: RPCProtocol(None), local_addr=("0.0.0.0", 0))
    try:
        return await proto.call(addr, method, args, None, timeout)
    finally:
        transport.close()
