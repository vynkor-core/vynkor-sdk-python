"""A dropped kernel connection must not end a serve loop normally.

A plugin whose main returns normally exits 0, which the supervisor reads
as a deliberate stop and never restarts. Mirrors the Rust SDK 0.0.6
tests/disconnect.rs.
"""
import asyncio
import socket

import pytest

from vynkor.client import VynkorClient
from vynkor.concurrent import ConcurrentHandler, run_concurrent_loop
from vynkor.errors import VynkorError
from vynkor.framing import pack_frame
from vynkor.plugin import Plugin
from vynkor.vynkor_protocol_pb2 import Envelope, PluginManifest, PluginRegisterAck


class _Idle(ConcurrentHandler):
    def id(self) -> str:
        return "idle"

    def manifest(self):
        return PluginManifest()

    async def on_action(self, req):
        return []


async def _pair():
    plugin_sock, kernel_sock = socket.socketpair()
    reader, writer = await asyncio.open_connection(sock=plugin_sock)
    return VynkorClient.from_stream(reader, writer), kernel_sock


def _shutdown_frame() -> bytes:
    env = Envelope()
    env.plugin_shutdown.SetInParent()
    return pack_frame("idle", env.SerializeToString())


async def test_concurrent_loop_raises_on_disconnect():
    client, kernel = await _pair()
    task = asyncio.create_task(run_concurrent_loop(client, _Idle()))
    kernel.close()
    with pytest.raises(VynkorError):
        await asyncio.wait_for(task, timeout=5)


async def test_concurrent_loop_returns_on_requested_shutdown():
    client, kernel = await _pair()
    task = asyncio.create_task(run_concurrent_loop(client, _Idle()))
    kernel.sendall(_shutdown_frame())
    assert await asyncio.wait_for(task, timeout=5) is None
    kernel.close()


class _Plugin(Plugin):
    plugin_id = "idle"

    async def on_message(self, envelope):
        return None


class _RegisteredClient:
    """Real framing over a socketpair, registration short-circuited."""

    def __init__(self, inner):
        self._inner = inner

    async def register_full(self, *args, **kwargs):
        return PluginRegisterAck(accepted=True)

    def __getattr__(self, name):
        return getattr(self._inner, name)


async def test_plugin_serve_raises_on_disconnect():
    client, kernel = await _pair()
    task = asyncio.create_task(_Plugin().serve(_RegisteredClient(client), ""))
    await asyncio.sleep(0.05)
    kernel.close()
    with pytest.raises(VynkorError):
        await asyncio.wait_for(task, timeout=5)


async def test_plugin_serve_returns_on_requested_shutdown():
    client, kernel = await _pair()
    task = asyncio.create_task(_Plugin().serve(_RegisteredClient(client), ""))
    await asyncio.sleep(0.05)
    kernel.sendall(_shutdown_frame())
    await asyncio.wait_for(task, timeout=5)
    kernel.close()


async def test_serve_concurrent_runs_on_shutdown_after_disconnect():
    from vynkor.concurrent import serve_concurrent

    calls = []

    class _H(_Idle):
        async def on_shutdown(self):
            calls.append("shutdown")

    client, kernel = await _pair()
    task = asyncio.create_task(serve_concurrent(_RegisteredClient(client), "", _H()))
    await asyncio.sleep(0.05)
    kernel.close()
    with pytest.raises(VynkorError):
        await asyncio.wait_for(task, timeout=5)
    assert calls == ["shutdown"]
