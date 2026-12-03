"""Regression: run_concurrent_loop must not cancel an in-flight recv().

A handler response becoming ready while the loop is in the middle of
reading an inbound frame used to cancel the recv task. The bytes already
consumed (first byte / header) were lost and the next read failed with
VynkorFrameMagicMismatch, killing the plugin under bursty load.
"""
import asyncio
import socket

from vynkor.client import VynkorClient
from vynkor.concurrent import ConcurrentHandler, response_envelope, run_concurrent_loop
from vynkor.framing import async_read_frame, pack_frame
from vynkor.vynkor_protocol_pb2 import Envelope, PluginManifest


class _Handler(ConcurrentHandler):
    def id(self) -> str:
        return "cancel-safety-test"

    def manifest(self):
        return PluginManifest()

    async def on_action(self, req):
        # "slow" finishes while the next inbound frame is half-written.
        if req.action == "slow":
            await asyncio.sleep(0.05)
        return [response_envelope(req.action_id, b"{}")]


def _request(action_id: str, action: str) -> bytes:
    env = Envelope()
    env.action_request.action_id = action_id
    env.action_request.action = action
    return pack_frame("cancel-safety-test", env.SerializeToString())


async def _scenario():
    plugin_sock, kernel_sock = socket.socketpair()
    p_reader, p_writer = await asyncio.open_connection(sock=plugin_sock)
    k_reader, k_writer = await asyncio.open_connection(sock=kernel_sock)
    client = VynkorClient.from_stream(p_reader, p_writer)
    loop_task = asyncio.create_task(run_concurrent_loop(client, _Handler()))

    k_writer.write(_request("a1", "slow"))
    await k_writer.drain()
    await asyncio.sleep(0.01)

    # Write the second frame in two parts; "slow" completes in the gap.
    frame = _request("a2", "fast")
    k_writer.write(frame[:5])
    await k_writer.drain()
    await asyncio.sleep(0.15)
    k_writer.write(frame[5:])
    await k_writer.drain()

    got = set()
    for _ in range(2):
        _, payload = await asyncio.wait_for(async_read_frame(k_reader), timeout=2)
        env = Envelope()
        env.ParseFromString(payload)
        got.add(env.action_response.action_id)

    assert not loop_task.done(), f"loop exited: {loop_task}"
    shutdown = Envelope()
    shutdown.plugin_shutdown.SetInParent()
    k_writer.write(pack_frame("cancel-safety-test", shutdown.SerializeToString()))
    await k_writer.drain()
    await asyncio.wait_for(loop_task, timeout=2)
    k_writer.close()
    p_writer.close()
    return got


def test_response_during_partial_frame_keeps_stream_in_sync():
    assert asyncio.run(_scenario()) == {"a1", "a2"}
