"""The plugin ``wire-conformance`` (vynkor-wire, FND-04) checks this SDK
against. Contract: vynkor-wire ``docs/CONFORMANCE.md``.

    wire-conformance -- python examples/conformance_plugin.py
"""

import asyncio
import json
import os

from vynkor.client import VynkorClient
from vynkor.concurrent import ConcurrentHandler, response_envelope, serve_concurrent
from vynkor.confirmation_gate import ConfirmationGate
from vynkor.vynkor_protocol_pb2 import ACTION_RISK_HIGH, PluginManifest

TICK = "conformance.tick"


class Conformance(ConcurrentHandler):
    def __init__(self) -> None:
        self.events = 0
        self.gate = ConfirmationGate(
            "conformance",
            "Conformance confirmation round trip",
            '{"type":"object"}',
            ACTION_RISK_HIGH,
            ["conformance-confirmer"],
        )

    def id(self) -> str:
        return "conformance-echo"

    def manifest(self) -> PluginManifest:
        gate_actions, gate_specs = self.gate.manifest_entries()
        return PluginManifest(
            actions=["echo", "slow", "event_count", *gate_actions],
            action_specs=gate_specs,
            events=[TICK],
        )

    async def on_init(self, client) -> None:
        await client.subscribe([TICK])

    async def on_action(self, req):
        if req.action == "echo":
            return [response_envelope(req.action_id, bytes(req.params_json))]
        if req.action == "slow":
            ms = int(json.loads(req.params_json or b"{}").get("ms", 0))
            await asyncio.sleep(ms / 1000)
            return [response_envelope(req.action_id, json.dumps({"slept": ms}).encode())]
        if req.action == "event_count":
            return [response_envelope(req.action_id, json.dumps({"count": self.events}).encode())]

        async def execute(params: bytes) -> bytes:
            return params

        return await self.gate.route(req, execute)

    async def on_event(self, event):
        self.events += 1
        return None


async def main() -> None:
    client = await VynkorClient.connect_from_env()
    await serve_concurrent(client, os.environ.get("VYN_JWT_TOKEN", ""), Conformance())


if __name__ == "__main__":
    asyncio.run(main())
