"""CD-06: the SDK declares its wire protocol version at registration, and
that constant tracks the vendored proto's `// v X.Y` header."""
import asyncio
import pathlib
import re
import socket

from vynkor import VynkorClient
from vynkor.framing import PROTOCOL_VERSION, async_read_frame, pack_frame
from vynkor.vynkor_protocol_pb2 import Envelope, PluginManifest

PROTO = pathlib.Path(__file__).resolve().parent.parent / "proto" / "vynkor_protocol.proto"


def test_protocol_version_matches_proto_header():
    m = re.search(r"^// v (\d+\.\d+)", PROTO.read_text(), re.MULTILINE)
    assert m, "no `// v X.Y` header in proto/vynkor_protocol.proto"
    assert PROTOCOL_VERSION == m.group(1)


def test_register_sends_protocol_version():
    async def main():
        a, b = socket.socketpair()
        reader, writer = await asyncio.open_unix_connection(sock=a)
        k_reader, k_writer = await asyncio.open_unix_connection(sock=b)
        client = VynkorClient.from_stream(reader, writer, secret=None)

        ack = Envelope()
        ack.plugin_register_ack.accepted = True
        k_writer.write(pack_frame("weather", ack.SerializeToString()))
        await k_writer.drain()

        await client.register("weather", PluginManifest())
        _flags, payload = await async_read_frame(k_reader)
        env = Envelope()
        env.ParseFromString(payload)
        assert env.plugin_register.protocol_version == PROTOCOL_VERSION
        await client.close()
        k_writer.close()

    asyncio.run(main())
