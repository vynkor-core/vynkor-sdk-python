"""Golden frames from vynkor-wire (testdata/golden_frames.json, vendored
byte-identical as tests/golden/golden_frames.json). The Rust crate generates
the file; this test checks the Python codec decodes every vector the same way
and that protobuf bytes and canonical JSON round-trip."""

import hashlib
import io
import json
import pathlib
import struct

import pytest
from google.protobuf import json_format

from vynkor import vynkor_protocol_pb2 as pb
from vynkor.errors import (
    VynkorFrameCrcMismatch,
    VynkorFrameMagicMismatch,
    VynkorPayloadTooLarge,
)
from vynkor.framing import (
    FLAG_FRAGMENTED,
    FLAG_MAC_PRESENT,
    HEADER_FMT,
    compute_tag,
    derive_session_key,
    header_bytes_for,
    parse_frag_header,
    read_frame,
    read_frame_from_bytes,
    verify_tag,
)

GOLDEN = json.loads(
    (pathlib.Path(__file__).parent / "golden" / "golden_frames.json").read_text()
)
FRAMES = GOLDEN["frames"]
OK_FRAMES = [f for f in FRAMES if f["expect"]["ok"]]
ERR_FRAMES = [f for f in FRAMES if not f["expect"]["ok"]]
MV = GOLDEN["mac_vectors"][0]
KEY = bytes.fromhex(MV["session_key_hex"])

ERRORS = {
    "magic_mismatch": VynkorFrameMagicMismatch,
    "crc_mismatch": VynkorFrameCrcMismatch,
    "payload_too_large": VynkorPayloadTooLarge,
}


def test_format_version():
    assert GOLDEN["format_version"] == 1


def test_mac_vector():
    key = derive_session_key(
        bytes.fromhex(MV["jwt_secret_hex"]),
        bytes.fromhex(MV["session_nonce_hex"]),
        MV["plugin_id"],
    )
    assert key.hex() == MV["session_key_hex"]
    tag = compute_tag(key, bytes.fromhex(MV["header_hex"]), bytes.fromhex(MV["payload_hex"]))
    assert tag.hex() == MV["tag_hex"]


def _check_payload(expect, payload):
    if "payload_hex" in expect:
        assert payload.hex() == expect["payload_hex"]
    else:
        assert len(payload) == expect["payload_len"]
        assert hashlib.sha256(payload).hexdigest() == expect["payload_sha256"]


@pytest.mark.parametrize("vec", OK_FRAMES, ids=lambda v: v["name"])
def test_frame_decodes(vec):
    wire = bytes.fromhex(vec["wire_hex"])
    expect = vec["expect"]

    flags, payload = read_frame_from_bytes(wire)
    assert flags == expect["flags"]
    _check_payload(expect, payload)

    target = struct.unpack(HEADER_FMT, wire[:44])[3].split(b"\x00", 1)[0].decode()
    assert target == expect["target"]

    if "mac_valid" in expect:
        assert flags & FLAG_MAC_PRESENT
        tag = wire[-32:]
        header = header_bytes_for(flags, wire[8:40], payload)
        assert verify_tag(KEY, header, payload, tag) is expect["mac_valid"]
        if expect["mac_valid"]:
            assert read_frame_from_bytes(wire, KEY) == (flags, payload)
            assert read_frame(io.BytesIO(wire), KEY) == payload
        else:
            with pytest.raises(Exception, match="MAC verification failed"):
                read_frame_from_bytes(wire, KEY)
    else:
        assert read_frame(io.BytesIO(wire)) == payload

    if "fragment" in expect:
        assert flags & FLAG_FRAGMENTED
        fe = expect["fragment"]
        fh = parse_frag_header(payload)
        assert fh == (fe["fragment_id"], fe["sequence"], fe["total"], fe["stream_id"])
        assert payload[10:].hex() == fe["chunk_hex"]


@pytest.mark.parametrize("vec", ERR_FRAMES, ids=lambda v: v["name"])
def test_frame_rejected(vec):
    wire = bytes.fromhex(vec["wire_hex"])
    with pytest.raises(ERRORS[vec["expect"]["error"]]):
        read_frame_from_bytes(wire)
    with pytest.raises(ERRORS[vec["expect"]["error"]]):
        read_frame(io.BytesIO(wire))


@pytest.mark.parametrize("vec", GOLDEN["protobuf"], ids=lambda v: v["name"])
def test_protobuf_vector(vec):
    assert vec["message"] == "vynkor.Envelope"
    raw = bytes.fromhex(vec["bytes_hex"])

    decoded = pb.Envelope()
    decoded.ParseFromString(raw)
    assert json_format.MessageToDict(decoded) == vec["json"]

    from_json = json_format.ParseDict(vec["json"], pb.Envelope())
    assert from_json.SerializeToString() == raw
