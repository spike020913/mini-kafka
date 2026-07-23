"""Cross-language codec test (pure stdlib — runs without grpc or a cluster).

tests/golden.bin is written by the C++ unit tests (MK_WRITE_GOLDEN=...); this
pins the byte layout both implementations must agree on.
"""
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "clients" / "python"))

from minikafka.records import CorruptRecord, encode_frame, iter_frames  # noqa: E402

GOLDEN = ROOT / "tests" / "golden.bin"


def test_golden_parses_to_known_records():
    frames = list(iter_frames(GOLDEN.read_bytes()))
    assert len(frames) == 2
    a, b = frames
    assert (a.offset, a.producer_id, a.seq, a.timestamp_ms) == (5, 42, 7, 1700000000000)
    assert (a.key, a.value) == (b"k1", b"hello")
    assert (b.offset, b.producer_id, b.seq) == (6, -1, 0)
    assert (b.key, b.value) == (b"", b"world")


def test_python_encoder_matches_cpp_bytes():
    buf = encode_frame(5, 42, 7, 1700000000000, b"k1", b"hello")
    buf += encode_frame(6, -1, 0, 1700000000001, b"", b"world")
    assert buf == GOLDEN.read_bytes()


def test_crc_detects_corruption():
    data = bytearray(GOLDEN.read_bytes())
    data[20] ^= 0x01  # flip a bit inside record 0's body
    with pytest.raises(CorruptRecord):
        list(iter_frames(bytes(data)))
