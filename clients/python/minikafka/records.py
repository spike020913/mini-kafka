"""Log-frame codec (pure stdlib; mirrors src/record.h).

Frame layout (little-endian):
    u32 body_len | u32 crc32(body) | body
    body: u64 offset | i64 producer_id | u32 seq | u64 timestamp_ms
          | u32 klen | key | u32 vlen | value

The broker ships raw log frames in FetchResponse.frames; consumers parse them
here. zlib.crc32 implements the same CRC-32 (IEEE, reflected) as the broker;
tests/golden.bin (written by the C++ unit tests) pins cross-language parity.
"""
from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

FRAME_HEADER = 8
BODY_FIXED = 36


class CorruptRecord(Exception):
    pass


@dataclass(frozen=True)
class Frame:
    offset: int
    producer_id: int
    seq: int
    timestamp_ms: int
    key: bytes
    value: bytes


def iter_frames(buf: bytes):
    """Yields Frame for every complete frame in buf; validates CRCs."""
    pos = 0
    n = len(buf)
    while pos + FRAME_HEADER <= n:
        body_len, crc = struct.unpack_from("<II", buf, pos)
        end = pos + FRAME_HEADER + body_len
        if body_len < BODY_FIXED or end > n:
            raise CorruptRecord(f"bad frame at byte {pos}")
        body = buf[pos + FRAME_HEADER:end]
        if zlib.crc32(body) & 0xFFFFFFFF != crc:
            raise CorruptRecord(f"crc mismatch at byte {pos}")
        offset, pid, seq, ts = struct.unpack_from("<QqIQ", body, 0)
        (klen,) = struct.unpack_from("<I", body, 28)
        key = body[32:32 + klen]
        (vlen,) = struct.unpack_from("<I", body, 32 + klen)
        value = body[36 + klen:36 + klen + vlen]
        yield Frame(offset, pid, seq, ts, bytes(key), bytes(value))
        pos = end


def encode_frame(offset: int, pid: int, seq: int, ts_ms: int, key: bytes,
                 value: bytes) -> bytes:
    """Inverse of iter_frames (used only by tests)."""
    body = struct.pack("<QqIQ", offset, pid, seq, ts_ms)
    body += struct.pack("<I", len(key)) + key
    body += struct.pack("<I", len(value)) + value
    return struct.pack("<II", len(body), zlib.crc32(body) & 0xFFFFFFFF) + body
