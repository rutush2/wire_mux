import asyncio
import struct
from dataclasses import dataclass
from enum import IntEnum, IntFlag
from typing import Optional

HEADER_FORMAT = "!IHBBI"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
MAX_PAYLOAD_SIZE = 1024 * 1024


class FrameType(IntEnum):
    DATA = 0x01
    END_STREAM = 0x02
    PING = 0x03
    ERROR = 0x04


class FrameFlags(IntFlag):
    NONE = 0x00
    END_STREAM = 0x01


@dataclass
class Frame:
    stream_id: int
    priority: int
    frame_type: FrameType
    flags: FrameFlags
    payload: bytes = b""

    def encode(self) -> bytes:
        payload_len = len(self.payload)
        if payload_len > MAX_PAYLOAD_SIZE:
            raise ValueError(
                f"Payload size {payload_len} exceeds maximum allowed {MAX_PAYLOAD_SIZE} bytes"
            )
        header = struct.pack(
            HEADER_FORMAT,
            self.stream_id,
            self.priority,
            int(self.frame_type),
            int(self.flags),
            payload_len,
        )
        return header + self.payload

    @classmethod
    def decode_header(cls, header_bytes: bytes) -> tuple[int, int, FrameType, FrameFlags, int]:
        if len(header_bytes) != HEADER_SIZE:
            raise ValueError(
                f"Expected {HEADER_SIZE}-byte header, received {len(header_bytes)} bytes"
            )
        stream_id, priority, raw_type, raw_flags, payload_len = struct.unpack(
            HEADER_FORMAT, header_bytes
        )
        return (
            stream_id,
            priority,
            FrameType(raw_type),
            FrameFlags(raw_flags),
            payload_len,
        )

    @classmethod
    def decode(cls, raw_bytes: bytes) -> "Frame":
        if len(raw_bytes) < HEADER_SIZE:
            raise ValueError("Buffer too short to contain a complete frame header")
        stream_id, priority, frame_type, flags, payload_len = cls.decode_header(
            raw_bytes[:HEADER_SIZE]
        )
        expected_total = HEADER_SIZE + payload_len
        if len(raw_bytes) < expected_total:
            raise ValueError(
                f"Incomplete frame: expected {expected_total} bytes, got {len(raw_bytes)}"
            )
        payload = raw_bytes[HEADER_SIZE:expected_total]
        return cls(
            stream_id=stream_id,
            priority=priority,
            frame_type=frame_type,
            flags=flags,
            payload=payload,
        )


async def read_frame(reader: asyncio.StreamReader) -> Optional[Frame]:
    try:
        header_bytes = await reader.readexactly(HEADER_SIZE)
    except asyncio.IncompleteReadError as exc:
        if len(exc.partial) == 0:
            return None
        raise ConnectionError("Connection closed mid-header") from exc

    stream_id, priority, frame_type, flags, payload_len = Frame.decode_header(header_bytes)
    if payload_len > MAX_PAYLOAD_SIZE:
        raise ValueError(
            f"Incoming payload length {payload_len} exceeds limit of {MAX_PAYLOAD_SIZE} bytes"
        )

    try:
        payload = await reader.readexactly(payload_len) if payload_len > 0 else b""
    except asyncio.IncompleteReadError as exc:
        raise ConnectionError("Connection closed mid-payload") from exc

    return Frame(
        stream_id=stream_id,
        priority=priority,
        frame_type=frame_type,
        flags=flags,
        payload=payload,
    )