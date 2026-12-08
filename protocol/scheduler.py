import asyncio
import heapq
from dataclasses import dataclass, field
from typing import List, Optional, Tuple
from protocol.frame import Frame, FrameFlags, FrameType


@dataclass(order=True)
class ScheduledFrame:
    priority: int
    sequence: int
    frame: Frame = field(compare=False)


class PriorityScheduler:
    def __init__(self, max_chunk_size: int = 1024):
        if max_chunk_size <= 0:
            raise ValueError("max_chunk_size must be a positive integer")
        self.max_chunk_size = max_chunk_size
        self._heap: List[ScheduledFrame] = []
        self._sequence_counter: int = 0
        self._item_available = asyncio.Event()
        self._closed: bool = False

    def slice_payload(
        self,
        stream_id: int,
        priority: int,
        payload: bytes,
        frame_type: FrameType = FrameType.DATA,
    ) -> List[Frame]:
        if not payload:
            return [
                Frame(
                    stream_id=stream_id,
                    priority=priority,
                    frame_type=frame_type,
                    flags=FrameFlags.END_STREAM,
                    payload=b"",
                )
            ]

        frames: List[Frame] = []
        total_len = len(payload)

        for offset in range(0, total_len, self.max_chunk_size):
            chunk = payload[offset : offset + self.max_chunk_size]
            is_last = (offset + self.max_chunk_size) >= total_len
            flags = FrameFlags.END_STREAM if is_last else FrameFlags.NONE
            frames.append(
                Frame(
                    stream_id=stream_id,
                    priority=priority,
                    frame_type=frame_type,
                    flags=flags,
                    payload=chunk,
                )
            )

        return frames

    def enqueue_frame(self, frame: Frame) -> None:
        if self._closed:
            raise RuntimeError("Cannot enqueue frame into a closed scheduler")
        entry = ScheduledFrame(
            priority=frame.priority,
            sequence=self._sequence_counter,
            frame=frame,
        )
        self._sequence_counter += 1
        heapq.heappush(self._heap, entry)
        self._item_available.set()

    def enqueue_payload(
        self,
        stream_id: int,
        priority: int,
        payload: bytes,
        frame_type: FrameType = FrameType.DATA,
    ) -> int:
        frames = self.slice_payload(
            stream_id=stream_id,
            priority=priority,
            payload=payload,
            frame_type=frame_type,
        )
        for frame in frames:
            self.enqueue_frame(frame)
        return len(frames)

    async def next_frame(self) -> Optional[Frame]:
        while not self._heap:
            if self._closed:
                return None
            self._item_available.clear()
            await self._item_available.wait()

        entry = heapq.heappop(self._heap)
        if not self._heap and not self._closed:
            self._item_available.clear()
        return entry.frame

    def pending_count(self) -> int:
        return len(self._heap)

    def queue_snapshot(self) -> List[Tuple[int, int, int, int]]:
        ordered = sorted(self._heap)
        return [
            (
                item.priority,
                item.sequence,
                item.frame.stream_id,
                len(item.frame.payload),
            )
            for item in ordered
        ]

    def close(self) -> None:
        self._closed = True
        self._item_available.set()