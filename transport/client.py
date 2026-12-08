import asyncio
import time
from dataclasses import dataclass
from typing import Dict, Optional
from protocol.frame import Frame, FrameFlags, FrameType, read_frame
from protocol.scheduler import PriorityScheduler


@dataclass
class StreamResult:
    stream_id: int
    priority: int
    payload: bytes
    latency_ms: float
    completion_order: int


class MultiplexedClient:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 9000,
        max_chunk_size: int = 1024,
    ):
        self.host = host
        self.port = port
        self.max_chunk_size = max_chunk_size
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._scheduler: Optional[PriorityScheduler] = None
        self._reader_task: Optional[asyncio.Task] = None
        self._writer_task: Optional[asyncio.Task] = None
        self._next_stream_id: int = 1
        self._completion_counter: int = 0
        self._pending_futures: Dict[int, asyncio.Future[bytes]] = {}
        self._response_buffers: Dict[int, bytearray] = {}

    async def connect(self) -> None:
        if self._writer is not None and not self._writer.is_closing():
            return
        self._reader, self._writer = await asyncio.open_connection(
            self.host, self.port
        )
        self._scheduler = PriorityScheduler(max_chunk_size=self.max_chunk_size)
        self._reader_task = asyncio.create_task(self._read_loop())
        self._writer_task = asyncio.create_task(self._write_loop())

    async def _write_loop(self) -> None:
        assert self._writer is not None
        assert self._scheduler is not None
        try:
            while True:
                frame = await self._scheduler.next_frame()
                if frame is None:
                    break
                self._writer.write(frame.encode())
                await self._writer.drain()
        except (ConnectionResetError, BrokenPipeError):
            pass

    async def _read_loop(self) -> None:
        assert self._reader is not None
        try:
            while True:
                frame = await read_frame(self._reader)
                if frame is None:
                    break

                future = self._pending_futures.get(frame.stream_id)
                if future is None or future.done():
                    continue

                buf = self._response_buffers.setdefault(frame.stream_id, bytearray())
                buf.extend(frame.payload)

                if frame.flags & FrameFlags.END_STREAM:
                    completed_bytes = bytes(self._response_buffers.pop(frame.stream_id))
                    self._pending_futures.pop(frame.stream_id, None)
                    if frame.frame_type == FrameType.ERROR:
                        future.set_exception(
                            RuntimeError(completed_bytes.decode("utf-8", errors="replace"))
                        )
                    else:
                        future.set_result(completed_bytes)
        except Exception as exc:
            for stream_id, future in list(self._pending_futures.items()):
                if not future.done():
                    future.set_exception(exc)
            self._pending_futures.clear()
            self._response_buffers.clear()

    async def send_request(
        self,
        payload: bytes,
        priority: int = 5,
        timeout: float = 10.0,
    ) -> StreamResult:
        if self._writer is None or self._writer.is_closing() or self._scheduler is None:
            raise RuntimeError("Client is not connected; call connect() first")

        stream_id = self._next_stream_id
        self._next_stream_id += 2

        loop = asyncio.get_running_loop()
        future: asyncio.Future[bytes] = loop.create_future()
        self._pending_futures[stream_id] = future

        start_time = time.perf_counter()
        self._scheduler.enqueue_payload(
            stream_id=stream_id,
            priority=priority,
            payload=payload,
            frame_type=FrameType.DATA,
        )

        try:
            response_bytes = await asyncio.wait_for(future, timeout=timeout)
        finally:
            self._pending_futures.pop(stream_id, None)
            self._response_buffers.pop(stream_id, None)

        elapsed_ms = round((time.perf_counter() - start_time) * 1000, 2)
        self._completion_counter += 1

        return StreamResult(
            stream_id=stream_id,
            priority=priority,
            payload=response_bytes,
            latency_ms=elapsed_ms,
            completion_order=self._completion_counter,
        )

    async def ping(self, payload: bytes = b"ping", timeout: float = 5.0) -> float:
        if self._writer is None or self._writer.is_closing() or self._scheduler is None:
            raise RuntimeError("Client is not connected; call connect() first")

        stream_id = self._next_stream_id
        self._next_stream_id += 2

        loop = asyncio.get_running_loop()
        future: asyncio.Future[bytes] = loop.create_future()
        self._pending_futures[stream_id] = future

        start_time = time.perf_counter()
        self._scheduler.enqueue_frame(
            Frame(
                stream_id=stream_id,
                priority=0,
                frame_type=FrameType.PING,
                flags=FrameFlags.END_STREAM,
                payload=payload,
            )
        )
        await asyncio.wait_for(future, timeout=timeout)
        return round((time.perf_counter() - start_time) * 1000, 2)

    async def close(self) -> None:
        if self._scheduler is not None:
            self._scheduler.close()
        if self._writer_task is not None:
            await self._writer_task
            self._writer_task = None
        if self._writer is not None and not self._writer.is_closing():
            self._writer.close()
            await self._writer.wait_closed()
            self._writer = None
        if self._reader_task is not None:
            self._reader_task.cancel()
            await asyncio.gather(self._reader_task, return_exceptions=True)
            self._reader_task = None