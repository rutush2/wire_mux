import asyncio
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Dict, List, Optional
from protocol.frame import Frame, FrameFlags, FrameType, read_frame
from protocol.scheduler import PriorityScheduler


@dataclass
class DispatchRecord:
    stream_id: int
    priority: int
    chunk_index: int
    byte_count: int
    is_final: bool


@dataclass
class InboundStream:
    stream_id: int
    priority: int
    buffer: bytearray = field(default_factory=bytearray)


HandlerFunc = Callable[[int, int, bytes], Awaitable[bytes]]


class MultiplexedServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 9000,
        max_chunk_size: int = 1024,
        frame_delay_ms: float = 2.0,
        handler: Optional[HandlerFunc] = None,
    ):
        self.host = host
        self.port = port
        self.max_chunk_size = max_chunk_size
        self.frame_delay_ms = frame_delay_ms
        self.handler = handler or self._default_handler
        self._server: Optional[asyncio.AbstractServer] = None
        self.dispatch_log: List[DispatchRecord] = []

    async def _default_handler(self, stream_id: int, priority: int, payload: bytes) -> bytes:
        text = payload.decode("utf-8", errors="replace")
        response_text = f"[stream={stream_id} priority={priority}] processed: {text}"
        return response_text.encode("utf-8")

    async def _writer_loop(
        self,
        writer: asyncio.StreamWriter,
        scheduler: PriorityScheduler,
    ) -> None:
        chunk_counters: Dict[int, int] = {}
        try:
            while True:
                frame = await scheduler.next_frame()
                if frame is None:
                    break
                writer.write(frame.encode())
                await writer.drain()

                idx = chunk_counters.get(frame.stream_id, 0) + 1
                chunk_counters[frame.stream_id] = idx
                self.dispatch_log.append(
                    DispatchRecord(
                        stream_id=frame.stream_id,
                        priority=frame.priority,
                        chunk_index=idx,
                        byte_count=len(frame.payload),
                        is_final=bool(frame.flags & FrameFlags.END_STREAM),
                    )
                )

                if self.frame_delay_ms > 0 and frame.frame_type == FrameType.DATA:
                    await asyncio.sleep(self.frame_delay_ms / 1000.0)
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            if not writer.is_closing():
                writer.close()
                await writer.wait_closed()

    async def _process_stream(
        self,
        stream: InboundStream,
        scheduler: PriorityScheduler,
    ) -> None:
        try:
            response_bytes = await self.handler(
                stream.stream_id,
                stream.priority,
                bytes(stream.buffer),
            )
            scheduler.enqueue_payload(
                stream_id=stream.stream_id,
                priority=stream.priority,
                payload=response_bytes,
                frame_type=FrameType.DATA,
            )
        except Exception as exc:
            error_bytes = str(exc).encode("utf-8")
            scheduler.enqueue_payload(
                stream_id=stream.stream_id,
                priority=stream.priority,
                payload=error_bytes,
                frame_type=FrameType.ERROR,
            )

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        scheduler = PriorityScheduler(max_chunk_size=self.max_chunk_size)
        inbound_streams: Dict[int, InboundStream] = {}
        active_tasks: set[asyncio.Task] = set()
        writer_task = asyncio.create_task(self._writer_loop(writer, scheduler))

        try:
            while True:
                frame = await read_frame(reader)
                if frame is None:
                    break

                if frame.frame_type == FrameType.PING:
                    pong = Frame(
                        stream_id=frame.stream_id,
                        priority=0,
                        frame_type=FrameType.PING,
                        flags=FrameFlags.END_STREAM,
                        payload=frame.payload,
                    )
                    scheduler.enqueue_frame(pong)
                    continue

                stream = inbound_streams.get(frame.stream_id)
                if stream is None:
                    stream = InboundStream(
                        stream_id=frame.stream_id,
                        priority=frame.priority,
                    )
                    inbound_streams[frame.stream_id] = stream

                stream.buffer.extend(frame.payload)

                if frame.flags & FrameFlags.END_STREAM:
                    completed_stream = inbound_streams.pop(frame.stream_id)
                    task = asyncio.create_task(
                        self._process_stream(completed_stream, scheduler)
                    )
                    active_tasks.add(task)
                    task.add_done_callback(active_tasks.discard)
        except ConnectionError:
            pass
        finally:
            if active_tasks:
                await asyncio.gather(*active_tasks, return_exceptions=True)
            scheduler.close()
            await writer_task

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_client,
            host=self.host,
            port=self.port,
        )

    async def serve_forever(self) -> None:
        if self._server is None:
            await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None