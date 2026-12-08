import asyncio
import time
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from storage.db import WireMuxDatabase
from transport.client import MultiplexedClient
from transport.server import MultiplexedServer

TCP_HOST = "127.0.0.1"
TCP_PORT = 9000


class StreamSpec(BaseModel):
    label: str = Field(default="stream", min_length=1, max_length=64)
    priority: int = Field(default=5, ge=1, le=100)
    payload_text: str = Field(default="sample payload", min_length=1)
    repeat_factor: int = Field(default=1, ge=1, le=500)
    start_delay_ms: int = Field(default=0, ge=0, le=5000)


class BatchRunRequest(BaseModel):
    label: str = Field(default="Mixed Priority Batch", min_length=1, max_length=100)
    max_chunk_size: int = Field(default=256, ge=64, le=8192)
    streams: List[StreamSpec] = Field(min_length=1, max_length=50)


db = WireMuxDatabase()
tcp_server = MultiplexedServer(host=TCP_HOST, port=TCP_PORT, max_chunk_size=256, frame_delay_ms=2.0)
batch_lock = asyncio.Lock()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await tcp_server.start()
    try:
        yield
    finally:
        await tcp_server.stop()


app = FastAPI(title="WireMux Control Plane", lifespan=lifespan)


@app.get("/health", include_in_schema=False)
async def health() -> Dict[str, Any]:
    client = MultiplexedClient(host=TCP_HOST, port=TCP_PORT)
    try:
        await client.connect()
        rtt_ms = await client.ping()
    finally:
        await client.close()

    return {
        "status": "ok",
        "tcp_endpoint": f"{TCP_HOST}:{TCP_PORT}",
        "ping_rtt_ms": rtt_ms,
    }


async def _dispatch_delayed_stream(
    client: MultiplexedClient,
    payload: bytes,
    priority: int,
    start_delay_ms: int,
):
    if start_delay_ms > 0:
        await asyncio.sleep(start_delay_ms / 1000.0)
    return await client.send_request(payload=payload, priority=priority)


@app.post("/batches/run", tags=["1. Create & Execute"])
async def run_batch(request: BatchRunRequest) -> Dict[str, Any]:
    async with batch_lock:
        tcp_server.max_chunk_size = request.max_chunk_size
        tcp_server.dispatch_log.clear()

        client = MultiplexedClient(
            host=TCP_HOST,
            port=TCP_PORT,
            max_chunk_size=request.max_chunk_size,
        )

        prepared_items: List[tuple[StreamSpec, bytes]] = []
        for item in request.streams:
            raw_payload = (item.payload_text * item.repeat_factor).encode("utf-8")
            prepared_items.append((item, raw_payload))

        batch_start = time.perf_counter()
        try:
            await client.connect()
            tasks = [
                asyncio.create_task(
                    _dispatch_delayed_stream(
                        client=client,
                        payload=raw_payload,
                        priority=item.priority,
                        start_delay_ms=item.start_delay_ms,
                    )
                )
                for item, raw_payload in prepared_items
            ]
            results = await asyncio.gather(*tasks)
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"Multiplexed transport error: {exc}")
        finally:
            await client.close()

        total_duration_ms = round((time.perf_counter() - batch_start) * 1000, 2)

        stream_records: List[Dict[str, Any]] = []
        for (spec, req_bytes), res in zip(prepared_items, results):
            decoded_resp = res.payload.decode("utf-8", errors="replace")
            preview = decoded_resp[:120] + ("..." if len(decoded_resp) > 120 else "")
            stream_records.append(
                {
                    "stream_id": res.stream_id,
                    "priority": res.priority,
                    "request_bytes": len(req_bytes),
                    "response_bytes": len(res.payload),
                    "completion_order": res.completion_order,
                    "latency_ms": res.latency_ms,
                    "response_preview": f"[{spec.label}] {preview}",
                }
            )

        dispatch_records = [
            {
                "stream_id": d.stream_id,
                "priority": d.priority,
                "chunk_index": d.chunk_index,
                "byte_count": d.byte_count,
                "is_final": d.is_final,
            }
            for d in tcp_server.dispatch_log
        ]

        run_id = db.save_batch_run(
            label=request.label,
            max_chunk_size=request.max_chunk_size,
            duration_ms=total_duration_ms,
            streams=stream_records,
            dispatches=dispatch_records,
        )

        detail = db.get_run_detail(run_id)
        assert detail is not None
        return detail["run"]


@app.get("/runs", tags=["2. Inspect History"])
def get_runs(run_id: Optional[int] = None, limit: int = 25) -> Dict[str, Any]:
    if run_id is not None:
        detail = db.get_run_detail(run_id)
        if detail is None:
            raise HTTPException(status_code=404, detail=f"Run {run_id} not found")
        return detail
    return {"runs": db.list_runs(limit=limit)}


@app.delete("/runs", include_in_schema=False)
def clear_runs() -> Dict[str, str]:
    db.clear_history()
    return {"status": "cleared"}