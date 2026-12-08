
```markdown

# WireMux

A priority-scheduled multiplexed binary protocol server and client built in Python with `asyncio`, `struct`, FastAPI, SQLite (WAL mode), and Streamlit.

## Architecture

- **`protocol/frame.py`**: Defines a 12-byte big-endian binary header (`!IHBBI`) packing `stream_id`, `priority`, `frame_type`, `flags`, and `payload_len`.
- **`protocol/scheduler.py`**: Slices outbound payloads into fixed-size frames and dispatches them through an `asyncio`-aware `heapq` priority queue (`(priority, sequence)`).
- **`transport/server.py` & `transport/client.py`**: Raw `asyncio` TCP server and client multiplexing concurrent request/response streams over a single persistent socket connection.
- **`storage/db.py`**: SQLite database configured with Write-Ahead Logging (`WAL`) to record batch runs, per-stream completion latencies, and exact frame departure sequences.
- **`api/main.py`**: FastAPI control plane managing the TCP server lifecycle, concurrent batch execution (`POST /batches/run`), and run history queries (`GET /runs`).
- **`ui/dashboard.py`**: Interactive Streamlit dashboard for configuring mixed-priority stream batches and inspecting wire interleaving and completion order.

## Running Locally

1. Create and activate a virtual environment, then install dependencies:
   ```bash
   python -m venv .venv
   .venv\Scripts\activate
   pip install -r requirements.txt

```

2. Start the FastAPI and TCP server:
```bash
uvicorn api.main:app --reload

```


3. Start the Streamlit dashboard in a second terminal:
```bash
streamlit run ui/dashboard.py





