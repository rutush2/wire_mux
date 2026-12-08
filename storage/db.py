import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional


def local_now_iso() -> str:
    return datetime.now().astimezone().isoformat()


class WireMuxDatabase:
    def __init__(self, db_path: str = "data/wire_mux.db"):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS batch_runs (
                    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    label TEXT NOT NULL,
                    max_chunk_size INTEGER NOT NULL,
                    total_streams INTEGER NOT NULL,
                    total_frames INTEGER NOT NULL,
                    duration_ms REAL NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS stream_results (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id INTEGER NOT NULL,
                    stream_id INTEGER NOT NULL,
                    priority INTEGER NOT NULL,
                    request_bytes INTEGER NOT NULL,
                    response_bytes INTEGER NOT NULL,
                    completion_order INTEGER NOT NULL,
                    latency_ms REAL NOT NULL,
                    response_preview TEXT NOT NULL,
                    FOREIGN KEY (run_id) REFERENCES batch_runs(run_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS dispatch_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id INTEGER NOT NULL,
                    wire_sequence INTEGER NOT NULL,
                    stream_id INTEGER NOT NULL,
                    priority INTEGER NOT NULL,
                    chunk_index INTEGER NOT NULL,
                    byte_count INTEGER NOT NULL,
                    is_final INTEGER NOT NULL,
                    FOREIGN KEY (run_id) REFERENCES batch_runs(run_id) ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_stream_results_run
                    ON stream_results(run_id, completion_order);

                CREATE INDEX IF NOT EXISTS idx_dispatch_records_run
                    ON dispatch_records(run_id, wire_sequence);
                """
            )

    def save_batch_run(
        self,
        label: str,
        max_chunk_size: int,
        duration_ms: float,
        streams: List[Dict[str, Any]],
        dispatches: List[Dict[str, Any]],
    ) -> int:
        created_at = local_now_iso()
        with self._connect() as conn:
            cursor = conn.execute(
                """
                INSERT INTO batch_runs (
                    label, max_chunk_size, total_streams, total_frames, duration_ms, created_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    label,
                    max_chunk_size,
                    len(streams),
                    len(dispatches),
                    round(duration_ms, 2),
                    created_at,
                ),
            )
            run_id = int(cursor.lastrowid)

            conn.executemany(
                """
                INSERT INTO stream_results (
                    run_id, stream_id, priority, request_bytes, response_bytes,
                    completion_order, latency_ms, response_preview
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        run_id,
                        int(s["stream_id"]),
                        int(s["priority"]),
                        int(s["request_bytes"]),
                        int(s["response_bytes"]),
                        int(s["completion_order"]),
                        round(float(s["latency_ms"]), 2),
                        str(s["response_preview"]),
                    )
                    for s in streams
                ],
            )

            conn.executemany(
                """
                INSERT INTO dispatch_records (
                    run_id, wire_sequence, stream_id, priority, chunk_index, byte_count, is_final
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        run_id,
                        idx,
                        int(d["stream_id"]),
                        int(d["priority"]),
                        int(d["chunk_index"]),
                        int(d["byte_count"]),
                        1 if d["is_final"] else 0,
                    )
                    for idx, d in enumerate(dispatches, start=1)
                ],
            )
            return run_id

    def list_runs(self, limit: int = 25) -> List[Dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT run_id, label, max_chunk_size, total_streams, total_frames, duration_ms, created_at
                FROM batch_runs
                ORDER BY run_id DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [dict(row) for row in rows]

    def get_run_detail(self, run_id: int) -> Optional[Dict[str, Any]]:
        with self._connect() as conn:
            run_row = conn.execute(
                """
                SELECT run_id, label, max_chunk_size, total_streams, total_frames, duration_ms, created_at
                FROM batch_runs
                WHERE run_id = ?
                """,
                (run_id,),
            ).fetchone()
            if run_row is None:
                return None

            stream_rows = conn.execute(
                """
                SELECT stream_id, priority, request_bytes, response_bytes,
                       completion_order, latency_ms, response_preview
                FROM stream_results
                WHERE run_id = ?
                ORDER BY completion_order ASC
                """,
                (run_id,),
            ).fetchall()

            dispatch_rows = conn.execute(
                """
                SELECT wire_sequence, stream_id, priority, chunk_index, byte_count, is_final
                FROM dispatch_records
                WHERE run_id = ?
                ORDER BY wire_sequence ASC
                """,
                (run_id,),
            ).fetchall()

            return {
                "run": dict(run_row),
                "streams": [dict(r) for r in stream_rows],
                "dispatches": [
                    {
                        **dict(r),
                        "is_final": bool(r["is_final"]),
                    }
                    for r in dispatch_rows
                ],
            }

    def clear_history(self) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM dispatch_records;")
            conn.execute("DELETE FROM stream_results;")
            conn.execute("DELETE FROM batch_runs;")
            conn.execute("DELETE FROM sqlite_sequence WHERE name IN ('batch_runs', 'stream_results', 'dispatch_records');")