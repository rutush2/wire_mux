from typing import Any, Dict, List
import altair as alt
import pandas as pd
import requests
import streamlit as st

API_BASE_URL = "http://127.0.0.1:8000"

st.set_page_config(page_title="WireMux Inspector", layout="wide")
st.title("WireMux Priority Multiplexer")


def fetch_health() -> Dict[str, Any] | None:
    try:
        resp = requests.get(f"{API_BASE_URL}/health", timeout=3)
        if resp.status_code == 200:
            return resp.json()
    except requests.RequestException:
        return None
    return None


def fetch_runs(limit: int = 25) -> List[Dict[str, Any]]:
    try:
        resp = requests.get(f"{API_BASE_URL}/runs", params={"limit": limit}, timeout=5)
        if resp.status_code == 200:
            return resp.json().get("runs", [])
    except requests.RequestException:
        pass
    return []


def fetch_run_detail(run_id: int) -> Dict[str, Any] | None:
    try:
        resp = requests.get(f"{API_BASE_URL}/runs", params={"run_id": run_id}, timeout=5)
        if resp.status_code == 200:
            return resp.json()
    except requests.RequestException:
        pass
    return None


if "stream_specs" not in st.session_state:
    st.session_state.stream_specs = [
        {
            "label": "Heavy Background Archive",
            "priority": 10,
            "payload_text": "BACKGROUND_DATA_BLOCK_",
            "repeat_factor": 120,
            "start_delay_ms": 0,
        },
        {
            "label": "Standard Report Fetch",
            "priority": 5,
            "payload_text": "STANDARD_QUERY_BLOCK_",
            "repeat_factor": 20,
            "start_delay_ms": 6,
        },
        {
            "label": "Urgent Control Signal",
            "priority": 1,
            "payload_text": "URGENT_STATUS_CHECK",
            "repeat_factor": 1,
            "start_delay_ms": 12,
        },
    ]

if "selected_run_id" not in st.session_state:
    st.session_state.selected_run_id = None


with st.sidebar:
    st.subheader("Transport Status")
    health_data = fetch_health()
    if health_data:
        st.success(f"TCP Connected ({health_data['tcp_endpoint']})")
        st.caption(f"Binary PING RTT: {health_data['ping_rtt_ms']} ms")
    else:
        st.error("FastAPI / TCP Server offline")
        st.caption("Start Uvicorn: uvicorn api.main:app --reload")

    st.divider()
    st.subheader("Batch Configuration")
    batch_label = st.text_input("Batch Label", value="Mid-Stream Preemption Test")
    max_chunk_size = st.select_slider(
        "Max Frame Chunk Size (bytes)",
        options=[64, 128, 256, 512, 1024, 2048],
        value=256,
    )

    st.divider()
    runs = fetch_runs()
    if runs:
        run_options = {
            f"Run #{r['run_id']} - {r['label']} ({r['total_frames']} frames)": r["run_id"]
            for r in runs
        }
        chosen_label = st.selectbox("Inspect Saved Run", options=list(run_options.keys()))
        if chosen_label:
            st.session_state.selected_run_id = run_options[chosen_label]

        if st.button("Clear History", use_container_width=True):
            requests.delete(f"{API_BASE_URL}/runs", timeout=5)
            st.session_state.selected_run_id = None
            st.rerun()
    else:
        st.caption("No saved runs yet.")


st.subheader("Concurrent Stream Queue")
edited_streams = st.data_editor(
    st.session_state.stream_specs,
    num_rows="dynamic",
    use_container_width=True,
    column_config={
        "label": st.column_config.TextColumn(
            "Stream Name", default="New Stream", required=True
        ),
        "priority": st.column_config.NumberColumn(
            "Priority (1 = Highest)",
            min_value=1,
            max_value=100,
            step=1,
            default=5,
            required=True,
        ),
        "payload_text": st.column_config.TextColumn(
            "Base Payload", default="CUSTOM_DATA_BLOCK_", required=True
        ),
        "repeat_factor": st.column_config.NumberColumn(
            "Repeat Multiplier",
            min_value=1,
            max_value=500,
            step=1,
            default=1,
            required=True,
        ),
        "start_delay_ms": st.column_config.NumberColumn(
            "Start Delay (ms)",
            min_value=0,
            max_value=5000,
            step=1,
            default=0,
            required=True,
        ),
    },
    key="streams_editor",
)

run_col, _ = st.columns([1, 3])
with run_col:
    launch_clicked = st.button("Transmit Concurrent Batch", type="primary", use_container_width=True)

if launch_clicked:
    valid_streams = [
        {
            "label": str(row.get("label") or "Custom Stream"),
            "priority": int(row.get("priority") or 5),
            "payload_text": str(row.get("payload_text") or "PAYLOAD_"),
            "repeat_factor": int(row.get("repeat_factor") or 1),
            "start_delay_ms": int(row.get("start_delay_ms") or 0),
        }
        for row in edited_streams
        if row.get("label") or row.get("payload_text")
    ]
    if not valid_streams:
        st.warning("Add at least one valid stream before transmitting.")
    else:
        st.session_state.stream_specs = valid_streams
        payload = {
            "label": batch_label or "Mixed Priority Batch",
            "max_chunk_size": int(max_chunk_size),
            "streams": valid_streams,
        }
        try:
            response = requests.post(f"{API_BASE_URL}/batches/run", json=payload, timeout=15)
            if response.status_code == 200:
                result_detail = response.json()
                st.session_state.selected_run_id = result_detail["run_id"]
                st.rerun()
            else:
                st.error(f"Batch failed ({response.status_code}): {response.text}")
        except requests.RequestException as exc:
            st.error(f"Could not reach FastAPI server: {exc}")


st.divider()

if st.session_state.selected_run_id is not None:
    detail = fetch_run_detail(st.session_state.selected_run_id)
    if detail:
        run_meta = detail["run"]
        streams_data = detail["streams"]
        dispatches_data = detail["dispatches"]

        st.subheader(f"Run #{run_meta['run_id']}: {run_meta['label']}")
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Total Streams", run_meta["total_streams"])
        m2.metric("Total Frames Sent", run_meta["total_frames"])
        m3.metric("Max Chunk Size", f"{run_meta['max_chunk_size']} B")
        m4.metric("Total Batch Time", f"{run_meta['duration_ms']} ms")

        if dispatches_data:
            st.markdown("#### Wire Departure Sequence (Frame Interleaving)")
            df_wire = pd.DataFrame(dispatches_data)
            df_wire["stream_label"] = df_wire.apply(
                lambda r: f"Stream #{r['stream_id']} (P{r['priority']})", axis=1
            )

            wire_chart = (
                alt.Chart(df_wire)
                .mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
                .encode(
                    x=alt.X("wire_sequence:O", title="Wire Departure Order (Frame #)"),
                    y=alt.Y("byte_count:Q", title="Payload Bytes in Frame"),
                    color=alt.Color("stream_label:N", title="Stream"),
                    tooltip=[
                        alt.Tooltip("wire_sequence:Q", title="Wire Sequence"),
                        alt.Tooltip("stream_id:Q", title="Stream ID"),
                        alt.Tooltip("priority:Q", title="Priority"),
                        alt.Tooltip("chunk_index:Q", title="Chunk #"),
                        alt.Tooltip("byte_count:Q", title="Bytes"),
                        alt.Tooltip("is_final:N", title="Final Frame"),
                    ],
                )
                .properties(height=280)
            )
            st.altair_chart(wire_chart, use_container_width=True)

        if streams_data:
            st.markdown("#### Stream Completion Order vs. Priority")
            df_streams = pd.DataFrame(streams_data)

            lat_chart = (
                alt.Chart(df_streams)
                .mark_bar(cornerRadiusTopRight=4, cornerRadiusBottomRight=4)
                .encode(
                    y=alt.Y(
                        "stream_id:N",
                        sort=alt.EncodingSortField(field="completion_order", order="ascending"),
                        title="Stream ID (Ordered by Arrival)",
                    ),
                    x=alt.X("latency_ms:Q", title="Round-Trip Latency (ms)"),
                    color=alt.Color("priority:O", title="Priority"),
                    tooltip=[
                        alt.Tooltip("completion_order:Q", title="Completion Order"),
                        alt.Tooltip("stream_id:Q", title="Stream ID"),
                        alt.Tooltip("priority:Q", title="Priority"),
                        alt.Tooltip("request_bytes:Q", title="Request Bytes"),
                        alt.Tooltip("response_bytes:Q", title="Response Bytes"),
                        alt.Tooltip("latency_ms:Q", title="Latency (ms)"),
                    ],
                )
                .properties(height=220)
            )
            st.altair_chart(lat_chart, use_container_width=True)

            st.dataframe(
                df_streams[
                    [
                        "completion_order",
                        "stream_id",
                        "priority",
                        "request_bytes",
                        "response_bytes",
                        "latency_ms",
                        "response_preview",
                    ]
                ],
                use_container_width=True,
                hide_index=True,
            )
else:
    st.info("Configure your streams above and click Transmit Concurrent Batch to run a live test.")