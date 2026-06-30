"""Schemas PyArrow das tabelas Silver."""
from __future__ import annotations

import pyarrow as pa

# CCV por (região, device, cdn) x janela de 1 min.
CCV_MINUTE_SCHEMA = pa.schema([
    ("window_start", pa.timestamp("ms")),
    ("region", pa.string()),
    ("device_type", pa.string()),
    ("cdn", pa.string()),
    ("ccv", pa.int64()),
])

# QoE agregada por CDN x janela de 1 min (sinal runtime).
QOE_CDN_MINUTE_SCHEMA = pa.schema([
    ("window_start", pa.timestamp("ms")),
    ("cdn", pa.string()),
    ("events", pa.int64()),
    ("heartbeats", pa.int64()),
    ("buffer_starts", pa.int64()),
    ("errors", pa.int64()),
    ("sessions", pa.int64()),
    ("rebuffer_event_rate", pa.float64()),
    ("error_rate", pa.float64()),
    ("avg_bitrate_kbps", pa.float64()),
])

# QoE por sessão (sessionização + enriquecimento SCTE-35).
QOE_SESSION_SCHEMA = pa.schema([
    ("session_id", pa.string()),
    ("user_id", pa.string()),
    ("content_id", pa.string()),
    ("region", pa.string()),
    ("state", pa.string()),
    ("device_type", pa.string()),
    ("cdn", pa.string()),
    ("schema_version", pa.string()),
    ("network_type", pa.string()),
    ("first_ts", pa.timestamp("ms")),
    ("last_ts", pa.timestamp("ms")),
    ("watch_ms", pa.float64()),
    ("n_events", pa.int64()),
    ("heartbeats", pa.int64()),
    ("started", pa.bool_()),
    ("completed", pa.bool_()),
    ("exit_before_video_start", pa.bool_()),
    ("startup_ms", pa.float64()),
    ("rebuffer_ms", pa.float64()),
    ("rebuffer_count", pa.int64()),
    ("rebuffering_ratio", pa.float64()),
    ("avg_bitrate_kbps", pa.float64()),
    ("error_count", pa.int64()),
    ("ended_with_error", pa.bool_()),
    ("in_ad_break", pa.bool_()),
    ("ad_break_marker_id", pa.string()),
    ("ad_break_event_id_scte", pa.int64()),
    ("ad_breaks_overlapping", pa.int64()),
])

# Side output: eventos atrasados além do allowed lateness.
LATE_SCHEMA = pa.schema([
    ("source", pa.string()),
    ("session_id", pa.string()),
    ("event_type", pa.string()),
    ("event_ts", pa.timestamp("ms")),
])
