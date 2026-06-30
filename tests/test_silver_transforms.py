"""Testes das transformações puras da Silver."""
from __future__ import annotations

from datetime import datetime, timezone

from maracana.common.timeutil import parse_iso
from maracana.silver import transforms as T


def _evt(eid: str, etype: str, ts: str, **extra) -> dict:
    e = {
        "event_id": eid,
        "session_id": "sess-1",
        "user_id": "u1",
        "content_id": "c1",
        "cdn": "cdn-b",
        "geo": {"region": "S", "state": "RS"},
        "device": {"type": "mobile"},
        "event_type": etype,
        "event_ts": parse_iso(ts),
        **extra,
    }
    return e


def test_ccv_counts_distinct_sessions():
    acc = T.ccv_fold(None, _evt("e1", "heartbeat", "2026-05-20T22:00:00Z"))
    acc = T.ccv_fold(acc, _evt("e2", "heartbeat", "2026-05-20T22:00:01Z", session_id="sess-2"))
    assert len(acc) == 2


def test_dedup_by_event_id_in_finalize_session():
    events = [
        _evt("dup", "heartbeat", "2026-05-20T22:00:00Z"),
        _evt("dup", "heartbeat", "2026-05-20T22:00:05Z"),  # duplicata
        _evt("e2", "video_end", "2026-05-20T22:01:00Z"),
    ]
    row = T.finalize_session(events, [])
    assert row is not None
    assert row["n_events"] == 2
    assert row["completed"] is True


def test_rebuffering_ratio_from_buffer_pairs():
    events = [
        _evt("e1", "video_start", "2026-05-20T22:00:00Z"),
        _evt("e2", "buffer_start", "2026-05-20T22:00:10Z"),
        _evt("e3", "buffer_end", "2026-05-20T22:00:15Z"),  # 5s rebuffer
        _evt("e4", "heartbeat", "2026-05-20T22:01:00Z"),
        _evt("e5", "video_end", "2026-05-20T22:01:00Z"),
    ]
    row = T.finalize_session(events, [])
    assert row is not None
    assert row["rebuffer_count"] == 1
    assert row["rebuffer_ms"] == 5000.0
    assert row["rebuffering_ratio"] > 0
