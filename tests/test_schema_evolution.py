"""Smoke test de propagação network_type pelo data lake (F6)."""
from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from maracana.common.config import load_config
from maracana.silver import transforms as T


@pytest.fixture
def cfg():
    return load_config()


def _has_parquet(base: Path, table: str) -> bool:
    return bool(list(base.glob(f"{table}/**/*.parquet")))


def test_parse_applies_v1_defaults():
    raw = {
        "event_id": "e1",
        "session_id": "s1",
        "timestamp": "2026-05-20T21:45:00.000Z",
        "event_type": "heartbeat",
        "cdn": "cdn-a",
    }
    parsed = T.parse_event(raw)
    assert parsed is not None
    assert parsed["schema_version"] == "v1"
    assert "network_type" not in parsed or parsed.get("network_type") is None


def test_finalize_session_propagates_network_type(cfg):
    events = [
        T.parse_event({
            "event_id": "e1", "session_id": "s1", "user_id": "u1",
            "timestamp": "2026-05-20T21:45:00.000Z", "event_type": "video_start",
            "content_id": "c1", "cdn": "cdn-a", "geo": {"region": "S"},
            "device": {"type": "mobile"}, "schema_version": "v2", "network_type": "cellular",
        }),
        T.parse_event({
            "event_id": "e2", "session_id": "s1", "user_id": "u1",
            "timestamp": "2026-05-20T21:45:30.000Z", "event_type": "heartbeat",
            "content_id": "c1", "cdn": "cdn-a", "geo": {"region": "S"},
            "device": {"type": "mobile"}, "schema_version": "v2", "network_type": "cellular",
        }),
    ]
    row = T.finalize_session(events, [])
    assert row is not None
    assert row["schema_version"] == "v2"
    assert row["network_type"] == "cellular"


@pytest.mark.skipif(
    not _has_parquet(load_config().paths.gold, "qoe_sessions"),
    reason="Gold ausente — rode make gold",
)
def test_gold_has_v2_sessions_with_network_type(cfg):
    g = str(cfg.paths.gold / "qoe_sessions" / "**" / "*.parquet")
    row = duckdb.connect().execute(f"""
        SELECT
          count(*) FILTER (WHERE schema_version='v2') AS v2,
          count(*) FILTER (WHERE network_type != 'unknown') AS known
        FROM read_parquet('{g}')
    """).fetchone()
    assert int(row[0]) > 0
    assert int(row[1]) > 0
