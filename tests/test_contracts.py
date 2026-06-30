"""Testes de contrato JSON Schema (v1/v2, BACKWARD)."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from maracana.common.config import CONTRACTS_DIR
from maracana.common.contracts import first_error

V1_EVENT = {
    "event_id": "11111111-1111-4111-8111-111111111111",
    "session_id": "22222222-2222-4222-8222-222222222222",
    "user_id": "user-hash",
    "timestamp": "2026-05-20T21:45:00.000Z",
    "event_type": "heartbeat",
    "content_id": "live-brasileirao-final-2026",
    "cdn": "cdn-a",
    "geo": {"region": "S"},
    "device": {"type": "mobile"},
}

V2_EVENT = {
    **V1_EVENT,
    "event_id": "33333333-3333-4333-8333-333333333333",
    "schema_version": "v2",
    "network_type": "wifi",
}


def test_v1_event_validates_against_producer_schema():
    """Producer usa schema v2; eventos v1 (sem network_type) devem passar."""
    assert first_error("player_events", V1_EVENT) is None


def test_v2_event_validates_against_producer_schema():
    assert first_error("player_events", V2_EVENT) is None


def test_v2_requires_valid_network_type_enum():
    bad = {**V2_EVENT, "network_type": "bluetooth"}
    assert first_error("player_events", bad) is not None


def test_v1_schema_file_has_open_model():
    schema = json.loads((CONTRACTS_DIR / "player_event.v1.json").read_text())
    assert schema.get("additionalProperties") is True


def test_v2_adds_optional_network_type_with_default():
    schema = json.loads((CONTRACTS_DIR / "player_event.v2.json").read_text())
    props = schema["properties"]
    assert "network_type" in props
    assert "network_type" not in schema["required"]
    assert props["network_type"].get("default") == "unknown"
