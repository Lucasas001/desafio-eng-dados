"""Transformações puras da Silver (sem dependência do Bytewax).

Isolar a lógica de negócio em funções puras torna a Silver testável sem subir
broker/dataflow (ver tests/). O dataflow em `run.py` apenas orquestra: lê do
Kafka, deduplica, janela e chama estas funções.

Definições de QoE (documentadas no DESIGN.md):
  - video_startup_time: 1º heartbeat − video_start (buffering inicial até tocar).
  - exit_before_video_start: começou (video_start) mas nunca chegou a tocar.
  - rebuffering_ratio: tempo em rebuffer / tempo de watch da sessão.
  - average_bitrate: média dos bitrates observados em playback.
  - error_rate: fração de eventos de erro (calculada por janela/CDN).
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from maracana.common.timeutil import parse_iso

# Eventos em que o bitrate reportado reflete playback real.
PLAYBACK_EVENTS = {"video_start", "heartbeat", "bitrate_switch", "buffer_end"}


# --- parsing ---------------------------------------------------------------

def parse_event(value: bytes | str | dict | None) -> dict[str, Any] | None:
    """Desserializa e enriquece um player_event com `event_ts` (datetime tz-aware).

    Robusto: retorna None se o payload for inválido (não derruba o dataflow).
    Aplica o default do contrato: `schema_version` ausente => 'v1'.
    """
    if value is None:
        return None
    try:
        if isinstance(value, (bytes, bytearray)):
            value = value.decode("utf-8")
        rec = value if isinstance(value, dict) else json.loads(value)
        rec["event_ts"] = parse_iso(rec["timestamp"])
        rec.setdefault("schema_version", "v1")
        return rec
    except (ValueError, KeyError, TypeError):
        return None


# --- CCV (audiência concorrente) por região|device|cdn x minuto ------------

def ccv_key(event: dict) -> str:
    geo = event.get("geo") or {}
    dev = event.get("device") or {}
    return f"{geo.get('region')}|{dev.get('type')}|{event.get('cdn')}"


def ccv_fold(acc: set | None, event: dict) -> set:
    """CCV = nº de sessões concorrentes distintas na janela."""
    if acc is None:
        acc = set()
    acc.add(event.get("session_id"))
    return acc


def ccv_merge(a: set, b: set) -> set:
    return a | b


# --- QoE por CDN x minuto (sinal runtime para a degradação da cdn-b) -------

def cdn_minute_key(event: dict) -> str:
    return str(event.get("cdn"))


def cdn_minute_new() -> dict:
    return {"events": 0, "heartbeats": 0, "buffer_starts": 0, "errors": 0,
            "bitrate_sum": 0, "bitrate_n": 0, "sessions": set()}


def cdn_minute_fold(acc: dict | None, event: dict) -> dict:
    if acc is None:
        acc = cdn_minute_new()
    et = event.get("event_type")
    acc["events"] += 1
    acc["sessions"].add(event.get("session_id"))
    if et == "heartbeat":
        acc["heartbeats"] += 1
    elif et == "buffer_start":
        acc["buffer_starts"] += 1
    elif et == "error":
        acc["errors"] += 1
    if et in PLAYBACK_EVENTS and event.get("bitrate_kbps"):
        acc["bitrate_sum"] += event["bitrate_kbps"]
        acc["bitrate_n"] += 1
    return acc


def cdn_minute_merge(a: dict, b: dict) -> dict:
    return {
        "events": a["events"] + b["events"],
        "heartbeats": a["heartbeats"] + b["heartbeats"],
        "buffer_starts": a["buffer_starts"] + b["buffer_starts"],
        "errors": a["errors"] + b["errors"],
        "bitrate_sum": a["bitrate_sum"] + b["bitrate_sum"],
        "bitrate_n": a["bitrate_n"] + b["bitrate_n"],
        "sessions": a["sessions"] | b["sessions"],
    }


def cdn_minute_finalize(cdn: str, window_start: datetime, acc: dict) -> dict:
    hb = acc["heartbeats"]
    events = acc["events"]
    # Proxy runtime de rebuffering: frequência de buffer_start por heartbeat.
    # Barato e sensível (dispara na janela ruim da cdn-b); o ratio temporal
    # "exato" é calculado por sessão em finalize_session.
    rebuffer_event_rate = acc["buffer_starts"] / hb if hb else 0.0
    error_rate = acc["errors"] / events if events else 0.0
    avg_bitrate = acc["bitrate_sum"] / acc["bitrate_n"] if acc["bitrate_n"] else 0.0
    return {
        "window_start": window_start,
        "cdn": cdn,
        "events": events,
        "heartbeats": hb,
        "buffer_starts": acc["buffer_starts"],
        "errors": acc["errors"],
        "sessions": len(acc["sessions"]),
        "rebuffer_event_rate": round(rebuffer_event_rate, 6),
        "error_rate": round(error_rate, 6),
        "avg_bitrate_kbps": round(avg_bitrate, 1),
    }


# --- QoE por sessão (sessionização + join temporal SCTE-35) ----------------

def _overlaps(a_start, a_end, b_start, b_end) -> bool:
    return a_start <= b_end and b_start <= a_end


def find_active_break(markers: list[dict], first_ts: datetime, last_ts: datetime) -> dict:
    """Junção temporal: encontra a quebra comercial corrente para a sessão.

    Markers são um stream de baixíssima velocidade (~10), tratados como referência
    (snapshot). Retorna o marcador 'commercial' cujo intervalo se sobrepõe à
    atividade da sessão (prioriza o que contém o último evento).
    """
    overlapping = []
    for m in markers:
        if m.get("break_type") != "commercial":
            continue
        try:
            mstart = parse_iso(m["wallclock"])
        except (ValueError, KeyError, TypeError):
            continue
        mend = datetime.fromtimestamp(
            mstart.timestamp() + (m.get("duration_s") or 0), tz=timezone.utc)
        if _overlaps(first_ts, last_ts, mstart, mend):
            overlapping.append((mstart, mend, m))

    if not overlapping:
        return {"in_ad_break": False, "ad_break_marker_id": None,
                "ad_break_event_id_scte": None, "ad_breaks_overlapping": 0}

    overlapping.sort(key=lambda t: t[0])
    current = None
    for mstart, mend, m in overlapping:
        if mstart <= last_ts <= mend:
            current = m
    if current is None:
        current = overlapping[-1][2]
    return {
        "in_ad_break": True,
        "ad_break_marker_id": current.get("marker_id"),
        "ad_break_event_id_scte": current.get("event_id_scte"),
        "ad_breaks_overlapping": len(overlapping),
    }


def finalize_session(events: list[dict], markers: list[dict]) -> dict | None:
    """Computa o registro QoE de uma sessão a partir de seus eventos.

    Robusto a out-of-order (ordena por event_ts) e a duplicatas (dedup por
    event_id). Retorna None se a sessão não tiver eventos válidos.
    """
    by_id = {e.get("event_id"): e for e in events if e.get("event_id")}
    ordered = sorted(by_id.values(), key=lambda e: e["event_ts"])
    if not ordered:
        return None

    first = ordered[0]
    geo = first.get("geo") or {}
    dev = first.get("device") or {}
    first_ts = ordered[0]["event_ts"]
    last_ts = ordered[-1]["event_ts"]

    has_video_start = False
    video_start_ts = None
    first_heartbeat_ts = None
    heartbeats = 0
    has_video_end = False
    error_count = 0
    bitrate_vals: list[int] = []
    rebuffer_ms = 0.0
    rebuffer_count = 0
    pending_buffer_start: datetime | None = None
    network_type = None
    schema_version = "v1"

    for e in ordered:
        et = e.get("event_type")
        if e.get("schema_version") == "v2":
            schema_version = "v2"
        if e.get("network_type"):
            network_type = e["network_type"]
        if et == "video_start":
            has_video_start = True
            if video_start_ts is None:
                video_start_ts = e["event_ts"]
        elif et == "heartbeat":
            heartbeats += 1
            if first_heartbeat_ts is None:
                first_heartbeat_ts = e["event_ts"]
        elif et == "video_end":
            has_video_end = True
        elif et == "error":
            error_count += 1
        elif et == "buffer_start":
            pending_buffer_start = e["event_ts"]
        elif et == "buffer_end":
            if pending_buffer_start is not None:
                delta = (e["event_ts"] - pending_buffer_start).total_seconds() * 1000
                if delta >= 0:
                    rebuffer_ms += delta
                    rebuffer_count += 1
                pending_buffer_start = None
        if et in PLAYBACK_EVENTS and e.get("bitrate_kbps"):
            bitrate_vals.append(e["bitrate_kbps"])

    watch_ms = max(0.0, (last_ts - first_ts).total_seconds() * 1000)
    got_playback = heartbeats > 0 or has_video_end
    startup_ms = None
    if video_start_ts is not None and first_heartbeat_ts is not None:
        startup_ms = max(0.0, (first_heartbeat_ts - video_start_ts).total_seconds() * 1000)
    rebuffering_ratio = min(1.0, rebuffer_ms / watch_ms) if watch_ms > 0 else 0.0
    avg_bitrate = sum(bitrate_vals) / len(bitrate_vals) if bitrate_vals else 0.0

    out = {
        "session_id": first.get("session_id"),
        "user_id": first.get("user_id"),
        "content_id": first.get("content_id"),
        "region": geo.get("region"),
        "state": geo.get("state"),
        "device_type": dev.get("type"),
        "cdn": first.get("cdn"),
        "schema_version": schema_version,
        "network_type": network_type or "unknown",
        "first_ts": first_ts.replace(tzinfo=None),
        "last_ts": last_ts.replace(tzinfo=None),
        "watch_ms": round(watch_ms, 1),
        "n_events": len(ordered),
        "heartbeats": heartbeats,
        "started": has_video_start,
        "completed": has_video_end,
        "exit_before_video_start": bool(has_video_start and not got_playback),
        "startup_ms": round(startup_ms, 1) if startup_ms is not None else None,
        "rebuffer_ms": round(rebuffer_ms, 1),
        "rebuffer_count": rebuffer_count,
        "rebuffering_ratio": round(rebuffering_ratio, 6),
        "avg_bitrate_kbps": round(avg_bitrate, 1),
        "error_count": error_count,
        "ended_with_error": error_count > 0 and not has_video_end,
    }
    out.update(find_active_break(markers, first_ts, last_ts))
    return out
