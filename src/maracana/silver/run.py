"""Dataflow Bytewax da camada Silver (streaming near-real-time).

Pipeline:
  Kafka(player_events) -> parse -> key(session_id) -> dedup(event_id)
    |-> CCV por (região,device,cdn) em janelas de 1 min  -> data/silver/ccv_minute
    |-> QoE por CDN em janelas de 1 min (sinal runtime)   -> data/silver/qoe_cdn_minute
    |-> sessionização (SessionWindow) + join SCTE-35       -> data/silver/qoe_sessions
  Eventos atrasados (> allowed lateness) -> side output    -> data/silver/late_events

Event-time + watermark: `EventClock` usa o `timestamp` do evento (event-time) e
espera `allowed_lateness` antes de fechar a janela, absorvendo o out-of-order
(≤15s) e o clock skew (±5s) injetados. Idempotência: lê do offset 0 e o diretório
Silver é limpo no início do run (overwrite determinístico).
"""
from __future__ import annotations

import os
import shutil
from datetime import timedelta

import bytewax.operators as op
import pyarrow as pa
from bytewax.connectors.kafka import operators as kop
from bytewax.dataflow import Dataflow
from bytewax.operators.windowing import (
    EventClock,
    SessionWindower,
    TumblingWindower,
    collect_window,
    fold_window,
)

from maracana.common.config import Config, load_config
from maracana.common.timeutil import parse_iso
from maracana.observability.runtime import get_observer, reset_observer
from maracana.silver import transforms as T
from maracana.silver.markers import load_markers
from maracana.silver.schema import (
    CCV_MINUTE_SCHEMA,
    LATE_SCHEMA,
    QOE_CDN_MINUTE_SCHEMA,
    QOE_SESSION_SCHEMA,
)
from maracana.silver.sink import ParquetDynamicSink


def _window_start(align_to, window_id: int, length_s: int):
    """Início (naive UTC) de uma janela tumbling, a partir do window_id."""
    return (align_to + timedelta(seconds=length_s * window_id)).replace(tzinfo=None)


def _dedup_mapper(seen: set | None, event: dict):
    """Dedup stateful por event_id (dentro da chave de sessão). Dup -> None."""
    if seen is None:
        seen = set()
    eid = event.get("event_id")
    if eid in seen:
        return seen, None
    seen.add(eid)
    return seen, event


def build_flow(cfg: Config | None = None, *, tail: bool = True) -> Dataflow:
    cfg = cfg or load_config()
    silver_dir = cfg.paths.silver
    # Overwrite idempotente: cada run reconstrói a Silver do zero.
    if silver_dir.exists():
        shutil.rmtree(silver_dir)
    silver_dir.mkdir(parents=True, exist_ok=True)

    markers = load_markers(cfg)
    align_to = parse_iso(cfg.event_start_utc)
    length_s = cfg.window_seconds

    # Replay bounded: watermark grande => janelas fecham no EOF (agregados exatos).
    # Em live, usar ALLOWED_LATENESS_SECONDS (~20s) para near-RT + side output de late.
    clock = EventClock(
        ts_getter=lambda e: e["event_ts"],
        wait_for_system_duration=timedelta(seconds=cfg.watermark_wait_seconds),
    )
    minute_windower = TumblingWindower(length=timedelta(seconds=length_s), align_to=align_to)
    session_windower = SessionWindower(gap=timedelta(seconds=cfg.session_gap_seconds))

    flow = Dataflow("maracana-silver")
    src = kop.input("kafka_in", flow,
                    brokers=[cfg.bootstrap_servers],
                    topics=[cfg.topics.player_events],
                    tail=tail, starting_offset=-2, batch_size=5000)

    parsed = op.filter_map("parse", src.oks, lambda msg: T.parse_event(msg.value))
    # QC runtime (F5): inspeciona cada evento sem bloquear o pipeline.
    observed = op.map("runtime_qc", parsed, lambda e: get_observer().observe(e))
    keyed = op.key_on("key_session", observed, lambda e: e["session_id"])
    deduped_kv = op.stateful_map("dedup", keyed, _dedup_mapper)
    deduped = op.filter("drop_dupes", deduped_kv, lambda kv: kv[1] is not None)
    events = op.map("strip_key", deduped, lambda kv: kv[1])

    # --- CCV por (região, device, cdn) x minuto ---------------------------
    ccv_keyed = op.key_on("ccv_key", events, T.ccv_key)
    ccv_win = fold_window("ccv_fold", ccv_keyed, clock, minute_windower,
                          set, T.ccv_fold, T.ccv_merge)

    def _ccv_row(kv):
        key, (wid, sessions) = kv
        region, device, cdn = key.split("|")
        return {"window_start": _window_start(align_to, wid, length_s),
                "region": region, "device_type": device, "cdn": cdn,
                "ccv": len(sessions)}

    op.output("ccv_sink", op.map("ccv_row", ccv_win.down, _ccv_row),
              ParquetDynamicSink(silver_dir / "ccv_minute", CCV_MINUTE_SCHEMA))

    # --- QoE por CDN x minuto (sinal runtime da cdn-b) --------------------
    cdn_keyed = op.key_on("cdn_key", events, T.cdn_minute_key)
    cdn_win = fold_window("cdn_fold", cdn_keyed, clock, minute_windower,
                          T.cdn_minute_new, T.cdn_minute_fold, T.cdn_minute_merge)
    cdn_rows = op.map("cdn_row", cdn_win.down,
                      lambda kv: T.cdn_minute_finalize(
                          kv[0], _window_start(align_to, kv[1][0], length_s), kv[1][1]))
    op.output("cdn_sink", cdn_rows,
              ParquetDynamicSink(silver_dir / "qoe_cdn_minute", QOE_CDN_MINUTE_SCHEMA))

    # --- Sessionização + join temporal SCTE-35 ----------------------------
    sess_keyed = op.key_on("sess_key", events, lambda e: e["session_id"])
    sess_win = collect_window("sess_collect", sess_keyed, clock, session_windower)
    sess_rows = op.filter_map("sess_finalize", sess_win.down,
                              lambda kv: T.finalize_session(kv[1][1], markers))
    op.output("sess_sink", sess_rows,
              ParquetDynamicSink(silver_dir / "qoe_sessions", QOE_SESSION_SCHEMA))

    # --- Side output: eventos atrasados (allowed lateness excedida) -------
    def _late_row(source: str):
        # `.late` emite (key, (window_id, evento)) — mesmo shape de `.down`.
        def _fn(kv):
            e = kv[1][1]
            return {"source": source, "session_id": e.get("session_id"),
                    "event_type": e.get("event_type"),
                    "event_ts": e["event_ts"].replace(tzinfo=None)}
        return _fn

    late_all = op.merge("late_merge",
                        op.map("late_sess", sess_win.late, _late_row("session")),
                        op.map("late_ccv", ccv_win.late, _late_row("ccv")))
    op.output("late_sink", late_all,
              ParquetDynamicSink(silver_dir / "late_events", LATE_SCHEMA))

    return flow


# Entrypoint para `python -m bytewax.run maracana.silver.run:flow`.
_tail = os.environ.get("SILVER_TAIL", "0") not in ("0", "false", "False")
flow = build_flow(tail=_tail)


def run() -> int:
    """Entrypoint da CLI (`maracana silver`): roda single-worker e encerra no fim do tópico."""
    from bytewax.testing import run_main

    cfg = load_config()
    reset_observer()
    run_main(build_flow(tail=False))
    metrics_path = cfg.paths.silver / "_observability" / "runtime_metrics.json"
    results = get_observer().flush(metrics_path)
    failed = [r for r in results if not r.passed]
    print(f"[silver] runtime QC → {metrics_path} ({len(results)} checks, {len(failed)} fail)")
    for r in results:
        print(f"  {r.format_line()}")
    return 0


if __name__ == "__main__":
    import sys
    sys.exit(run())
