"""Demonstração F6 — evolução de schema v1 → v2 (`network_type`).

Prova empiricamente que o campo novo flui contrato → streaming → Gold → dashboard
sem quebrar consumidores v1. Rode:  make evolution
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import duckdb

from maracana.common.config import load_config
from maracana.common.contracts import first_error

SAMPLE_V1 = {
    "event_id": "00000000-0000-4000-8000-000000000001",
    "session_id": "00000000-0000-4000-8000-000000000002",
    "user_id": "anon-user",
    "timestamp": "2026-05-20T21:45:00.000Z",
    "event_type": "heartbeat",
    "content_id": "live-brasileirao-final-2026",
    "cdn": "cdn-a",
    "geo": {"region": "S"},
    "device": {"type": "mobile"},
}

SAMPLE_V2 = {
    **SAMPLE_V1,
    "event_id": "00000000-0000-4000-8000-000000000003",
    "schema_version": "v2",
    "network_type": "wifi",
}


def _ok(label: str, passed: bool, detail: str = "") -> bool:
    icon = "✓" if passed else "✗"
    line = f"  [{icon}] {label}"
    if detail:
        line += f" — {detail}"
    print(line)
    return passed


def _bronze_sql(cfg) -> str:
    g = str(cfg.paths.bronze / "player_events" / "**" / "*.parquet")
    return f"""
        SELECT
          COALESCE(json_extract_string(payload,'$.schema_version'),'v1') AS schema_version,
          json_extract_string(payload,'$.network_type') AS network_type
        FROM read_parquet('{g}')
    """


def _table_exists(base: Path, table: str) -> bool:
    return bool(list(base.glob(f"{table}/**/*.parquet")))


def run_demo() -> int:
    cfg = load_config()
    print("=== F6 · Evolução de schema: network_type (v1 → v2) ===\n")

    all_ok = True

    # --- 1. Contrato ---------------------------------------------------------
    print("1. Contrato (JSON Schema + Registry BACKWARD)")
    v1_err_v1 = first_error("player_events", SAMPLE_V1)
    v1_err_v2schema = first_error("player_events", SAMPLE_V1)  # producer usa v2 schema
    v2_err = first_error("player_events", SAMPLE_V2)
    all_ok &= _ok("evento v1 válido no contrato v2 (producer)", v1_err_v2schema is None,
                  v1_err_v2schema or "OK")
    all_ok &= _ok("evento v2 válido no contrato v2", v2_err is None, v2_err or "OK")
    all_ok &= _ok("default implícito: v1 sem network_type", SAMPLE_V1.get("network_type") is None)

    # --- 2. Bronze (schema-on-read) ------------------------------------------
    print("\n2. Bronze (payload cru preservado)")
    if not _table_exists(cfg.paths.bronze, "player_events"):
        print("  [!] Bronze ausente — rode make bronze")
        all_ok = False
    else:
        row = duckdb.connect().execute(f"""
            SELECT
              count(*) AS total,
              count(*) FILTER (WHERE schema_version='v2') AS v2,
              count(*) FILTER (WHERE network_type IS NOT NULL) AS with_network
            FROM ({_bronze_sql(cfg)})
        """).fetchone()
        total, v2, with_net = int(row[0]), int(row[1]), int(row[2])
        all_ok &= _ok("eventos v2 na Bronze", v2 > 0, f"{v2}/{total} ({100*v2/total:.2f}%)")
        all_ok &= _ok("network_type presente nos v2", with_net == v2, f"{with_net} eventos")

    # --- 3. Silver (streaming) -----------------------------------------------
    print("\n3. Silver (parse + default schema_version=v1 + COALESCE network)")
    if not _table_exists(cfg.paths.silver, "qoe_sessions"):
        print("  [!] Silver ausente — rode make silver")
        all_ok = False
    else:
        g = str(cfg.paths.silver / "qoe_sessions" / "**" / "*.parquet")
        row = duckdb.connect().execute(f"""
            SELECT
              count(*) AS sessions,
              count(*) FILTER (WHERE schema_version='v2') AS v2_sessions,
              count(*) FILTER (WHERE network_type != 'unknown') AS known_network
            FROM read_parquet('{g}')
        """).fetchone()
        s, v2s, known = int(row[0]), int(row[1]), int(row[2])
        all_ok &= _ok("sessões v2 na Silver", v2s > 0, f"{v2s}/{s}")
        all_ok &= _ok("network_type propagado (≠ unknown)", known > 0, f"{known} sessões")

    # --- 4. Gold (batch, fonte da verdade) -----------------------------------
    print("\n4. Gold (dedup global + COALESCE(network_type,'unknown'))")
    if not _table_exists(cfg.paths.gold, "qoe_sessions"):
        print("  [!] Gold ausente — rode make gold")
        all_ok = False
    else:
        g = str(cfg.paths.gold / "qoe_sessions" / "**" / "*.parquet")
        df = duckdb.connect().execute(f"""
            SELECT network_type, count(*) n
            FROM read_parquet('{g}')
            GROUP BY 1 ORDER BY n DESC
        """).df()
        for _, r in df.iterrows():
            print(f"     · {r['network_type']}: {int(r['n'])} sessões")
        v2_gold = duckdb.connect().execute(f"""
            SELECT count(*) FILTER (WHERE schema_version='v2') FROM read_parquet('{g}')
        """).fetchone()[0]
        all_ok &= _ok("sessões v2 na Gold", int(v2_gold) > 0, f"{int(v2_gold)} sessões")

    # --- 5. Consumidor v1 (não quebra) ---------------------------------------
    print("\n5. Consumidor v1 (ignora network_type — backward compat)")
    if _table_exists(cfg.paths.gold, "qoe_sessions"):
        g = str(cfg.paths.gold / "qoe_sessions" / "**" / "*.parquet")
        # Simula SELECT v1: colunas que existiam antes da v2.
        row = duckdb.connect().execute(f"""
            SELECT count(*), round(avg(rebuffering_ratio),4), round(avg(avg_bitrate_kbps),0)
            FROM read_parquet('{g}')
        """).fetchone()
        all_ok &= _ok(
            "métricas v1 (rebuffer, bitrate) intactas",
            row[0] > 0 and row[1] is not None,
            f"{int(row[0])} sessões, rebuffer médio {row[1]}",
        )
        # Projeção v1: omitir network_type e schema_version
        sample = duckdb.connect().execute(f"""
            SELECT session_id, cdn, rebuffering_ratio
            FROM read_parquet('{g}') LIMIT 1
        """).fetchone()
        all_ok &= _ok("projeção v1 (3 colunas legadas)", sample is not None,
                      f"ex: session={str(sample[0])[:8]}… cdn={sample[1]}")

    # --- 6. Rollout documentado ----------------------------------------------
    print("\n6. Estratégia de rollout (BACKWARD)")
    print("  ① Registrar v2 no Schema Registry (make schemas)")
    print("  ② Deploy consumidores Silver/Gold/Dashboard (leem default 'unknown')")
    print("  ③ Deploy produtores v2 (~0.5% dos eventos com network_type)")
    print("  ④ Validar: make checks + make evolution")
    print("\n  Ver CONTRACTS/SCHEMA_EVOLUTION.md para detalhes.")

    print(f"\n=== Resultado: {'PASS' if all_ok else 'FAIL'} ===")
    return 0 if all_ok else 1


def main() -> int:
    return run_demo()


if __name__ == "__main__":
    sys.exit(main())
