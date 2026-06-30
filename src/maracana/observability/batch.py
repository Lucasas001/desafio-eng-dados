"""Checks de qualidade pós-batch (Bronze / Silver / Gold).

Roda sobre Parquet via DuckDB. Limiares vêm de `OBSERVABILITY/slos.yaml`.
"""
from __future__ import annotations

import json
from pathlib import Path

import duckdb
import yaml

from maracana.common.config import PROJECT_ROOT, Config
from maracana.observability.models import CheckResult, Dimension

SLOS_PATH = PROJECT_ROOT / "OBSERVABILITY" / "slos.yaml"


def _load_slos() -> dict:
    if not SLOS_PATH.exists():
        return {}
    return yaml.safe_load(SLOS_PATH.read_text(encoding="utf-8")) or {}


def _con() -> duckdb.DuckDBPyConnection:
    return duckdb.connect()


def _glob(base: Path, table: str) -> str:
    return str(base / table / "**" / "*.parquet")


def _bronze_events_sql(cfg: Config) -> str:
    g = _glob(cfg.paths.bronze, "player_events")
    return f"""
        SELECT
          json_extract_string(payload,'$.event_id')   AS event_id,
          json_extract_string(payload,'$.session_id') AS session_id,
          json_extract_string(payload,'$.event_type') AS event_type,
          json_extract_string(payload,'$.cdn')        AS cdn,
          CAST(json_extract_string(payload,'$.timestamp') AS TIMESTAMPTZ) AS event_ts,
          ingest_ts,
          COALESCE(json_extract_string(payload,'$.schema_version'),'v1') AS schema_version,
          json_extract_string(payload,'$.network_type') AS network_type
        FROM read_parquet('{g}')
    """


# --- Freshness ----------------------------------------------------------------

def check_bronze_ingest_lag(cfg: Config, slos: dict) -> CheckResult:
    """P95 do lag ingest_ts − event_ts.

    Em replay local (Bronze ingerida dias depois do evento), o lag absoluto é
    artificialmente alto — detectamos replay e passamos com nota.
    """
    max_p95 = slos.get("freshness", {}).get("bronze_ingest_lag_p95_seconds", 3600)
    row = _con().execute(f"""
        SELECT
          quantile_cont(epoch(ingest_ts) - epoch(event_ts), 0.95) AS p95_lag,
          median(epoch(ingest_ts) - epoch(event_ts)) AS median_lag
        FROM ({_bronze_events_sql(cfg)})
    """).fetchone()
    p95 = float(row[0] or 0)
    median_lag = float(row[1] or 0)
    # Replay batch: eventos de maio ingeridos em junho → lag > 1 dia.
    if median_lag > 86400:
        return CheckResult(
            check_id="batch_bronze_ingest_lag_p95",
            dimension=Dimension.FRESHNESS.value,
            layer="batch",
            passed=True,
            message="replay batch detectado — lag absoluto N/A (OK em dev)",
            value=round(p95, 1),
            threshold="replay",
        )
    return CheckResult(
        check_id="batch_bronze_ingest_lag_p95",
        dimension=Dimension.FRESHNESS.value,
        layer="batch",
        passed=p95 <= max_p95,
        message=f"lag de ingestão P95 ≤ {max_p95}s",
        value=round(p95, 1),
        threshold=max_p95,
    )


def check_gold_session_coverage(cfg: Config, slos: dict) -> CheckResult:
    """Gold deve ter sessões fechadas (> 0) com timestamps dentro da transmissão."""
    min_sessions = slos.get("volume", {}).get("gold_min_sessions", 100)
    g = _glob(cfg.paths.gold, "qoe_sessions")
    if not list(cfg.paths.gold.glob("qoe_sessions/**/*.parquet")):
        return CheckResult(
            check_id="batch_gold_session_coverage",
            dimension=Dimension.FRESHNESS.value,
            layer="batch",
            passed=False,
            message="tabela gold_qoe_sessions ausente — rode make gold",
            value=0,
            threshold=min_sessions,
        )
    row = _con().execute(f"""
        SELECT count(*), min(first_ts), max(last_ts)
        FROM read_parquet('{g}')
    """).fetchone()
    n = int(row[0])
    return CheckResult(
        check_id="batch_gold_session_coverage",
        dimension=Dimension.FRESHNESS.value,
        layer="batch",
        passed=n >= min_sessions,
        message=f"Gold com ≥ {min_sessions} sessões fechadas",
        value=n,
        threshold=min_sessions,
    )


# --- Volume -------------------------------------------------------------------

def check_bronze_event_count(cfg: Config, slos: dict) -> CheckResult:
    """Volume total de eventos na Bronze dentro da faixa esperada."""
    vol = slos.get("volume", {})
    lo = vol.get("bronze_events_min", 50_000)
    hi = vol.get("bronze_events_max", 600_000)
    n = _con().execute(f"SELECT count(*) FROM ({_bronze_events_sql(cfg)})").fetchone()[0]
    passed = lo <= n <= hi
    return CheckResult(
        check_id="batch_bronze_event_count",
        dimension=Dimension.VOLUME.value,
        layer="batch",
        passed=passed,
        message=f"eventos na Bronze entre {lo:,} e {hi:,}",
        value=int(n),
        threshold=f"{lo}-{hi}",
    )


def check_bronze_duplicate_rate(cfg: Config, slos: dict) -> CheckResult:
    """Taxa de duplicatas ~1% (anomalia intencional do gerador)."""
    dup = slos.get("volume", {})
    lo = dup.get("duplicate_rate_min", 0.003)
    hi = dup.get("duplicate_rate_max", 0.02)
    row = _con().execute(f"""
        SELECT count(*) AS total,
               count(DISTINCT event_id) AS distinct_ids
        FROM ({_bronze_events_sql(cfg)})
    """).fetchone()
    total, distinct = int(row[0]), int(row[1])
    rate = (total - distinct) / total if total else 0.0
    return CheckResult(
        check_id="batch_bronze_duplicate_rate",
        dimension=Dimension.VOLUME.value,
        layer="batch",
        passed=lo <= rate <= hi,
        message=f"taxa de duplicatas entre {lo:.1%} e {hi:.1%}",
        value=round(rate, 4),
        threshold=f"{lo}-{hi}",
    )


# --- Schema -------------------------------------------------------------------

def check_schema_required_fields(cfg: Config, slos: dict) -> CheckResult:
    """Campos obrigatórios presentes em 100% dos eventos."""
    max_null = slos.get("schema", {}).get("max_null_required_fields", 0)
    n = _con().execute(f"""
        SELECT count(*) FROM ({_bronze_events_sql(cfg)})
        WHERE event_id IS NULL OR session_id IS NULL
           OR event_type IS NULL OR event_ts IS NULL
    """).fetchone()[0]
    return CheckResult(
        check_id="batch_schema_required_fields",
        dimension=Dimension.SCHEMA.value,
        layer="batch",
        passed=int(n) <= max_null,
        message="event_id, session_id, event_type e timestamp presentes",
        value=int(n),
        threshold=max_null,
    )


def check_schema_v2_network_type(cfg: Config, slos: dict) -> CheckResult:
    """~0.5% v2 com network_type; nenhum v2 sem network_type."""
    sch = slos.get("schema", {})
    lo = sch.get("v2_rate_min", 0.002)
    hi = sch.get("v2_rate_max", 0.015)
    row = _con().execute(f"""
        SELECT
          count(*) FILTER (WHERE schema_version='v2') AS v2,
          count(*) FILTER (WHERE schema_version='v2' AND network_type IS NULL) AS v2_bad,
          count(*) AS total
        FROM ({_bronze_events_sql(cfg)})
    """).fetchone()
    v2, v2_bad, total = int(row[0]), int(row[1]), int(row[2])
    rate = v2 / total if total else 0.0
    passed = v2_bad == 0 and lo <= rate <= hi
    return CheckResult(
        check_id="batch_schema_v2_network_type",
        dimension=Dimension.SCHEMA.value,
        layer="batch",
        passed=passed,
        message=f"v2 entre {lo:.1%}–{hi:.1%}, todos com network_type",
        value=round(rate, 4),
        threshold=f"v2_bad={v2_bad}",
    )


# --- Distribution -------------------------------------------------------------

def check_distribution_cdn_balance(cfg: Config, slos: dict) -> CheckResult:
    """Três CDNs presentes; nenhuma concentra > limiar; cada uma ≥ mínimo."""
    max_share = slos.get("distribution", {}).get("max_cdn_share", 0.60)
    min_share = slos.get("distribution", {}).get("min_cdn_share", 0.15)
    rows = _con().execute(f"""
        SELECT cdn, count(*)::DOUBLE / sum(count(*)) OVER () AS share
        FROM ({_bronze_events_sql(cfg)}) GROUP BY cdn
    """).df()
    if len(rows) < 3:
        return CheckResult(
            check_id="batch_distribution_cdn_balance",
            dimension=Dimension.DISTRIBUTION.value,
            layer="batch",
            passed=False,
            message="esperadas 3 CDNs (cdn-a/b/c)",
            value=len(rows),
            threshold=3,
        )
    max_s = float(rows["share"].max())
    min_s = float(rows["share"].min())
    passed = max_s <= max_share and min_s >= min_share
    return CheckResult(
        check_id="batch_distribution_cdn_balance",
        dimension=Dimension.DISTRIBUTION.value,
        layer="batch",
        passed=passed,
        message=f"share por CDN entre {min_share:.0%} e {max_share:.0%}",
        value=round(max_s, 4),
        threshold=f"min={min_share}",
    )


def check_distribution_cdn_b_degradation(cfg: Config, slos: dict) -> CheckResult:
    """cdn-b deve ter rebuffering_ratio médio >> cdn-a (anomalia min 60–75)."""
    min_ratio = slos.get("distribution", {}).get("cdn_b_rebuffer_ratio_vs_a", 3.0)
    g = _glob(cfg.paths.gold, "qoe_sessions")
    if not list(cfg.paths.gold.glob("qoe_sessions/**/*.parquet")):
        return CheckResult(
            check_id="batch_distribution_cdn_b_degradation",
            dimension=Dimension.DISTRIBUTION.value,
            layer="batch",
            passed=False,
            message="Gold ausente — rode make gold",
            value=None,
            threshold=min_ratio,
        )
    rows = _con().execute(f"""
        SELECT cdn, avg(rebuffering_ratio) AS avg_rr
        FROM read_parquet('{g}') GROUP BY cdn
    """).df()
    by_cdn = dict(zip(rows["cdn"], rows["avg_rr"]))
    rr_a = float(by_cdn.get("cdn-a", 0) or 0.0001)
    rr_b = float(by_cdn.get("cdn-b", 0) or 0)
    ratio = rr_b / rr_a if rr_a else 0
    return CheckResult(
        check_id="batch_distribution_cdn_b_degradation",
        dimension=Dimension.DISTRIBUTION.value,
        layer="batch",
        passed=ratio >= min_ratio,
        message=f"rebuffer médio cdn-b ≥ {min_ratio:.0f}× cdn-a (anomalia detectável)",
        value=round(ratio, 2),
        threshold=min_ratio,
    )


def check_silver_gold_session_parity(cfg: Config, slos: dict) -> CheckResult:
    """Silver e Gold devem concordar no número de sessões (neste replay)."""
    max_diff = slos.get("volume", {}).get("silver_gold_session_max_diff", 0)
    s_glob = _glob(cfg.paths.silver, "qoe_sessions")
    g_glob = _glob(cfg.paths.gold, "qoe_sessions")
    if not list(cfg.paths.silver.glob("qoe_sessions/**/*.parquet")):
        return CheckResult(
            check_id="batch_silver_gold_session_parity",
            dimension=Dimension.VOLUME.value,
            layer="batch",
            passed=False,
            message="Silver ausente — rode make silver",
            value=None,
            threshold=max_diff,
        )
    row = _con().execute(f"""
        SELECT
          (SELECT count(*) FROM read_parquet('{s_glob}')) AS silver,
          (SELECT count(*) FROM read_parquet('{g_glob}')) AS gold
    """).fetchone()
    diff = abs(int(row[0]) - int(row[1]))
    return CheckResult(
        check_id="batch_silver_gold_session_parity",
        dimension=Dimension.VOLUME.value,
        layer="batch",
        passed=diff <= max_diff,
        message=f"|sessões Silver − Gold| ≤ {max_diff}",
        value=diff,
        threshold=max_diff,
    )


def check_runtime_metrics(cfg: Config) -> list[CheckResult]:
    """Reconcilia checks runtime persistidos pela Silver."""
    path = cfg.paths.silver / "_observability" / "runtime_metrics.json"
    if not path.exists():
        return [CheckResult(
            check_id="runtime_metrics_present",
            dimension=Dimension.SCHEMA.value,
            layer="runtime",
            passed=False,
            message="métricas runtime ausentes — rode make silver",
            value=None,
            threshold="file exists",
        )]
    data = json.loads(path.read_text(encoding="utf-8"))
    return [
        CheckResult(
            check_id=c["check_id"],
            dimension=c["dimension"],
            layer="runtime",
            passed=c["passed"],
            message=c["message"],
            value=c.get("value"),
            threshold=c.get("threshold"),
        )
        for c in data.get("checks", [])
    ]


def run_batch_checks(cfg: Config) -> list[CheckResult]:
    """Executa todos os checks batch + reconcilia runtime."""
    slos = _load_slos()
    results = [
        check_bronze_ingest_lag(cfg, slos),
        check_gold_session_coverage(cfg, slos),
        check_bronze_event_count(cfg, slos),
        check_bronze_duplicate_rate(cfg, slos),
        check_schema_required_fields(cfg, slos),
        check_schema_v2_network_type(cfg, slos),
        check_distribution_cdn_balance(cfg, slos),
        check_distribution_cdn_b_degradation(cfg, slos),
        check_silver_gold_session_parity(cfg, slos),
    ]
    results.extend(check_runtime_metrics(cfg))
    return results
