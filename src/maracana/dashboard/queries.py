"""Consultas do dashboard (DuckDB sobre os Parquet da Gold).

Separadas da camada de UI (`app.py`) para serem testáveis sem subir o Streamlit.
A Gold é a fonte servida: já é a verdade consolidada e idempotente. Em produção,
o painel near-real-time consumiria a Silver; aqui ambas convergem (ver DESIGN.md).
"""
from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd

from maracana.common.config import Config


def _con() -> duckdb.DuckDBPyConnection:
    return duckdb.connect()


def _glob(base: Path, table: str) -> str:
    return str(base / table / "**" / "*.parquet")


def kpis(cfg: Config) -> dict:
    """Cartões-resumo do topo do dashboard."""
    g = cfg.paths.gold
    sess = _glob(g, "qoe_sessions")
    ccv = _glob(g, "ccv_minute")
    ad = _glob(g, "ad_impact")
    row = _con().execute(f"""
        SELECT
          (SELECT count(*) FROM read_parquet('{sess}'))                          AS sessions,
          (SELECT round(100.0 * avg(completed::INT), 1) FROM read_parquet('{sess}')) AS completion_pct,
          (SELECT round(avg(rebuffering_ratio), 4) FROM read_parquet('{sess}'))   AS avg_rebuf_ratio,
          (SELECT max(ccv_total) FROM (
              SELECT window_start, sum(ccv) AS ccv_total
              FROM read_parquet('{ccv}') GROUP BY window_start))                  AS peak_ccv,
          (SELECT round(sum(revenue_brl), 2) FROM read_parquet('{ad}'))           AS revenue_brl,
          (SELECT sum(impressions) FROM read_parquet('{ad}'))                     AS impressions
    """).df()
    return row.iloc[0].to_dict()


def ccv_by_region(cfg: Config) -> pd.DataFrame:
    """CCV por região ao longo do tempo (formato long p/ Altair)."""
    return _con().execute(f"""
        SELECT window_start, region, sum(ccv) AS ccv
        FROM read_parquet('{_glob(cfg.paths.gold, "ccv_minute")}')
        GROUP BY 1, 2 ORDER BY 1, 2
    """).df()


def cdn_health(cfg: Config) -> pd.DataFrame:
    """Snapshot de saúde por CDN: pico do rebuffer rolling vs limiar."""
    reb = rebuffer_rolling(cfg)
    agg = (
        reb.groupby("cdn", as_index=False)
        .agg(
            pico=("rebuffer_rolling", "max"),
            media=("rebuffer_rolling", "mean"),
            acima_slo=("rebuffer_rolling", lambda s: int((s > cfg.alert_rebuffer_threshold).sum())),
        )
    )
    agg["status"] = agg["pico"].apply(
        lambda v: "degradada" if v > cfg.alert_rebuffer_threshold else "saudável"
    )
    return agg.sort_values("pico", ascending=False)


def alert_ad_overlap(cfg: Config) -> pd.DataFrame:
    """Quebras comerciais que se sobrepõem à janela de degradação de CDN."""
    alerts = degradation_alerts(cfg)
    if alerts.empty:
        return pd.DataFrame()
    ad = _con().execute(f"""
        SELECT marker_id, event_id_scte, wallclock_ts,
               coalesce(duration_s, 0) AS duration_s,
               revenue_brl, concurrent_sessions
        FROM read_parquet('{_glob(cfg.paths.gold, "ad_impact")}')
    """).df()
    rows = []
    for _, a in alerts.iterrows():
        mstart, mend = a["inicio"], a["fim"]
        for _, brk in ad.iterrows():
            bstart = brk["wallclock_ts"]
            bend = bstart + pd.Timedelta(seconds=int(brk["duration_s"]))
            if mstart <= bend and bstart <= mend:
                rows.append({
                    "cdn": a["cdn"],
                    "scte_id": int(brk["event_id_scte"]),
                    "receita_brl": float(brk["revenue_brl"]),
                    "sessoes": int(brk["concurrent_sessions"]),
                    "dur_s": int(brk["duration_s"]),
                })
    return pd.DataFrame(rows)


def ccv_by_region_wide(cfg: Config) -> pd.DataFrame:
    """CCV wide (legado / testes)."""
    long = ccv_by_region(cfg)
    return long.pivot(index="window_start", columns="region", values="ccv").fillna(0)


def rebuffer_rolling(cfg: Config) -> pd.DataFrame:
    """Rebuffer rolling (janela de N min) por CDN — formato long p/ Altair."""
    win = cfg.rolling_window_minutes
    return _con().execute(f"""
        SELECT window_start, cdn,
          round(sum(buffer_starts) OVER w * 1.0
                / nullif(sum(heartbeats) OVER w, 0), 6) AS rebuffer_rolling
        FROM read_parquet('{_glob(cfg.paths.gold, "qoe_cdn_minute")}')
        WINDOW w AS (PARTITION BY cdn ORDER BY window_start
                     ROWS BETWEEN {win - 1} PRECEDING AND CURRENT ROW)
        ORDER BY window_start, cdn
    """).df()


def degradation_alerts(cfg: Config) -> pd.DataFrame:
    """Janelas onde o rebuffer rolling de uma CDN cruzou o limiar de alerta."""
    df = rebuffer_rolling(cfg)
    bad = df[df["rebuffer_rolling"] > cfg.alert_rebuffer_threshold]
    if bad.empty:
        return bad
    return (
        bad.groupby("cdn")
        .agg(
            inicio=("window_start", "min"),
            fim=("window_start", "max"),
            pico=("rebuffer_rolling", "max"),
            janelas=("window_start", "count"),
        )
        .reset_index()
        .sort_values("pico", ascending=False)
    )


def ad_impact(cfg: Config) -> pd.DataFrame:
    """Tabela de impacto comercial por marker SCTE-35."""
    return _con().execute(f"""
        SELECT
          event_id_scte                       AS scte_id,
          marker_id,
          strftime(wallclock_ts, '%H:%M:%S')   AS inicio,
          duration_s                           AS dur_s,
          impressions                          AS impressoes,
          advertisers                          AS anunciantes,
          revenue_brl                          AS receita_brl,
          concurrent_sessions                  AS sessoes_simultaneas
        FROM read_parquet('{_glob(cfg.paths.gold, "ad_impact")}')
        ORDER BY wallclock_ts
    """).df()


def load_dashboard_data(cfg: Config) -> dict:
    """Carrega todos os datasets do dashboard de uma vez."""
    return {
        "kpis": kpis(cfg),
        "ccv": ccv_by_region(cfg),
        "rebuffer": rebuffer_rolling(cfg),
        "alerts": degradation_alerts(cfg),
        "health": cdn_health(cfg),
        "overlap": alert_ad_overlap(cfg),
        "ad": ad_impact(cfg),
        "network": network_type_stats(cfg),
    }


def network_type_stats(cfg: Config) -> dict:
    """Estatísticas de schema v2 / network_type (F6) a partir da Gold."""
    g = _glob(cfg.paths.gold, "qoe_sessions")
    if not list(cfg.paths.gold.glob("qoe_sessions/**/*.parquet")):
        return {"v2_sessions": 0, "total": 0, "by_network": {}}
    con = _con()
    row = con.execute(f"""
        SELECT
          count(*) AS total,
          count(*) FILTER (WHERE schema_version='v2') AS v2_sessions
        FROM read_parquet('{g}')
    """).fetchone()
    by_net = con.execute(f"""
        SELECT network_type, count(*) AS n
        FROM read_parquet('{g}')
        GROUP BY 1 ORDER BY n DESC
    """).df()
    return {
        "v2_sessions": int(row[1]),
        "total": int(row[0]),
        "by_network": dict(zip(by_net["network_type"], by_net["n"].astype(int))),
    }
