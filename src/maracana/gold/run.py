"""Camada Gold (F3) — batch determinístico sobre a Bronze, com DuckDB.

Recomputa CCV/minuto, QoE/CDN/minuto e QoE/sessão a partir da Bronze completa
do dia (dedup global, sessões fechadas) e reconcilia o impacto comercial por
marker SCTE-35 com `ad_decisions`. Escreve tabelas Parquet particionadas por
`event_date`.

Determinístico/idempotente: o diretório de cada tabela é limpo e reescrito; as
queries são set-based e ordenadas, então reprocessar a Bronze gera a mesma Gold
(a menos de timestamps de execução, que não entram nas tabelas). Rode:

    uv run python -m maracana.gold.run
"""
from __future__ import annotations

import shutil

import duckdb

from maracana.common.config import Config, load_config
from maracana.gold import sql as Q

# tabela -> (coluna de tempo p/ derivar event_date, colunas de ordenação estável)
_TABLES = {
    "ccv_minute":      ("window_start", ["window_start", "region", "device_type", "cdn"]),
    "qoe_cdn_minute":  ("window_start", ["window_start", "cdn"]),
    "qoe_sessions":    ("first_ts",     ["session_id"]),
    "ad_impact":       ("wallclock_ts", ["wallclock_ts", "marker_id"]),
}


def _build_sources(con: duckdb.DuckDBPyConnection, cfg: Config) -> None:
    """Materializa as tabelas-fonte (events deduplicada + referências)."""
    player_glob = str(cfg.paths.bronze / "player_events" / "**" / "*.parquet")
    scte_glob = str(cfg.paths.bronze / "scte35_markers" / "**" / "*.parquet")
    content_path = str(cfg.paths.raw / "content_metadata.jsonl")
    ads_path = str(cfg.paths.raw / "ad_decisions.jsonl")

    con.execute(Q.EVENTS, {"bronze_player_glob": player_glob})
    con.execute(Q.MARKERS, {"bronze_scte_glob": scte_glob})
    con.execute(Q.CONTENT, {"content_path": content_path})
    con.execute(Q.ADS, {"ads_path": ads_path})


def _build_gold(con: duckdb.DuckDBPyConnection, cfg: Config) -> None:
    """Cria as tabelas Gold. Ordem importa: ad_impact consulta gold_qoe_sessions."""
    con.execute(Q.GOLD_CCV_MINUTE)
    con.execute(Q.GOLD_QOE_CDN_MINUTE)
    con.execute(Q.GOLD_QOE_SESSIONS, {"session_gap": cfg.session_gap_seconds})
    con.execute(Q.GOLD_AD_IMPACT)


def _write_partitioned(con: duckdb.DuckDBPyConnection, table: str, out_dir) -> int:
    """Escreve uma tabela Gold em Parquet particionado por event_date (idempotente)."""
    time_col, order_cols = _TABLES[table]
    dest = out_dir / table
    if dest.exists():
        shutil.rmtree(dest)  # idempotência: começa do zero
    order_by = ", ".join(order_cols)
    con.execute(
        f"""
        COPY (
          SELECT *, CAST({time_col} AS DATE) AS event_date
          FROM gold_{table}
          ORDER BY {order_by}
        ) TO '{dest}'
        (FORMAT PARQUET, PARTITION_BY (event_date), OVERWRITE_OR_IGNORE 1);
        """
    )
    return con.execute(f"SELECT count(*) FROM gold_{table}").fetchone()[0]


def run(cfg: Config | None = None) -> dict[str, int]:
    cfg = cfg or load_config()
    # threads=1 mantém a escrita determinística (um arquivo por partição, em ordem).
    con = duckdb.connect(config={"threads": 1})
    try:
        _build_sources(con, cfg)
        _build_gold(con, cfg)
        cfg.paths.gold.mkdir(parents=True, exist_ok=True)
        counts = {t: _write_partitioned(con, t, cfg.paths.gold) for t in _TABLES}
    finally:
        con.close()
    return counts


def main() -> None:
    cfg = load_config()
    print("[gold] recomputando a partir da Bronze:", cfg.paths.bronze)
    counts = run(cfg)
    print("[gold] tabelas escritas em", cfg.paths.gold)
    for table, n in counts.items():
        print(f"  - gold_{table}: {n} linhas")


if __name__ == "__main__":
    main()
