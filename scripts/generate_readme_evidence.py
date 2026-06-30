"""Gera gráficos estáticos para o README a partir do data lake local (Gold/Silver).

Uso (após `make demo` ou `make pipeline`):
    uv run python scripts/generate_readme_evidence.py
"""
from __future__ import annotations

from pathlib import Path

import duckdb
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker

from maracana.common.config import load_config

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "evidence"


def _glob(base: Path, table: str) -> str:
    return str(base / table / "**" / "*.parquet")


def _style() -> None:
    plt.style.use("dark_background")
    plt.rcParams.update(
        {
            "figure.facecolor": "#0e1117",
            "axes.facecolor": "#1a1f2e",
            "axes.edgecolor": "#3a4556",
            "axes.labelcolor": "#c9d1d9",
            "xtick.color": "#8b949e",
            "ytick.color": "#8b949e",
            "text.color": "#c9d1d9",
            "grid.color": "#2d333b",
            "font.size": 10,
        }
    )


def chart_ccv_by_region(con: duckdb.DuckDBPyConnection, gold: Path) -> None:
    df = con.execute(f"""
        SELECT window_start, region, sum(ccv) AS ccv
        FROM read_parquet('{_glob(gold, "ccv_minute")}')
        GROUP BY 1, 2 ORDER BY 1, 2
    """).df()
    df["window_start"] = df["window_start"].astype("datetime64[ns]")

    fig, ax = plt.subplots(figsize=(10, 4))
    for region, grp in df.groupby("region"):
        ax.plot(grp["window_start"], grp["ccv"], label=region, linewidth=1.8)
    ax.set_title("F2/F4 · CCV por região (Gold)")
    ax.set_xlabel("Janela (event-time)")
    ax.set_ylabel("CCV")
    ax.legend(loc="upper left", fontsize=8)
    ax.grid(True, alpha=0.3)
    fig.tight_layout()
    fig.savefig(OUT / "f4-ccv-por-regiao.png", dpi=144, bbox_inches="tight")
    plt.close(fig)


def chart_cdn_rebuffer(con: duckdb.DuckDBPyConnection, gold: Path) -> None:
    df = con.execute(f"""
        SELECT cdn,
               round(avg(rebuffer_event_rate), 4) AS media,
               round(max(rebuffer_event_rate), 4) AS pico
        FROM read_parquet('{_glob(gold, "qoe_cdn_minute")}')
        GROUP BY 1 ORDER BY media DESC
    """).df()

    fig, ax = plt.subplots(figsize=(7, 4))
    x = range(len(df))
    ax.bar(x, df["media"], color=["#3fb950", "#f85149", "#58a6ff"], alpha=0.85, label="média/min")
    ax.bar(
        [i + 0.35 for i in x],
        df["pico"],
        width=0.35,
        color=["#238636", "#da3633", "#1f6feb"],
        alpha=0.55,
        label="pico/min",
    )
    ax.set_xticks([i + 0.17 for i in x])
    ax.set_xticklabels(df["cdn"])
    ax.set_title("F2/F4 · Rebuffer por CDN (Gold · anomalia cdn-b)")
    ax.set_ylabel("rebuffer_event_rate")
    ax.legend(fontsize=8)
    ax.grid(True, axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(OUT / "f4-rebuffer-por-cdn.png", dpi=144, bbox_inches="tight")
    plt.close(fig)


def chart_network_type(con: duckdb.DuckDBPyConnection, gold: Path) -> None:
    df = con.execute(f"""
        SELECT coalesce(network_type, 'unknown') AS network_type, count(*) AS sessions
        FROM read_parquet('{_glob(gold, "qoe_sessions")}')
        GROUP BY 1 ORDER BY sessions DESC
    """).df()

    fig, ax = plt.subplots(figsize=(6, 4))
    colors = ["#58a6ff", "#8b949e", "#d2a8ff", "#ffa657"][: len(df)]
    ax.barh(df["network_type"], df["sessions"], color=colors, alpha=0.9)
    ax.set_title("F6 · network_type nas sessões Gold (schema v2)")
    ax.set_xlabel("sessões")
    ax.invert_yaxis()
    ax.grid(True, axis="x", alpha=0.3)
    fig.tight_layout()
    fig.savefig(OUT / "f6-network-type.png", dpi=144, bbox_inches="tight")
    plt.close(fig)


def chart_pipeline_volumes(con: duckdb.DuckDBPyConnection, cfg) -> None:
    bronze_pe = _glob(cfg.paths.bronze, "player_events")
    silver_sess = _glob(cfg.paths.silver, "qoe_sessions")
    gold_sess = _glob(cfg.paths.gold, "qoe_sessions")
    rows = con.execute(f"""
        SELECT 'Bronze (eventos)' AS camada, count(*) AS linhas
          FROM read_parquet('{bronze_pe}')
        UNION ALL
        SELECT 'Silver (sessões)', count(*) FROM read_parquet('{silver_sess}')
        UNION ALL
        SELECT 'Gold (sessões)', count(*) FROM read_parquet('{gold_sess}')
    """).df()

    fig, ax = plt.subplots(figsize=(7, 4))
    bars = ax.bar(rows["camada"], rows["linhas"], color=["#ffa657", "#58a6ff", "#3fb950"], alpha=0.9)
    ax.set_title("F1–F3 · Volume por camada (500 sessões sintéticas)")
    ax.set_ylabel("linhas")
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))
    for bar, val in zip(bars, rows["linhas"]):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height(), f"{int(val):,}", ha="center", va="bottom", fontsize=9)
    ax.grid(True, axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(OUT / "f1-f3-volumes.png", dpi=144, bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    cfg = load_config()
    OUT.mkdir(parents=True, exist_ok=True)
    _style()
    con = duckdb.connect()
    chart_pipeline_volumes(con, cfg)
    chart_ccv_by_region(con, cfg.paths.gold)
    chart_cdn_rebuffer(con, cfg.paths.gold)
    chart_network_type(con, cfg.paths.gold)
    print(f"[evidence] gráficos salvos em {OUT}/")


if __name__ == "__main__":
    main()
