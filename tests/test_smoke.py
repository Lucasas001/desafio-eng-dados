"""Smoke test end-to-end — valida o data lake após `make demo` / `make pipeline`."""
from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from maracana.common.config import load_config
from maracana.observability.batch import run_batch_checks


def _has_parquet(base: Path, table: str) -> bool:
    return bool(list(base.glob(f"{table}/**/*.parquet")))


@pytest.fixture
def cfg():
    return load_config()


@pytest.mark.skipif(
    not _has_parquet(load_config().paths.gold, "qoe_sessions"),
    reason="Pipeline não rodou — execute make demo ou make pipeline",
)
def test_gold_tables_populated(cfg):
    tables = ["qoe_sessions", "ccv_minute", "qoe_cdn_minute", "ad_impact"]
    for t in tables:
        g = str(cfg.paths.gold / t / "**" / "*.parquet")
        n = duckdb.connect().execute(f"SELECT count(*) FROM read_parquet('{g}')").fetchone()[0]
        assert int(n) > 0, f"gold/{t} vazia"


@pytest.mark.skipif(
    not _has_parquet(load_config().paths.silver, "qoe_sessions"),
    reason="Silver ausente",
)
def test_silver_tables_populated(cfg):
    for t in ["qoe_sessions", "ccv_minute", "qoe_cdn_minute"]:
        g = str(cfg.paths.silver / t / "**" / "*.parquet")
        n = duckdb.connect().execute(f"SELECT count(*) FROM read_parquet('{g}')").fetchone()[0]
        assert int(n) > 0


@pytest.mark.skipif(
    not _has_parquet(load_config().paths.gold, "qoe_sessions"),
    reason="Pipeline não rodou",
)
def test_all_quality_checks_pass(cfg):
    results = run_batch_checks(cfg)
    failed = [r for r in results if not r.passed]
    assert not failed, "\n".join(r.format_line() for r in failed)


@pytest.mark.skipif(
    not _has_parquet(load_config().paths.gold, "qoe_sessions"),
    reason="Pipeline não rodou",
)
def test_cdn_b_anomaly_detectable(cfg):
    """Anomalia intencional: cdn-b deve ter rebuffer médio >> cdn-a."""
    g = str(cfg.paths.gold / "qoe_sessions" / "**" / "*.parquet")
    rows = duckdb.connect().execute(f"""
        SELECT cdn, avg(rebuffering_ratio) rr FROM read_parquet('{g}') GROUP BY 1
    """).df()
    by_cdn = dict(zip(rows["cdn"], rows["rr"]))
    assert by_cdn["cdn-b"] > by_cdn["cdn-a"] * 3
