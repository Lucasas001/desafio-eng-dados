"""Carregamento dos marcadores SCTE-35 como dados de referência.

Os markers são pouquíssimos (~10 por transmissão) e mudam devagar. Em vez de
tratá-los como um segundo stream no dataflow (e arcar com um join de streams),
carregamos um snapshot em memória no startup da Silver e enriquecemos cada sessão
na finalização. É a abordagem pragmática para um stream de baixa cardinalidade.

Lemos da Bronze (fonte fiel já persistida); se ela não existir, caímos no raw.
"""
from __future__ import annotations

import glob
import json

from maracana.common.config import Config


def load_markers(cfg: Config) -> list[dict]:
    # Preferência: Bronze (payload cru já ingerido).
    bronze_glob = str(cfg.paths.bronze / "scte35_markers" / "ingest_date=*" / "*.parquet")
    files = glob.glob(bronze_glob)
    if files:
        import pyarrow.parquet as pq
        markers: list[dict] = []
        for f in files:
            payloads = pq.read_table(f, columns=["payload"]).column("payload").to_pylist()
            markers.extend(json.loads(p) for p in payloads if p)
        return markers

    # Fallback: raw JSONL.
    raw_path = cfg.paths.raw / "scte35_markers.jsonl"
    if raw_path.exists():
        return [json.loads(line) for line in raw_path.read_text(encoding="utf-8").splitlines()
                if line.strip()]
    return []
