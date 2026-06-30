"""Schema PyArrow da camada Bronze.

A Bronze é deliberadamente "crua": guarda o payload original (string JSON, sem
transformar) + metadados de ingestão para lineage e replay. Schema-on-read fica
para Silver/Gold. Nada aqui depende do conteúdo do payload — é à prova de
schema drift (um evento v2 entra igual a um v1).
"""
from __future__ import annotations

import pyarrow as pa

BRONZE_SCHEMA = pa.schema([
    ("source", pa.string()),            # nome lógico do stream (player_events, ...)
    ("kafka_partition", pa.int32()),
    ("kafka_offset", pa.int64()),
    ("kafka_key", pa.string()),
    ("payload", pa.string()),           # linha JSON crua, exatamente como chegou
    ("ingest_ts", pa.timestamp("us", tz="UTC")),
])
