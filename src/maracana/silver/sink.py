"""Sink Parquet dinâmico para a Silver (Bytewax DynamicSink).

Cada worker acumula suas linhas em memória e escreve um arquivo Parquet no
`close()`. Os volumes da Silver são pequenos (agregados por janela / 1 linha por
sessão), então buffer em memória é adequado e mantém a escrita determinística.

O diretório de cada saída é limpo no início do run (em run.py), então a Silver é
idempotente: reprocessar o tópico do offset 0 reconstrói as mesmas tabelas.
"""
from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from bytewax.outputs import DynamicSink, StatelessSinkPartition


class _ParquetPartition(StatelessSinkPartition):
    def __init__(self, out_dir: Path, schema: pa.Schema, worker_index: int):
        self._path = out_dir / f"part-{worker_index:03d}.parquet"
        self._schema = schema
        self._rows: list[dict] = []

    def write_batch(self, items: list[dict]) -> None:
        self._rows.extend(items)

    def close(self) -> None:
        if not self._rows:
            return
        table = pa.Table.from_pylist(self._rows, schema=self._schema)
        pq.write_table(table, self._path, compression="snappy")


class ParquetDynamicSink(DynamicSink):
    """Sink que materializa um stream de dicts em Parquet no diretório dado."""

    def __init__(self, out_dir: Path, schema: pa.Schema):
        self._out_dir = Path(out_dir)
        self._schema = schema
        self._out_dir.mkdir(parents=True, exist_ok=True)

    def build(self, step_id: str, worker_index: int, worker_count: int) -> _ParquetPartition:
        return _ParquetPartition(self._out_dir, self._schema, worker_index)
