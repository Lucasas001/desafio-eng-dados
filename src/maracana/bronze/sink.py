"""Sink Bronze: consome dos tópicos e persiste Parquet imutável e particionado.

Layout no lake:
    data/bronze/<source>/ingest_date=YYYY-MM-DD/part-000.parquet

Garantias:
- **Replay determinístico:** cada partição é posicionada no offset 0 (begin) e
  lida até a high-watermark — reprocessar lê exatamente o mesmo conjunto.
- **Idempotência:** o diretório do source é limpo no início do run e reescrito.
  Reprocessar produz Bronze idêntica (a menos do `ingest_ts`, permitido).
- **Imutabilidade conceitual:** não fazemos UPDATE; um novo evento = nova linha.
- **À prova de schema drift:** o payload é guardado cru; v1 e v2 entram igual.

Encerramento: para de consumir após `timeout` segundos sem novas mensagens
(todas as partições drenadas até o fim).
"""
from __future__ import annotations

import shutil
import sys
import time
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import OFFSET_BEGINNING, KafkaError, TopicPartition

from maracana.bronze.schema import BRONZE_SCHEMA
from maracana.common.config import Config, load_config
from maracana.common.kafka import build_consumer

# tópico -> nome lógico do source (diretório na Bronze)
SOURCES = {
    "player_events": "player_events",
    "scte35_markers": "scte35_markers",
}


def _seek_beginning(consumer, partitions):
    """Callback de assignment: força todas as partições ao offset inicial."""
    for tp in partitions:
        tp.offset = OFFSET_BEGINNING
    consumer.assign(partitions)


def _consume_topic(cfg: Config, topic: str, timeout: float) -> list[dict]:
    """Lê todas as mensagens de um tópico desde o offset 0 até drenar."""
    consumer = build_consumer(cfg, group_id=f"maracana-bronze-{topic}")
    consumer.subscribe([topic], on_assign=_seek_beginning)

    rows: list[dict] = []
    last_msg = time.time()
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                if time.time() - last_msg > timeout:
                    break
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"[bronze] erro kafka: {msg.error()}", file=sys.stderr)
                continue
            last_msg = time.time()
            key = msg.key()
            value = msg.value()
            rows.append({
                "source": SOURCES.get(topic, topic),
                "kafka_partition": msg.partition(),
                "kafka_offset": msg.offset(),
                "kafka_key": key.decode("utf-8") if key else None,
                "payload": value.decode("utf-8") if value else None,
                "ingest_ts": datetime.now(timezone.utc),
            })
    finally:
        consumer.close()
    return rows


def _write_parquet(cfg: Config, source: str, rows: list[dict]) -> int:
    """Escreve as linhas de um source como Parquet particionado por ingest_date."""
    source_dir = cfg.paths.bronze / source
    # Idempotência: limpa o diretório do source antes de reescrever.
    if source_dir.exists():
        shutil.rmtree(source_dir)

    if not rows:
        return 0

    # Ordena por (partição, offset) para layout determinístico no arquivo.
    rows.sort(key=lambda r: (r["kafka_partition"], r["kafka_offset"]))
    ingest_date = rows[0]["ingest_ts"].strftime("%Y-%m-%d")
    part_dir = source_dir / f"ingest_date={ingest_date}"
    part_dir.mkdir(parents=True, exist_ok=True)

    table = pa.Table.from_pylist(rows, schema=BRONZE_SCHEMA)
    pq.write_table(table, part_dir / "part-000.parquet", compression="snappy")
    return table.num_rows


def run(timeout: float = 10.0) -> int:
    cfg = load_config()
    cfg.paths.bronze.mkdir(parents=True, exist_ok=True)

    total = 0
    for topic, source in SOURCES.items():
        print(f"[bronze] consumindo '{topic}' (timeout {timeout}s de inatividade)...")
        rows = _consume_topic(cfg, topic, timeout)
        written = _write_parquet(cfg, source, rows)
        total += written
        print(f"[bronze] {source}: {written:,} linhas -> {cfg.paths.bronze / source}")

    print("-" * 60)
    print(f"[bronze] OK — {total:,} linhas persistidas.")
    return 0


def main() -> int:
    import argparse
    p = argparse.ArgumentParser(description="Persiste a Bronze a partir dos tópicos.")
    p.add_argument("--timeout", type=float, default=10.0,
                   help="Segundos sem novas mensagens antes de encerrar")
    args = p.parse_args()
    return run(timeout=args.timeout)


if __name__ == "__main__":
    sys.exit(main())
