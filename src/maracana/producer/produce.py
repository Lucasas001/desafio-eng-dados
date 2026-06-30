"""Producer: lê os JSONL da camada raw e publica nos tópicos do Redpanda.

Decisões (ver DESIGN.md):
- Chave da mensagem: `session_id` em player_events (ordena por sessão dentro da
  partição → bom para a sessionização) e `channel` em scte35_markers.
- Validação de contrato na borda: cada registro é validado contra o JSON Schema;
  inválidos vão para uma dead-letter (não derrubam o pipeline). `--no-validate`
  desliga para medir throughput puro.
- Entrega: at-least-once com producer idempotente (ver common/kafka.py).
- Ritmo: `--rate 0` publica o mais rápido possível; `--rate N` simula N msg/s.

Uso:
    python -m maracana.producer.produce [--rate 0] [--max-events N] [--no-validate]
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from maracana.common.config import Config, load_config
from maracana.common.contracts import first_error
from maracana.common.kafka import build_producer


@dataclass
class StreamSpec:
    name: str                       # nome lógico (= chave de contrato)
    filename: str                   # arquivo em data/raw
    topic: str                      # tópico de destino
    key_fn: Callable[[dict], str]   # extrai a chave da mensagem


@dataclass
class Counters:
    produced: int = 0
    invalid: int = 0
    delivery_errors: int = 0


def _stream_specs(cfg: Config) -> list[StreamSpec]:
    return [
        StreamSpec("player_events", "player_events.jsonl", cfg.topics.player_events,
                   lambda r: str(r.get("session_id", ""))),
        StreamSpec("scte35_markers", "scte35_markers.jsonl", cfg.topics.scte35_markers,
                   lambda r: str(r.get("channel", ""))),
    ]


def _produce_stream(producer, spec: StreamSpec, cfg: Config, counters: Counters,
                    *, validate: bool, rate: float, max_events: int | None) -> None:
    raw_path = cfg.paths.raw / spec.filename
    if not raw_path.exists():
        print(f"[produce] AVISO: {raw_path} não existe — pulando '{spec.name}'.",
              file=sys.stderr)
        return

    deadletter_dir = cfg.paths.bronze / "_deadletter"
    deadletter_dir.mkdir(parents=True, exist_ok=True)
    deadletter_path = deadletter_dir / f"{spec.name}.invalid.jsonl"

    def on_delivery(err, _msg):
        if err is not None:
            counters.delivery_errors += 1

    interval = 1.0 / rate if rate and rate > 0 else 0.0
    n_local = 0
    print(f"[produce] {spec.name}: lendo {raw_path}")

    with raw_path.open("r", encoding="utf-8") as fin, \
            deadletter_path.open("w", encoding="utf-8") as fdl:
        for line in fin:
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as exc:
                counters.invalid += 1
                fdl.write(json.dumps({"error": f"json: {exc}", "raw": line}) + "\n")
                continue

            if validate:
                err = first_error(spec.name, record)
                if err is not None:
                    counters.invalid += 1
                    fdl.write(json.dumps({"error": err, "record": record}) + "\n")
                    continue

            # `poll(0)` serve os callbacks de entrega sem bloquear.
            producer.poll(0)
            try:
                producer.produce(spec.topic, key=spec.key_fn(record),
                                 value=line.encode("utf-8"), on_delivery=on_delivery)
            except BufferError:
                # Fila local cheia: drena e tenta de novo.
                producer.flush()
                producer.produce(spec.topic, key=spec.key_fn(record),
                                 value=line.encode("utf-8"), on_delivery=on_delivery)

            counters.produced += 1
            n_local += 1
            if interval:
                time.sleep(interval)
            if max_events is not None and spec.name == "player_events" and n_local >= max_events:
                print(f"[produce] {spec.name}: atingiu --max-events={max_events}")
                break

    print(f"[produce] {spec.name}: {n_local} publicados")


def run(*, rate: float = 0.0, max_events: int | None = None, validate: bool = True) -> int:
    cfg = load_config()
    producer = build_producer(cfg)
    counters = Counters()

    t0 = time.time()
    for spec in _stream_specs(cfg):
        _produce_stream(producer, spec, cfg, counters,
                        validate=validate, rate=rate, max_events=max_events)

    print("[produce] drenando buffer (flush)...")
    producer.flush()
    elapsed = time.time() - t0

    print("-" * 60)
    print(f"[produce] concluído em {elapsed:.1f}s")
    print(f"  publicados:       {counters.produced:,}")
    print(f"  inválidos (DLQ):  {counters.invalid:,}")
    print(f"  erros de entrega: {counters.delivery_errors:,}")
    if counters.produced:
        print(f"  throughput:       {counters.produced / elapsed:,.0f} msg/s")
    return 1 if counters.delivery_errors else 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Publica os JSONL nos tópicos Redpanda.")
    p.add_argument("--rate", type=float, default=0.0,
                   help="Mensagens/seg (0 = o mais rápido possível)")
    p.add_argument("--max-events", type=int, default=None,
                   help="Limita o nº de player_events publicados")
    p.add_argument("--no-validate", action="store_true",
                   help="Desliga a validação de contrato (mede throughput puro)")
    args = p.parse_args(argv)
    return run(rate=args.rate, max_events=args.max_events, validate=not args.no_validate)


if __name__ == "__main__":
    sys.exit(main())
