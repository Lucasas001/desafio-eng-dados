"""Fábrica do producer Kafka (confluent-kafka / librdkafka).

Configuração com foco em durabilidade:
- `acks=all` — espera replicação antes de confirmar (não perde mensagem).
- `enable.idempotence=true` — evita duplicatas *introduzidas pelo producer* em
  retries. (As duplicatas ~1% do desafio estão nos DADOS e são preservadas de
  propósito; o dedupe delas é feito downstream por `event_id`.)

Semântica resultante na borda: at-least-once do ponto de vista do pipeline, com o
producer não criando dupes extras. Ver DESIGN.md (garantias).
"""
from __future__ import annotations

from confluent_kafka import Consumer, Producer

from maracana.common.config import Config


def build_producer(cfg: Config) -> Producer:
    return Producer({
        "bootstrap.servers": cfg.bootstrap_servers,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 50,
        "compression.type": "lz4",
        "client.id": "maracana-producer",
    })


def build_consumer(cfg: Config, group_id: str) -> Consumer:
    """Consumer configurado para leitura reprodutível (replay do offset 0).

    `enable.auto.commit=false` + seek explícito ao início (feito no sink) garantem
    que cada run reprocessa todo o tópico de forma determinística — base da
    idempotência da Bronze.
    """
    return Consumer({
        "bootstrap.servers": cfg.bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "client.id": "maracana-consumer",
    })
