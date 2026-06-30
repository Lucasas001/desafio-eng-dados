"""Registra os contratos JSON Schema no Schema Registry do Redpanda.

Fluxo (idempotente — pode rodar quantas vezes quiser):
  1. Seta a compatibilidade GLOBAL para BACKWARD.
  2. Registra `scte35_marker.json`           -> subject `scte35_markers-value`.
  3. Registra `player_event.v1.json`          -> subject `player_events-value` (v1).
  4. Registra `player_event.v2.json`          -> subject `player_events-value` (v2).

A ordem v1 -> v2 importa: registrar a baseline antes da evolução é o que permite
ao Registry validar que v2 é BACKWARD-compatível com v1. Se não for, ele rejeita
(HTTP 409) — exatamente o gate de governança que queremos.

Subjects seguem a TopicNameStrategy (`<tópico>-value`), padrão de mercado.
A API REST do Schema Registry é compatível com a do Confluent.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import requests

from maracana.common.config import CONTRACTS_DIR, load_config

# Content-Type oficial da API do Schema Registry (Confluent-compatible).
SR_CONTENT_TYPE = "application/vnd.schemaregistry.v1+json"
GLOBAL_COMPAT = "BACKWARD"


def _read_schema(filename: str) -> str:
    """Lê o arquivo de schema e devolve seu conteúdo como string JSON (minificada)."""
    path = Path(CONTRACTS_DIR) / filename
    schema = json.loads(path.read_text(encoding="utf-8"))
    return json.dumps(schema)


def _set_global_compatibility(base_url: str, level: str) -> None:
    resp = requests.put(
        f"{base_url}/config",
        headers={"Content-Type": SR_CONTENT_TYPE},
        data=json.dumps({"compatibility": level}),
        timeout=10,
    )
    resp.raise_for_status()
    print(f"[registry] compatibilidade global = {level}")


def _register(base_url: str, subject: str, schema_str: str) -> dict:
    """Registra uma versão do schema sob o subject. Retorna o JSON da resposta.

    Levanta erro em incompatibilidade (HTTP 409) ou schema inválido (HTTP 422).
    """
    resp = requests.post(
        f"{base_url}/subjects/{subject}/versions",
        headers={"Content-Type": SR_CONTENT_TYPE},
        data=json.dumps({"schema": schema_str, "schemaType": "JSON"}),
        timeout=10,
    )
    if resp.status_code == 409:
        raise RuntimeError(
            f"[registry] schema INCOMPATÍVEL com '{subject}' sob {GLOBAL_COMPAT}: {resp.text}"
        )
    resp.raise_for_status()
    body = resp.json()
    print(f"[registry] registrado subject={subject} -> schema_id={body.get('id')}")
    return body


def register_all() -> int:
    cfg = load_config()
    base_url = cfg.schema_registry_url.rstrip("/")
    player_subject = f"{cfg.topics.player_events}-value"
    scte_subject = f"{cfg.topics.scte35_markers}-value"

    print(f"[registry] alvo: {base_url}")
    _set_global_compatibility(base_url, GLOBAL_COMPAT)

    # Stream B (SCTE-35) — schema único.
    _register(base_url, scte_subject, _read_schema("scte35_marker.json"))

    # Stream A (player_events) — baseline v1 e depois a evolução v2.
    _register(base_url, player_subject, _read_schema("player_event.v1.json"))
    _register(base_url, player_subject, _read_schema("player_event.v2.json"))

    print("[registry] OK — todos os contratos registrados.")
    return 0


def main() -> int:
    try:
        return register_all()
    except requests.RequestException as exc:
        print(f"[registry] ERRO de conexão com o Schema Registry: {exc}", file=sys.stderr)
        return 1
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
