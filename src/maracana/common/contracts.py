"""Validação de payloads contra os contratos JSON Schema.

Compila os validadores uma única vez (Draft7) e expõe `validate(stream, record)`.
Validar no producer é o enforcement do contrato na borda de ingestão: o que não
respeita o schema vai para uma dead-letter em vez de poluir a Bronze.

Para `player_events` validamos contra o schema **v2** (o mais recente): como o
modelo é aberto e os campos da v2 são opcionais, ele aceita tanto eventos v1
quanto v2 — coerente com a anomalia de ~0.5% em v2.
"""
from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path

from jsonschema import Draft7Validator

from maracana.common.config import CONTRACTS_DIR

# Mapeia o nome lógico do stream -> arquivo de contrato usado na validação.
SCHEMA_FILE_BY_STREAM = {
    "player_events": "player_event.v2.json",
    "scte35_markers": "scte35_marker.json",
}


@lru_cache(maxsize=None)
def _validator(stream: str) -> Draft7Validator:
    filename = SCHEMA_FILE_BY_STREAM[stream]
    schema = json.loads((Path(CONTRACTS_DIR) / filename).read_text(encoding="utf-8"))
    return Draft7Validator(schema)


def first_error(stream: str, record: dict) -> str | None:
    """Retorna a 1ª mensagem de erro de validação, ou None se o registro é válido."""
    validator = _validator(stream)
    error = next(validator.iter_errors(record), None)
    if error is None:
        return None
    location = "/".join(str(p) for p in error.absolute_path) or "(raiz)"
    return f"{location}: {error.message}"
