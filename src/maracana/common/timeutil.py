"""Utilidades de tempo. Centraliza o parsing de timestamps ISO-8601.

Os eventos chegam com `timestamp` em ISO-8601 com sufixo `Z` e milissegundos
(ex: "2026-05-20T22:14:33.812Z"). Sempre devolvemos datetime **tz-aware em UTC**
— event-time é a base do windowing/watermark da Silver.
"""
from __future__ import annotations

from datetime import datetime, timezone


def parse_iso(value: str) -> datetime:
    """Converte uma string ISO-8601 (com 'Z' ou offset) em datetime tz-aware UTC."""
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)
