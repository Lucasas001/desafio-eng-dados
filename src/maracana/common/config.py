"""Configuração central da plataforma, lida de variáveis de ambiente.

Lê de `os.environ` com defaults sensatos para o setup local. Carrega um arquivo
`.env` (se existir) sem depender de libs externas — um parser simples KEY=VALUE.
Centralizar aqui evita espalhar `os.getenv` pelo código e facilita testar.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

# Raiz do projeto = dois níveis acima deste arquivo (src/maracana/common/).
PROJECT_ROOT = Path(__file__).resolve().parents[3]
CONTRACTS_DIR = PROJECT_ROOT / "CONTRACTS"


def _load_dotenv(path: Path) -> None:
    """Popula os.environ a partir de um .env simples (não sobrescreve o que já existe)."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip())


_load_dotenv(PROJECT_ROOT / ".env")


def _resolve(env_key: str, default: str) -> Path:
    """Resolve um path do .env relativo à raiz do projeto (se não for absoluto)."""
    raw = os.getenv(env_key, default)
    p = Path(raw)
    return p if p.is_absolute() else (PROJECT_ROOT / p)


@dataclass(frozen=True)
class Topics:
    player_events: str = os.getenv("TOPIC_PLAYER_EVENTS", "player_events")
    scte35_markers: str = os.getenv("TOPIC_SCTE35_MARKERS", "scte35_markers")


@dataclass(frozen=True)
class Paths:
    raw: Path = _resolve("RAW_DIR", "data/raw")
    bronze: Path = _resolve("BRONZE_DIR", "data/bronze")
    silver: Path = _resolve("SILVER_DIR", "data/silver")
    gold: Path = _resolve("GOLD_DIR", "data/gold")


@dataclass(frozen=True)
class Config:
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    schema_registry_url: str = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:18081")
    topics: Topics = Topics()
    paths: Paths = Paths()

    # --- Parâmetros de streaming (Silver / F2) ---
    # Início do evento (UTC) — usado para alinhar as janelas tumbling.
    event_start_utc: str = os.getenv("EVENT_START_UTC", "2026-05-20T21:45:00Z")
    # Tamanho da janela de agregação (CCV, QoE por CDN).
    window_seconds: int = int(os.getenv("WINDOW_SECONDS", "60"))
    # Gap de inatividade que fecha uma sessão. > 180s para não partir a sessão
    # no gap de heartbeats do mid-roll (~3 min sem heartbeat durante o ad break).
    session_gap_seconds: int = int(os.getenv("SESSION_GAP_SECONDS", "300"))
    # Allowed lateness "semântico" para o modo LIVE (tolera OOO ≤15s + skew ±5s).
    # Em live, eventos mais atrasados que isso iriam para o side output `late_events`.
    allowed_lateness_seconds: int = int(os.getenv("ALLOWED_LATENESS_SECONDS", "20"))
    # Espera do watermark (EventClock). No replay BOUNDED (mais rápido que o tempo
    # real) usamos um valor grande para que as janelas só fechem no EOF — senão o
    # watermark dispara à frente e descarta eventos como late. Ver DESIGN.md (late data).
    watermark_wait_seconds: int = int(os.getenv("WATERMARK_WAIT_SECONDS", "86400"))

    # --- Serving / dashboard (F4) ---
    # Janela rolling (em minutos) para o sinal de rebuffer por CDN no dashboard.
    rolling_window_minutes: int = int(os.getenv("ROLLING_WINDOW_MINUTES", "5"))
    # Limiar de alerta do rebuffer rolling. Saudável fica < 0.07 (pico da cdn-c);
    # a degradação da cdn-b chega a ~0.19. 0.08 isola o burst sem falso-positivo.
    alert_rebuffer_threshold: float = float(os.getenv("ALERT_REBUFFER_THRESHOLD", "0.08"))


def load_config() -> Config:
    return Config()
