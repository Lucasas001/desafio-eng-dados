"""Checks de qualidade em runtime (Silver / Bytewax).

Executados evento a evento durante o streaming — não esperam o batch fechar.
Acumulam contadores em memória (single-worker) e persistem JSON ao final do run
em `data/silver/_observability/runtime_metrics.json` para reconciliação com os
checks batch (`make checks`).
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from maracana.observability.models import CheckResult, Dimension

logger = logging.getLogger("maracana.observability.runtime")

ALLOWED_EVENT_TYPES = {
    "video_start", "video_end", "heartbeat", "buffer_start", "buffer_end",
    "bitrate_switch", "error", "ad_start", "ad_end",
    "seek", "pause", "resume",
}
ALLOWED_CDNS = {"cdn-a", "cdn-b", "cdn-c"}


@dataclass
class RuntimeObserver:
    """Acumula métricas de QC por evento processado na Silver."""

    events_seen: int = 0
    v2_seen: int = 0
    v2_missing_network: int = 0
    unknown_event_type: int = 0
    unknown_cdn: int = 0
    future_skew_violations: int = 0
    violations: list[dict] = field(default_factory=list)

    def observe(self, event: dict) -> dict:
        """Inspeciona um evento e o repassa inalterado (não bloqueia o pipeline)."""
        self.events_seen += 1

        et = event.get("event_type")
        if et not in ALLOWED_EVENT_TYPES:
            self.unknown_event_type += 1
            self._log_violation("runtime_unknown_event_type", event, f"tipo={et!r}")

        cdn = event.get("cdn")
        if cdn not in ALLOWED_CDNS:
            self.unknown_cdn += 1
            self._log_violation("runtime_unknown_cdn", event, f"cdn={cdn!r}")

        if event.get("schema_version") == "v2":
            self.v2_seen += 1
            if not event.get("network_type"):
                self.v2_missing_network += 1
                self._log_violation(
                    "runtime_v2_missing_network_type", event, "v2 sem network_type"
                )

        # Freshness: evento não pode estar > 10 min no futuro (tolerância de skew).
        event_ts = event.get("event_ts")
        if event_ts is not None:
            skew_s = (event_ts - datetime.now(timezone.utc)).total_seconds()
            if skew_s > 600:
                self.future_skew_violations += 1
                self._log_violation("runtime_future_event_ts", event, f"skew=+{skew_s:.0f}s")

        return event

    def _log_violation(self, check_id: str, event: dict, detail: str) -> None:
        if len(self.violations) < 20:  # amostra — evita log/sink gigante
            self.violations.append({
                "check_id": check_id,
                "event_id": event.get("event_id"),
                "session_id": event.get("session_id"),
                "detail": detail,
            })
        logger.warning("runtime_qc %s session=%s %s", check_id, event.get("session_id"), detail)

    def results(self) -> list[CheckResult]:
        """Avalia contadores contra limiares (SLOs de runtime)."""
        return [
            CheckResult(
                check_id="runtime_v2_missing_network_type",
                dimension=Dimension.SCHEMA.value,
                layer="runtime",
                passed=self.v2_missing_network == 0,
                message="eventos v2 devem trazer network_type",
                value=self.v2_missing_network,
                threshold=0,
            ),
            CheckResult(
                check_id="runtime_unknown_event_type",
                dimension=Dimension.SCHEMA.value,
                layer="runtime",
                passed=self.unknown_event_type == 0,
                message="event_type deve estar no vocabulário conhecido",
                value=self.unknown_event_type,
                threshold=0,
            ),
            CheckResult(
                check_id="runtime_unknown_cdn",
                dimension=Dimension.DISTRIBUTION.value,
                layer="runtime",
                passed=self.unknown_cdn == 0,
                message="cdn deve ser cdn-a, cdn-b ou cdn-c",
                value=self.unknown_cdn,
                threshold=0,
            ),
            CheckResult(
                check_id="runtime_future_event_ts",
                dimension=Dimension.FRESHNESS.value,
                layer="runtime",
                passed=self.future_skew_violations == 0,
                message="eventos não devem estar >10 min no futuro",
                value=self.future_skew_violations,
                threshold=0,
            ),
        ]

    def flush(self, path: Path) -> list[CheckResult]:
        """Persiste métricas e retorna resultados dos checks runtime."""
        path.parent.mkdir(parents=True, exist_ok=True)
        results = self.results()
        payload = {
            "events_seen": self.events_seen,
            "v2_seen": self.v2_seen,
            "checks": [r.to_dict() for r in results],
            "sample_violations": self.violations,
        }
        path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        return results


_observer = RuntimeObserver()


def get_observer() -> RuntimeObserver:
    return _observer


def reset_observer() -> None:
    global _observer
    _observer = RuntimeObserver()
