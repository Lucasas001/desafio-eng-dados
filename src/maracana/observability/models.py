"""Modelos compartilhados dos data quality checks."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from enum import Enum


class Dimension(str, Enum):
    FRESHNESS = "freshness"
    VOLUME = "volume"
    SCHEMA = "schema"
    DISTRIBUTION = "distribution"


@dataclass(frozen=True)
class CheckResult:
    check_id: str
    dimension: str
    layer: str  # "batch" | "runtime"
    passed: bool
    message: str
    value: float | int | str | None = None
    threshold: float | int | str | None = None

    def to_dict(self) -> dict:
        return asdict(self)

    def format_line(self) -> str:
        icon = "PASS" if self.passed else "FAIL"
        extra = ""
        if self.value is not None:
            extra = f" (valor={self.value}"
            if self.threshold is not None:
                extra += f", limiar={self.threshold}"
            extra += ")"
        return f"[{icon}] {self.check_id} [{self.dimension}/{self.layer}] — {self.message}{extra}"
