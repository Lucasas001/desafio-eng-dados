"""CLI dos data quality checks (F5).

Roda checks batch sobre Bronze/Silver/Gold e reconcilia métricas runtime
geradas pela Silver. Exit code 0 = todos passaram; 1 = algum falhou.

    uv run python -m maracana.observability.run
"""
from __future__ import annotations

import sys
from collections import Counter

from maracana.common.config import load_config
from maracana.observability.batch import run_batch_checks


def main() -> int:
    cfg = load_config()
    results = run_batch_checks(cfg)

    print(f"[checks] avaliando data lake em {cfg.paths.bronze.parent}")
    print(f"[checks] SLOs: OBSERVABILITY/slos.yaml\n")

    by_dim = Counter()
    passed = failed = 0
    for r in results:
        print(r.format_line())
        by_dim[r.dimension] += 1
        if r.passed:
            passed += 1
        else:
            failed += 1

    print(f"\n--- resumo: {passed} pass, {failed} fail (total {len(results)}) ---")
    print("dimensões:", ", ".join(f"{d}={c}" for d, c in sorted(by_dim.items())))
    runtime_n = sum(1 for r in results if r.layer == "runtime")
    print(f"runtime: {runtime_n} check(s)")

    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
