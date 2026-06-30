# Observabilidade de dados (F5)

Checks automáticos de qualidade cobrindo as **4 dimensões clássicas**:
freshness, volume, schema e distribution.

## Como executar

```bash
make checks          # batch + reconciliação runtime (exit 1 se falhar)
make silver          # gera métricas runtime em data/silver/_observability/
```

Pré-requisito: pipeline completo (`make bronze && make silver && make gold`).

## Arquivos

| Arquivo | Conteúdo |
|---|---|
| `slos.yaml` | Limiares numéricos dos SLOs de dados |
| `checks.yaml` | Catálogo declarativo dos checks (id, dimensão, camada) |
| `../RUNBOOK.md` | Runbooks de incidente |

## Implementação

Código em `src/maracana/observability/`:

- **`runtime.py`** — checks **em tempo de execução** na Silver (Bytewax). Inspeciona
  cada evento após o parse; não bloqueia o pipeline; persiste JSON ao final.
- **`batch.py`** — checks pós-batch sobre Parquet (DuckDB). Roda após Bronze/Silver/Gold.
- **`run.py`** — CLI (`make checks`).

## Resumo dos checks (13 total)

| Dimensão | Batch | Runtime |
|---|---|---|
| Freshness | ingest lag P95, gold coverage | future event_ts |
| Volume | event count, duplicate rate, Silver↔Gold parity | — |
| Schema | required fields, v2 + network_type | v2 missing network, unknown event_type |
| Distribution | CDN balance, cdn-b degradation | unknown CDN |

## Métricas runtime

Após `make silver`, verifique:

```
data/silver/_observability/runtime_metrics.json
```

Contém contadores (`events_seen`, `v2_seen`) e resultado dos 4 checks runtime.

## Dashboard

Screenshot do dashboard de servimento: ver F4 (`make dashboard`).
Para a entrega formal, capture `http://localhost:8501` e salve em
`OBSERVABILITY/dashboard.png` (opcional).
