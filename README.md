# Operação Maracanã — Telemetria de Audiência em Tempo Real

Slice vertical de uma plataforma híbrida (batch + streaming) para telemetria de
audiência de uma transmissão ao vivo (final do Brasileirão 2026).

Decisões de arquitetura (ADRs) e trade-offs: [`DESIGN.md`](DESIGN.md) ·
Mapa das fases: [`FASES.md`](FASES.md) · Runbooks: [`RUNBOOK.md`](RUNBOOK.md)

## Stack (resumo)

| Camada | Escolha |
|---|---|
| Broker | Redpanda (+ Schema Registry) |
| Contrato | JSON Schema (draft-07), compat BACKWARD |
| Streaming (Silver) | Bytewax |
| Lake | Parquet puro |
| Batch (Gold) / Query | DuckDB |
| Serving (dashboard) | Streamlit (+ Altair) sobre DuckDB |
| Orquestração local | Makefile + docker compose |

## Pré-requisitos

| Ferramenta | Versão / nota |
|---|---|
| **Docker Desktop** | Redpanda via `docker compose` |
| **uv** | [docs.astral.sh/uv](https://docs.astral.sh/uv/) — instala deps e Python 3.12 |
| **Python** | 3.12 ou 3.13 (via `uv sync`) |
| **Make** | macOS/Linux (ou rode os alvos do Makefile manualmente) |

Após clonar, tudo roda a partir da **raiz do repositório** — não há dependência de pastas externas.
Os dados (`data/`) são gerados localmente pelo `make data` / `make demo` (não versionados).

## Demo rápida (recomendado)

```bash
git clone git@github.com:Lucasas001/desafio-eng-dados.git
cd desafio-eng-dados
make demo              # setup + infra + pipeline + checks + testes (~2–5 min)
make dashboard         # http://localhost:8501
```

`make demo` executa: `setup → up → schemas → data → produce → bronze → silver → gold → checks → evolution → test`.

Variável `N_SESSIONS` controla o volume (default **500** sessões):

```bash
make demo N_SESSIONS=2000   # dataset maior (~16 min de geração)
```

## Quickstart passo a passo

```bash
make setup
make up                    # Redpanda + Console → http://localhost:8080
make schemas
make data                  # gera JSONL sintéticos (N_SESSIONS=500 default)
make pipeline              # produce → bronze → silver → gold
make checks                # 13 data quality checks
make dashboard             # http://localhost:8501
make evolution             # prova schema v2 end-to-end (F6)
make test                  # testes unitários + smoke
```

## Estrutura do repositório

```
.
├── CONTRACTS/          # JSON Schemas versionados + SCHEMA_EVOLUTION.md
├── OBSERVABILITY/      # SLOs YAML, catálogo de checks
├── RUNBOOK.md          # Incidentes (broker down, schema drift)
├── generators/         # Gerador sintético de datasets (autocontido)
├── generate_all.py     # Orquestrador dos geradores
├── config.yaml         # Overrides opcionais do gerador
├── src/maracana/       # Código Python
│   ├── producer/       # F1 — validação + Kafka
│   ├── bronze/         # F1 — sink Parquet imutável
│   ├── silver/         # F2 — Bytewax (QoE, CCV, sessões)
│   ├── gold/           # F3 — DuckDB batch
│   ├── dashboard/      # F4 — Streamlit
│   ├── observability/  # F5 — checks batch + runtime
│   └── evolution/      # F6 — demo de schema evolution
├── tests/              # contrato, Silver, smoke e2e
├── data/               # raw / bronze / silver / gold (gitignored)
├── docker-compose.yml
└── Makefile
```

## Fases implementadas

### F1 — Ingestão e Contratos ✅

Contratos em `CONTRACTS/` (JSON Schema, compat BACKWARD). Producer valida na borda;
inválidos → dead-letter. Bronze imutável com payload cru + metadados de ingestão.

### F2 — Streaming / Silver ✅

Bytewax: event-time, watermark, dedup por `event_id`, CCV/min, QoE/CDN/min,
sessionização, join SCTE-35, side output `late_events`, runtime QC (F5).

### F3 — Batch / Gold ✅

DuckDB sobre Bronze: dedup global, sessões fechadas, joins `content_metadata` +
`ad_decisions`, idempotência bit-a-bit verificada.

### F4 — Serving / Dashboard ✅

Streamlit: CCV/região, rebuffer rolling/CDN, alerta cdn-b, impacto comercial SCTE-35,
painel schema v2 / `network_type`.

### F5 — Observabilidade ✅

13 checks (4 dimensões), 4 runtime na Silver, SLOs YAML, runbooks.

### F6 — Schema evolution ✅

`network_type` v1→v2 end-to-end. Ver `CONTRACTS/SCHEMA_EVOLUTION.md` e `make evolution`.

## Limitações conhecidas

- **Replay bounded**, não live contínuo: Silver usa `watermark_wait` grande → janelas
  fecham no EOF; em produção usaria `allowed_lateness` ~20s.
- **Single-worker Bytewax** — suficiente para o slice; escala horizontal não implementada.
- **JSON Schema no Registry** — checker menos rigoroso que Avro para campos obrigatórios
  (documentado em `CONTRACTS/README.md`); mitigado com testes CI.
- **`content_metadata`** não passa pelo broker — join direto na Gold (decisão de escopo).
- **Dashboard** lê Gold (consolidada), não Silver near-RT — convergem neste replay.

## Uso de IA assistente

Este projeto foi desenvolvido com **Cursor (Claude)** como pair programmer:

- Geração inicial de scaffolding (docker compose, Makefile, estrutura de pacotes).
- Implementação iterativa das fases F1–F6 com revisão humana a cada etapa.
- Debugging (watermark replay, idempotência Gold, cache Streamlit).
- Documentação (ADRs, runbooks, SCHEMA_EVOLUTION.md).

As **decisões principais** — o que construir, stack escolhida, trade-offs e
validações empíricas — foram **definidas e revisadas pelo autor** em cada fase.
A IA auxiliou na execução; o raciocínio por trás de cada escolha está em `DESIGN.md`.
