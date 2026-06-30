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
├── docs/evidence/      # gráficos do README (gerados localmente)
├── scripts/            # utilitários (ex.: generate_readme_evidence.py)
├── data/               # raw / bronze / silver / gold (gitignored)
├── docker-compose.yml
└── Makefile
```

## Fases implementadas

Cada fase abaixo descreve **o que foi construído** e, em seguida, **evidências**
de uma execução local com `make demo` (500 sessões). Gráficos gerados via
`scripts/generate_readme_evidence.py`.

### Geração de dados (`make data`)

Gerador sintético autocontido (`generators/` + `generate_all.py`): produz
`player_events`, `scte35_markers`, `content_metadata` e `ad_decisions` com
anomalias controladas (~1% duplicatas, degradação cdn-b, ~0,5% eventos v2).

**Evidência:**

```text
[player_events] escrevendo 12,383 linhas em data/raw/player_events.jsonl   # N_SESSIONS=50 (rápido)
[player_events] escrevendo ~135k linhas                                    # N_SESSIONS=500 (demo)
[ad_decisions] gerados 294 decisões …
Concluído. Artefatos: player_events · scte35_markers · content_metadata · ad_decisions
```

### F1 — Ingestão e Contratos ✅

Contratos em `CONTRACTS/` (JSON Schema, compat BACKWARD). Producer valida na borda;
inválidos → dead-letter. Bronze imutável com payload cru + metadados de ingestão.

**Evidência** (`make produce` → `make bronze`):

```text
[produce] player_events: 135,213 publicados
[produce] scte35_markers: 10 publicados
[produce] inválidos (DLQ): 0  ·  throughput: ~20k msg/s

[bronze] player_events: 135,213 linhas -> data/bronze/player_events
[bronze] OK — 135,223 linhas persistidas.
```

### F2 — Streaming / Silver ✅

Bytewax: event-time, watermark, dedup por `event_id`, CCV/min, QoE/CDN/min,
sessionização, join SCTE-35, side output `late_events`, runtime QC (F5).

**Evidência** (`make silver`):

```text
[silver] runtime QC → …/runtime_metrics.json (4 checks, 0 fail)
  [PASS] runtime_v2_missing_network_type
  [PASS] runtime_unknown_event_type
  [PASS] runtime_unknown_cdn
  [PASS] runtime_future_event_ts
```

### F3 — Batch / Gold ✅

DuckDB sobre Bronze: dedup global, sessões fechadas, joins `content_metadata` +
`ad_decisions`, idempotência bit-a-bit verificada.

**Evidência** (`make gold`):

```text
[gold] tabelas escritas em data/gold
  - gold_ccv_minute: 6402 linhas
  - gold_qoe_cdn_minute: 551 linhas
  - gold_qoe_sessions: 500 linhas
  - gold_ad_impact: 6 linhas
```

![Volumes Bronze → Silver → Gold](docs/evidence/f1-f3-volumes.png)

### F4 — Serving / Dashboard ✅

Streamlit: CCV/região, rebuffer rolling/CDN, alerta cdn-b, impacto comercial SCTE-35,
painel schema v2 / `network_type`. Painel em http://localhost:8501 (`make dashboard`).

**Evidência** (métricas servidas pela Gold — mesmo dataset do dashboard):

![CCV por região](docs/evidence/f4-ccv-por-regiao.png)

![Rebuffer por CDN (anomalia cdn-b)](docs/evidence/f4-rebuffer-por-cdn.png)

### F5 — Observabilidade ✅

13 checks batch (4 dimensões), 4 runtime na Silver, SLOs YAML, runbooks.

**Evidência** (`make checks`):

```text
[PASS] batch_bronze_event_count          — 135,213 eventos
[PASS] batch_bronze_duplicate_rate       — 0.96% (anomalia sintética ~1%)
[PASS] batch_distribution_cdn_b_degradation — rebuffer cdn-b ≥ 3× cdn-a
[PASS] batch_silver_gold_session_parity  — |Silver − Gold| = 0
…
--- resumo: 13 pass, 0 fail (total 13) ---
```

### F6 — Schema evolution ✅

`network_type` v1→v2 end-to-end. Ver `CONTRACTS/SCHEMA_EVOLUTION.md` e `make evolution`.

**Evidência** (`make evolution`):

```text
=== F6 · Evolução de schema: network_type (v1 → v2) ===
  [✓] eventos v2 na Bronze — 712/135213 (0.53%)
  [✓] sessões v2 na Silver — 315/500
  [✓] network_type propagado — 295 sessões
  [✓] consumidor v1 intacto — rebuffer médio 0.009
=== Resultado: PASS ===
```

![network_type nas sessões Gold](docs/evidence/f6-network-type.png)

### Testes (`make test`)

Suíte pytest: contratos JSON Schema, transforms Silver, smoke e2e e propagação v2.

**Evidência:**

```text
15 passed in 0.62s
```

> **Regenerar os gráficos** após rodar o pipeline:  
> `uv run --with matplotlib python scripts/generate_readme_evidence.py`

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
