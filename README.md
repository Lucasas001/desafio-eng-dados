# Operação Maracanã — Telemetria de Audiência em Tempo Real

**Lucas Araujo** · [LinkedIn](https://www.linkedin.com/in/lucas-engenharia/)

Slice vertical de uma plataforma híbrida (batch + streaming) para telemetria de
audiência de uma transmissão ao vivo (final do Brasileirão 2026). Atende três
necessidades sobre o mesmo dado: **comercial** (CCV near-RT), **produto** (QoE/CDN
em tempo quase real) e **financeiro** (Gold batch auditável e idempotente).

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

Cada fase responde a um requisito do desafio. Para cada uma: **o que é** (problema),
**o que desenvolvi** (solução) e **evidência** de execução local (`make demo`, 500 sessões).
Gráficos gerados via `scripts/generate_readme_evidence.py`.

### Geração de dados (`make data`)

**O que é:** base sintética do desafio — quatro datasets JSONL com anomalias
propositais (OOO, duplicatas ~1%, schema v2 ~0,5%, burst cdn-b min 60–75, clock skew).

**O que desenvolvi:** gerador autocontido em `generators/` + `generate_all.py`
(no repositório, sem depender de pasta externa). Produz `player_events`,
`scte35_markers`, `content_metadata` e `ad_decisions`. As anomalias **não são
removidas** — a pipeline convive com elas (ver `DESIGN.md`).

**Evidência:**

```text
[player_events] escrevendo 12,383 linhas em data/raw/player_events.jsonl   # N_SESSIONS=50 (rápido)
[player_events] escrevendo ~135k linhas                                    # N_SESSIONS=500 (demo)
[ad_decisions] gerados 294 decisões …
Concluído. Artefatos: player_events · scte35_markers · content_metadata · ad_decisions
```

### F1 — Ingestão e Contratos ✅

**O que é:** porta de entrada da plataforma — publicar os streams num broker com
contrato versionado e persistir uma **Bronze** imutável (cópia fiel do que chegou,
sem transformação de negócio).

**O que desenvolvi:**

- Contratos **JSON Schema (draft-07)** em `CONTRACTS/`, compat **BACKWARD** no
  Schema Registry (Redpanda embutido).
- **Producer** (`maracana.producer`) que valida cada evento na borda; inválidos vão
  para dead-letter (DLQ), nunca entram no lake.
- **Bronze sink** (`maracana.bronze`) consome os tópicos e grava Parquet append-only
  com payload cru + metadados de ingestão (`ingest_ts`, offset Kafka).
- Orquestração: `make schemas` → `make produce` → `make bronze`.

**Evidência** (`make produce` → `make bronze`):

```text
[produce] player_events: 135,213 publicados
[produce] scte35_markers: 10 publicados
[produce] inválidos (DLQ): 0  ·  throughput: ~20k msg/s

[bronze] player_events: 135,213 linhas -> data/bronze/player_events
[bronze] OK — 135,223 linhas persistidas.
```

### F2 — Streaming / Silver ✅

**O que é:** camada **near real-time** para comercial e produto — sessionizar
eventos, calcular QoE e CCV em janelas de 1 min, enriquecer com ad breaks SCTE-35,
com dedupe e tratamento de eventos atrasados/fora de ordem.

**O que desenvolvi:**

- Pipeline **Bytewax** com **event-time**, watermark e dedup por `event_id`.
- Agregações: **CCV/min** (região), **QoE/CDN/min** (rebuffer, errors, bitrate),
  **sessões** (gap de inatividade 300s — cobre o buraco de heartbeats no mid-roll).
- **Join temporal** com `scte35_markers`; side output `late_events` para OOO/skew.
- **Runtime QC** (4 checks) gravado ao final do job — base do F5.
- Modo **replay bounded**: `watermark_wait_seconds` alto para fechar janelas no EOF
  (em live usaria `allowed_lateness` ~20s — documentado no `DESIGN.md`).

**Evidência** (`make silver`):

```text
[silver] runtime QC → …/runtime_metrics.json (4 checks, 0 fail)
  [PASS] runtime_v2_missing_network_type
  [PASS] runtime_unknown_event_type
  [PASS] runtime_unknown_cdn
  [PASS] runtime_future_event_ts
```

### F3 — Batch / Gold ✅

**O que é:** **fonte da verdade** para o financeiro — recomputar métricas a partir
da Bronze com regras mais rígidas (dedupe global, sessões fechadas, joins de
referência), idempotente e auditável.

**O que desenvolvi:**

- Job **DuckDB** (`maracana.gold`) que lê **somente a Bronze** (não a Silver).
- **Dedup global** por `event_id`; sessões fechadas; métricas QoE/CCV equivalentes
  às da Silver, porém com cobertura completa do replay.
- Joins com `content_metadata` e `ad_decisions` (referência local, fora do broker).
- Tabelas Gold particionadas: `ccv_minute`, `qoe_cdn_minute`, `qoe_sessions`,
  `ad_impact`. Idempotência verificada por hash entre reprocessamentos.
- Silver e Gold **reconciliam 100%** neste replay bounded; em live divergiriam
  enquanto sessões ainda estão abertas (ver `DESIGN.md` §4).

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

**O que é:** expor os números para decisão humana durante o evento — CCV, saúde de
CDN, alerta de degradação e impacto comercial por quebra SCTE-35.

**O que desenvolvi:**

- Dashboard **Streamlit + Altair** (`maracana.dashboard`) lendo a **Gold** via DuckDB.
- Painéis exigidos pelo desafio: CCV por região, rebuffer rolling 5 min/CDN,
  alerta visual **cdn-b** (burst min 60–75), tabela de impacto comercial por marker.
- Painel extra: distribuição de **`network_type`** (F6).
- Tema escuro, queries separadas em `queries.py` (testáveis sem subir o Streamlit).
- `make dashboard` → http://localhost:8501

**Evidência** (métricas servidas pela Gold — mesmo dataset do dashboard):

![CCV por região](docs/evidence/f4-ccv-por-regiao.png)

![Rebuffer por CDN (anomalia cdn-b)](docs/evidence/f4-rebuffer-por-cdn.png)

### F5 — Observabilidade ✅

**O que é:** confiar nos dados — checks automáticos de qualidade, SLOs e runbooks
para incidentes (freshness, volume, schema, distribution).

**O que desenvolvi:**

- **13 checks** (`maracana.observability`): 9 batch sobre Bronze/Silver/Gold +
  4 runtime na Silver (inclui validação de `network_type` v2).
- Catálogo em `OBSERVABILITY/checks.yaml`, SLOs em `OBSERVABILITY/slos.yaml`.
- **`RUNBOOK.md`**: broker down 30 min, schema drift, lag Silver, degradação CDN.
- `make checks` falha com exit code ≠ 0 se algum check quebrar (utilizável em CI).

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

**O que é:** provar que a plataforma evolui — campo novo **`network_type`** (schema v2,
~0,5% dos eventos) flui contrato → streaming → Gold → dashboard **sem quebrar**
consumidores v1.

**O que desenvolvi:**

- Contrato v2 em `CONTRACTS/player_event.v2.json`, registrado com compat **BACKWARD**.
- Silver/Gold aplicam default `schema_version=v1` e `COALESCE(network_type, 'unknown')`.
- Consumidor v1 ignora o campo extra; métricas legadas intactas.
- Demo CLI `make evolution` + documentação em `CONTRACTS/SCHEMA_EVOLUTION.md`
  (estratégia de rollout em 4 passos).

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

**O que é:** garantir que contratos, transforms e o fluxo end-to-end não regredem.

**O que desenvolvi:** suíte **pytest** (15 testes) — validação JSON Schema,
transforms Silver (dedup, janelas, sessões), smoke e2e e propagação v2/`network_type`.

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
