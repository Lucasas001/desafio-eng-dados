# Operação Maracanã — Resumo das Fases do Desafio

> Documento de referência: o que precisa ser feito em cada fase do desafio
> (Data Engineer — Telemetria de Audiência em Tempo Real). Construir do zero,
> em partes pequenas.

## Contexto que amarra tudo

São **3 clientes** com necessidades diferentes sobre o mesmo dado:

- **Comercial** → números near-real-time (p95 < 30s) para vender patrocínio durante o jogo.
- **Produto** → QoE por device/CDN/região em tempo real, para decidir mitigação durante o jogo.
- **Financeiro** → reconciliação **batch** no dia seguinte, auditável e idempotente (a "verdade contábil").

Isso é o porquê de existir **streaming (rápido, aproximado)** e **batch (lento, exato)**
sobre os mesmos dados — uma arquitetura tipo Lambda. Essa tensão é o coração do desafio.

### 5 anomalias propositais (conviver, não limpar)

1. Eventos **fora de ordem** em até 15s.
2. **Duplicatas** (~1% das mensagens — emula at-least-once do broker).
3. **Schema v2** em ~0.5% dos eventos (campo extra `network_type`).
4. **Burst de degradação na `cdn-b`** entre os minutos 60 e 75 (errors ~50x, buffers ~9x).
5. **Clock skew** de ±5s consistente por device.

### Datasets fornecidos (gerador Python determinístico)

| Arquivo | O que é | Volume (default 2k sessões) |
|---|---|---|
| `player_events.jsonl` | Stream A — telemetria de player (CMCD-like) | ~525k eventos |
| `scte35_markers.jsonl` | Stream B — cue tones de quebra comercial | ~10 marcadores |
| `content_metadata.jsonl` | Dataset C — catálogo SCD | ~51 conteúdos |
| `ad_decisions.jsonl` | Dataset D — impressões de ad (uso opcional) | ~16k decisões |

---

## F1 — Ingestão e Contratos (camada Bronze)

**O que é:** a porta de entrada. Transformar os arquivos `.jsonl` em streams num
broker e guardar uma cópia crua imutável.

**O que precisa ser feito:**

- Definir o **contrato** dos 3 streams principais — escolher formato (JSON Schema,
  Avro ou Protobuf) — com **regras de compatibilidade** explícitas (ex: BACKWARD).
- Um **producer** que lê os JSONL e publica num broker (Kafka, Redpanda, ou
  simulação em memória).
- Persistir a **Bronze**: dados crus, imutáveis, append-only, em Parquet/Iceberg/Delta local.

**Conceito-chave:** Bronze é "fonte fiel do que chegou", sem transformação. Nunca
reescreve, só anexa.

---

## F2 — Streaming (camada Silver, near real-time)

**O que é:** processar os eventos em tempo quase real para alimentar comercial e produto.

**O que precisa ser feito:**

- **Sessionizar** os `player_events` por `session_id`.
- Calcular **métricas de QoE**: rebuffering ratio, video startup time,
  exit-before-video-start, average bitrate, error rate.
- Calcular **métricas de audiência**: CCV (concurrent viewers) por
  região/device/CDN, em **janelas de 1 min**.
- Fazer **junção temporal** com os `scte35_markers` (enriquecer cada sessão com o
  ad break vigente naquele momento).
- Garantir **idempotência** e documentar a **estratégia de dedupe** (~1% de duplicatas).

**Conceitos-chave:** *event-time vs processing-time*, *watermarks* e *allowed
lateness* (para out-of-order e clock skew), *windowing*.

---

## F3 — Batch (camada Gold, fonte da verdade)

**O que é:** recomputar as mesmas métricas, mas com rigor contábil, para o financeiro.

**O que precisa ser feito:**

- Recalcular tudo **a partir da Bronze** (não da Silver), cobrindo o dia inteiro.
- Regras mais rígidas: só **sessões fechadas**, **dedupe global** (não por janela),
  join com `content_metadata` e `ad_decisions`.
- Produzir **tabelas Gold particionadas**.
- No `DESIGN.md`: explicar **por que existem duas camadas**, **quando divergem**
  (Silver aproximada/parcial, Gold completa), e **como reconciliar**.

**Conceito-chave:** **idempotência forte** — reprocessar a Bronze tem que gerar Gold
*bit-a-bit idêntica* (a menos de timestamps de execução).

---

## F4 — Servimento e dashboard mínimo

**O que é:** expor os números para um humano ver/decidir.

**O que precisa ser feito (dashboard com 4 coisas):**

- CCV por região.
- Rebuffering ratio rolling de 5 min por CDN.
- Um **alerta visual** quando a `cdn-b` degradar (burst min 60–75).
- Uma tabela de **impacto comercial por marker SCTE-35**.
- Stack livre: FastAPI, Streamlit, Grafana+ClickHouse, etc.

---

## F5 — Observabilidade de dados

**O que é:** confiar nos dados. Checks automáticos de qualidade.

**O que precisa ser feito:**

- Pelo menos **6 data quality checks** cobrindo as 4 dimensões clássicas:
  **freshness**, **volume**, **schema**, **distribution**.
- Ao menos **1 check em runtime** no streaming (não só pós-batch).
- **SLOs de dados** documentados em YAML.
- Ao menos **1 runbook** de incidente.

---

## F6 — Schema evolution end-to-end

**O que é:** provar que a plataforma evolui sem quebrar consumidores antigos.

**O que precisa ser feito:**

- Demonstrar como o campo novo **`network_type`** (schema v2, ~0.5% dos eventos)
  flui: contrato → streaming → Gold → dashboard, **sem quebrar** quem usa v1.
- Documentar a estratégia: schema registry, modos de compatibilidade, valores default.

---

## Requisitos transversais (obrigatórios, cobrados no DESIGN.md)

- **Reprodutível:** `docker compose up` / `make demo` sobe tudo.
- **Idempotente / exactly-once vs at-least-once:** onde aplica cada um e por quê.
- **Late-arriving data:** watermarks, allowed lateness, re-emissão.
- **Custo:** gargalo dominante se rodasse 24/7.
- **LGPD:** ponto de pseudonimização do `user_id` e onde a chave viveria em produção.
- **Recuperação:** como o pipeline se recupera de uma queda do broker por 30 min.

## Entregáveis de documentação

- `README.md` — quickstart, decisões de stack, como executar, limitações conhecidas.
- `DESIGN.md` — 4 a 8 páginas, com diagrama de arquitetura, trade-offs ("considerei
  X, escolhi Y porque…"), ADRs, e seção "se eu tivesse mais 2 semanas".
- `CONTRACTS/` — schemas versionados com compat policy documentada.
- `OBSERVABILITY/` — definições dos checks, SLOs em YAML, screenshot do dashboard.
- `RUNBOOK.md` — ao menos 2 incidentes hipotéticos ("broker down 30 min", "schema drift").
- **Testes** — mínimo: transformação na Silver, contrato, e 1 teste end-to-end "smoke".

## Como avaliam (6 dimensões)

1. Código e engenharia (legibilidade, testes, idempotência, error handling, logs).
2. Arquitetura e trade-offs (batch vs streaming, exactly-once, late data, watermarks).
3. Visão de plataforma (contratos versionados, schema evolution, lineage, governança).
4. Observabilidade de dados (4 dimensões, SLOs, runbook).
5. Comunicação (clareza do README/DESIGN, diagramas).
6. Sabor de domínio (QoE, ad insertion, SCTE-35, live vs VOD).

> Atenção extra a: escopo explícito, o que decidiu **não** fazer, custo
> organizacional, ADRs no design doc, e visão de "pipeline como produto de plataforma".
