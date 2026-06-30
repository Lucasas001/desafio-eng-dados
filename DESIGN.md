# DESIGN — Operação Maracanã

> Design doc (vivo). Registra arquitetura, decisões (ADRs) e trade-offs.
> Vai sendo preenchido conforme as fases avançam.

## 1. Contexto e objetivo

Slice vertical de uma plataforma híbrida (batch + streaming) para telemetria de
audiência de uma transmissão ao vivo (final do Brasileirão 2026, pico estimado de
8M de espectadores simultâneos).

Três consumidores, três necessidades sobre o mesmo dado:

- **Comercial** — números near-real-time (p95 < 30s) para vender patrocínio durante o jogo.
- **Produto** — QoE por device/CDN/região em tempo real, para acionar mitigação durante o jogo.
- **Financeiro** — reconciliação batch no dia seguinte, auditável e idempotente (a "verdade contábil").

Essa tensão **rápido-e-aproximado (streaming)** vs **lento-e-exato (batch)** sobre os
mesmos dados motiva uma arquitetura tipo Lambda (Bronze → Silver streaming + Gold batch).

## 2. Visão de arquitetura

```
                       ┌──────────────────┐
 player_events.jsonl   │                  │   Bronze (Parquet imutável, append-only)
 scte35_markers.jsonl ─┤  Producer (Py)   ├──► tópicos Redpanda ──► consumidor ──► data/bronze/
 content_metadata      │  + JSON Schema   │                                   │
 ad_decisions          │  Schema Registry │                                   │
                       └──────────────────┘                                   │
                                                                              │
        ┌─────────────────────────────────────────────────────────┬──────────┘
        │                                                           │
   F2 SILVER (Bytewax, streaming near-RT)                     F3 GOLD (DuckDB, batch)
   - sessionização, QoE, CCV/1min                             - recompute do dia inteiro
   - join temporal SCTE-35                                    - dedupe global, sessões fechadas
   - dedupe + watermark/allowed lateness                      - join content_metadata + ad_decisions
        │                                                     - tabelas particionadas, idempotente
        │                                                           │
        └────────────► data/silver/ ───────┐         ┌──── data/gold/
                                            ▼         ▼
                                   F4 SERVING (DuckDB + dashboard)
                                   - CCV por região, rebuffering rolling 5min/CDN
                                   - alerta cdn-b, impacto comercial por SCTE-35

  F5 Observabilidade: checks (freshness/volume/schema/distribution) + SLOs YAML + runbook
  F6 Schema evolution: network_type (v1→v2) contrato → streaming → gold → dashboard
```

```mermaid
flowchart TB
  subgraph sources [Fontes]
    PE[player_events.jsonl]
    SCTE[scte35_markers.jsonl]
    META[content_metadata]
    ADS[ad_decisions]
  end

  subgraph ingest [F1 Ingestão]
    SR[Schema Registry BACKWARD]
    PROD[Producer + validação]
    BRZ[(Bronze Parquet)]
  end

  subgraph stream [F2 Silver Bytewax]
    SLV[(Silver Parquet)]
    QC[Runtime QC]
  end

  subgraph batch [F3 Gold DuckDB]
    GLD[(Gold Parquet)]
  end

  subgraph serve [F4 Serving]
    DASH[Streamlit Dashboard]
  end

  PE --> PROD
  SCTE --> PROD
  PROD --> SR
  PROD --> BRZ
  BRZ --> SLV
  SLV --> QC
  BRZ --> GLD
  META --> GLD
  ADS --> GLD
  GLD --> DASH
  SLV -. near-RT .-> DASH
```


## 3. Decisões de arquitetura (ADRs)

### ADR-001 — Broker: Redpanda

- **Contexto:** precisamos de um broker Kafka-compatível que suba com `docker compose up`
  simples, leve em RAM, e com Schema Registry para a governança de contratos (F1/F6).
- **Decisão:** **Redpanda** (single binary, sem Zookeeper), com Schema Registry embutido.
- **Alternativas consideradas:** Kafka + Zookeeper (mais pesado, mais peças); RabbitMQ
  (não é o modelo de log/offset que queremos para replay da Bronze).
- **Consequências:** sobe em segundos, baixo consumo, replay por offset disponível,
  Schema Registry sem serviço extra. Compatível com clientes Kafka (`confluent-kafka`).
- **Nota de transparência:** eu não tinha experiência prévia com Redpanda — escolhi-o
  pelos méritos técnicos acima, e aproveitei a decisão como oportunidade de aprender uma
  ferramenta nova. Como ele é Kafka-compatível, o risco foi baixo: todo o conhecimento de
  Kafka (clientes, offsets, Schema Registry) se transfere, e um eventual fallback para
  Kafka seria de baixo custo. Registro isso por honestidade e porque o mindset de
  experimentar/avaliar ferramentas novas faz parte do trabalho de plataforma.

### ADR-002 — Engine de streaming: Bytewax (em vez de Flink)

- **Contexto:** a F2 exige event-time, watermarks, allowed lateness, windowing e
  sessionização. Orçamento de 6–10h, time Python-first, requisito de `docker compose up` simples.
- **Decisão:** **Bytewax** (Python puro, `pip install`, sem serviço extra no compose),
  que oferece o mesmo modelo de event-time/windowing.
- **Alternativas consideradas:**
  - **Flink** — padrão-ouro e conceitualmente "mais certo", mas pesado (JVM,
    JobManager + TaskManager), atrito via PyFlink, e custo de setup que consome horas
    melhor gastas em Gold/observabilidade/DESIGN. Flink SQL marcaria o bônus, mas
    adiciona serviço.
  - **Spark Structured Streaming** — também JVM/pesado para o escopo.
  - **Faust** — Python, mas projeto com pouca manutenção.
- **Consequências:** menos fricção e `docker compose up` realmente leve; abrimos mão do
  "nome de mercado" e do ecossistema de conectores do Flink.
- **Trade-off em produção:** a 8M CCV / 50k eventos/s, reavaliaríamos Flink (ou
  RisingWave/Flink SQL) pela maturidade de escala horizontal e exactly-once com sinks transacionais.

### ADR-003 — Lake: Parquet puro

- **Contexto:** precisamos de uma Bronze imutável e tabelas Gold particionadas, locais.
- **Decisão:** **Parquet puro**, particionado, com overwrite de partição para idempotência.
- **Alternativas consideradas:** Iceberg/Delta (ACID, time-travel, snapshots) — mais
  poder, mas mais dependências/serviço para um slice local.
- **Consequências:** simples e sem serviço extra; **abrimos mão** de ACID/time-travel.
  A idempotência da Gold (reprocessar → bit-a-bit idêntica) é garantida por
  overwrite determinístico de partição (a menos de timestamps de execução).
- **Trade-off em produção:** migraríamos para **Iceberg** pelo snapshot/rollback,
  schema evolution no nível de tabela e compação gerenciada.

### ADR-004 — Serving / engine de query: DuckDB

- **Contexto:** precisamos recomputar a Gold (batch, SQL) e servir queries ao dashboard.
- **Decisão:** **DuckDB** (OLAP embarcado, sem servidor) lendo Parquet nativamente.
  Faz papel duplo: motor do batch da Gold (F3) e motor de query do serving (F4).
- **Alternativas consideradas:** ClickHouse/Postgres (servidor a mais no compose),
  Druid (operacionalmente pesado).
- **Consequências:** zero serviço extra, SQL rápido sobre Parquet. O dashboard (F4) é
  uma camada de apresentação por cima (Streamlit/FastAPI — _a decidir_).

### ADR-005 — Formato de contrato: JSON Schema (draft-07) + compat BACKWARD

- **Contexto:** a origem já é JSON Lines; precisamos validar, versionar (BACKWARD) e
  governar os 3 streams, integrando ao Schema Registry do Redpanda. Evolução v1→v2
  do campo `network_type` (F6).
- **Decisão:** **JSON Schema** com política de compatibilidade **BACKWARD** no Registry.
- **Alternativas consideradas:**
  - **Avro** — wire compacto e defaults nativos (caso canônico do Registry), mas adiciona
    etapa de (de)serialização binária sobre uma origem que já é JSON.
  - **Protobuf** — o mais cerimonioso (codegen, toolchain `.proto`); faz sentido se a
    org já padronizasse Protobuf, o que não é o caso.
- **Consequências:** atrito mínimo (valida o JSON que já chega), legível e com diff
  claro em PR (bom para o gate de CI de compat, bônus). Wire verboso (JSON), sem
  enforcement de tipo na serialização.
- **Trade-off em produção:** a 8M CCV, migraríamos os `player_events` para **Avro +
  Schema Registry**, quando o custo de banda/CPU da serialização JSON passa a dominar.
- **Evidência empírica (compat):** validamos o gate via endpoint `/compatibility` do
  Redpanda. Ele **rejeita** aperto de tipo (`event_id` string→integer) e fechamento do
  modelo (`additionalProperties: false`), mas **não rejeita** "adicionar campo
  obrigatório" sob modelo aberto. Conclusão: o checker de JSON Schema é menos rígido
  que o de Avro — reforça que o Registry **não substitui** um teste de contrato próprio
  no CI, e é mais um motivo para migrar para Avro onde precisarmos de garantias estritas.

### ADR-006 — Producer: chaveamento e semântica de entrega

- **Contexto:** publicar os JSONL nos tópicos preservando as anomalias (out-of-order,
  ~1% dupes) e habilitando o processamento downstream.
- **Decisão:**
  - **Chave** = `session_id` (player_events) e `channel` (scte35_markers). Chave por
    sessão mantém todos os eventos de uma sessão na mesma partição → ordering por
    sessão e sessionização correta mesmo com múltiplos consumidores.
  - **Entrega at-least-once** com `acks=all` + `enable.idempotence=true`: o producer
    não introduz dupes por retry, mas as ~1% dupes **dos dados** são preservadas de
    propósito (dedupe é downstream, por `event_id`).
  - **Validação de contrato na borda:** todo registro é validado contra o JSON Schema;
    inválidos vão para `data/bronze/_deadletter/` (não derrubam o pipeline).
- **Consequências:** verificado com 135k eventos → 0 inválidos, 0 erros de entrega,
  ~21k msg/s. Soma dos high-watermarks das 6 partições = nº publicado (sem perda).

### ADR-007 — Silver (streaming) com Bytewax: janelas, watermark e dedup

- **Contexto:** F2 pede sessionização, QoE, CCV/1min e join SCTE-35 em near-RT,
  convivendo com out-of-order (≤15s), clock skew (±5s) e ~1% de duplicatas.
- **Decisões:**
  - **Event-time** via `EventClock` sobre o `timestamp` do evento (não ingestion-time)
    — é o que dá resultado correto sob clock skew e OOO.
  - **Dedup idempotente** por `event_id` (estado por `session_id`) antes das janelas.
    Verificado: 135.213 eventos → 133.909 distintos processados (1.304 dupes removidas).
  - **CCV**: janela tumbling de 1 min, contagem de `session_id` distintos por
    (região, device, cdn).
  - **QoE por CDN/min**: janela tumbling de 1 min com proxy de rebuffer (buffer_start
    por heartbeat) — sinal runtime barato que dispara na degradação da cdn-b.
  - **Sessionização**: `SessionWindower(gap=300s)` — gap > 180s para não partir a
    sessão no buraco de heartbeats do mid-roll. Resultado: 1 registro por sessão (500/500).
  - **Join SCTE-35**: markers (~10) são referência de baixa cardinalidade, carregados
    em snapshot no startup e cruzados por sobreposição temporal com a sessão.
  - **Idempotência do sink**: o diretório Silver é limpo e reescrito a cada run
    (leitura do offset 0) → reprocessar reconstrói as mesmas tabelas.
- **Métricas de QoE (definições):** startup = 1º heartbeat − video_start;
  exit_before_video_start = começou mas nunca tocou; rebuffering_ratio = Σ rebuffer /
  watch; avg_bitrate = média em playback; error_rate = erros/eventos (por CDN/min).
- **Validação:** burst da cdn-b detectado exatamente em [min 61–75]; 474/500 sessões
  enriquecidas com ad break; `network_type` (v2) propagado.

### ADR-008 — Gold (batch, fonte da verdade) com DuckDB (F3)

- **Contexto:** F3 pede recomputar as mesmas métricas a partir da Bronze completa
  do dia, com regras mais rigorosas (dedup global, sessões fechadas, join com
  `content_metadata` e `ad_decisions`), tabelas particionadas e **idempotência
  bit-a-bit**.
- **Decisões:**
  - **Engine: DuckDB, SQL puro sobre os Parquet da Bronze.** Set-based, sem servidor,
    embarcado no processo. O `payload` cru da Bronze é tipado via `json_extract_*`
    (schema-on-read) — a Bronze nunca precisou conhecer o schema.
  - **Dedup GLOBAL por `event_id`** (`ROW_NUMBER() … PARTITION BY event_id`), não por
    janela como na Silver. É o que garante "1 linha por evento" mesmo para duplicatas
    que cheguem em janelas/execuções diferentes.
  - **Sessões fechadas apenas:** `gold_qoe_sessions` filtra `is_closed` = terminou
    (`video_end`) **ou** teve erro **ou** ficou inativa por mais que o `session_gap`
    antes do **fim global dos dados**. A Silver pode emitir sessões ainda abertas; a
    Gold só consolida o que de fato terminou.
  - **Lógica de QoE idêntica à Silver, reexpressa em SQL:** startup, `rebuffering_ratio`
    (pareando `buffer_start→buffer_end` com `LAG`), `avg_bitrate`, `exit_before_video_start`.
    Mesmas definições ⇒ divergência só por **escopo de dados**, não por fórmula.
  - **Joins de referência:** `content_metadata` por `content_id` (gênero, premium,
    política de ad pod) e **`ad_decisions` reconciliada por `marker_id`** (o
    `user_id_anon` do ad server **não** casa com o `user_id` do player). Receita por
    impressão = `price_cpm_brl / 1000`. Resultado em `gold_ad_impact`: impressões,
    anunciantes, receita e **sessões concorrentes** na janela da quebra.
  - **Particionamento por `event_date`** (derivado do event-time). A transmissão cruza
    a meia-noite UTC → partições `2026-05-20` e `2026-05-21`, como esperado.
  - **Idempotência:** cada diretório de tabela é limpo e reescrito; `threads=1` +
    `ORDER BY` deixam a escrita determinística. **Verificado:** dois runs seguidos
    produzem hash de conteúdo **idêntico** nas 4 tabelas.
- **Validação (reconciliação Silver×Gold neste replay):** 500/500 sessões (0 só-Silver,
  0 só-Gold), CCV/min idêntico ao detalhe (soma de |diff| = 0), `rebuffering_ratio` por
  CDN idêntico (cdn-b = 0.0255 ≈ 10× cdn-a/cdn-c). `gold_ad_impact` reconcilia os 6
  markers comerciais (mid-roll de 900s → 2.254 impressões, R$ 186,70).

### ADR-009 — Serving / dashboard com Streamlit + DuckDB (F4)

- **Contexto:** F4 pede um dashboard com CCV por região, rebuffering rolling de 5 min
  por CDN, **alerta visual** da degradação da cdn-b e tabela de impacto comercial por
  marker SCTE-35. Stack livre.
- **Considerado:** Grafana+ClickHouse (poderoso, mas exige subir banco + ETL de carga,
  peso desproporcional para um slice local); FastAPI + frontend (mais código de UI).
- **Decisão: Streamlit lendo a Gold via DuckDB.** Python puro, zero infra nova (sem
  banco de serving), sobe no `make dashboard`. O DuckDB já consulta os Parquet da Gold,
  então o dashboard reusa exatamente a fonte da verdade — sem cópia nem divergência.
- **Decisões de painel:**
  - **CCV por região:** soma de `ccv` por região/min (área temporal).
  - **Rebuffer rolling 5 min/CDN:** `Σ buffer_starts / Σ heartbeats` numa janela móvel
    de 5 linhas-minuto (window function no DuckDB). É o sinal runtime barato que isola
    a cdn-b.
  - **Alerta:** limiar `ALERT_REBUFFER_THRESHOLD=0.08` — saudável fica < 0.07 (pico da
    cdn-c), a cdn-b chega a 0.19. Genérico (qualquer CDN que cruzar dispara), não
    hard-coded na cdn-b. Banner vermelho com janela e pico.
  - **Impacto comercial:** lê `gold_ad_impact` direto.
- **Insight de domínio que o painel revela:** a degradação da cdn-b (22:46–23:01)
  **coincide** com o mid-roll dinâmico mais valioso (900s, 22:45:31 — R$ 186,70 / 382
  sessões concorrentes). Ou seja, a falha de QoE bateu no break de maior receita — o
  tipo de correlação que junta o time de produto e o comercial na mesma tela.
- **Camada servida:** aqui servimos a **Gold** (consolidada). Em produção, o painel
  near-real-time leria a **Silver** (latência), e a Gold alimentaria os relatórios
  fechados; como as duas reconciliam (ver §4), a transição é transparente.

### ADR-010 — Observabilidade de dados (F5)

- **Contexto:** F5 exige ≥6 checks nas 4 dimensões (freshness, volume, schema,
  distribution), ≥1 em runtime no streaming, SLOs em YAML e runbook de incidente.
- **Considerado:** Soda / Great Expectations / dbt tests — poderosos, mas pesados
  para um slice local sem warehouse SQL dedicado.
- **Decisão: checks em código Python próprio** — batch via DuckDB sobre Parquet;
  runtime via `RuntimeObserver` no dataflow Bytewax (single-worker, contadores
  em memória + flush JSON ao final).
- **Runtime (Silver):** após parse, cada evento passa por `observe()` — valida
  schema v2/network_type, event_type conhecido, CDN válida, skew extremo. Não bloqueia
  o pipeline (observabilidade ≠ enforcement); violações vão para log + amostra JSON.
- **Batch (`make checks`):** 9 checks sobre Bronze/Gold/Silver + reconcilia os 4
  runtime persistidos. Limiares lidos de `OBSERVABILITY/slos.yaml`.
- **Runbooks:** `RUNBOOK.md` com broker down 30 min e schema drift (+ bonus CDN).
- **Integração CI (natural):** `make checks` após `make gold` no pipeline de demo.

### ADR-011 — Schema evolution end-to-end: `network_type` (F6)

- **Contexto:** F6 pede demonstrar evolução v1→v2 do contrato até o dashboard, sem
  quebrar consumidores antigos; documentar registry, compat modes e defaults.
- **Decisão:** evolução **BACKWARD** com dois campos opcionais (`schema_version`,
  `network_type`) e defaults aplicados em cada camada:
  - **Contrato:** `player_event.v2.json`; modelo aberto (`additionalProperties: true`).
  - **Producer:** valida todos contra v2 (v1 passa).
  - **Bronze:** schema-on-read; payload cru imutável.
  - **Silver:** `setdefault('schema_version','v1')`; sessão com `network_type or 'unknown'`.
  - **Gold:** `COALESCE` em SQL; dedup global.
  - **Dashboard:** painel dedicado + KPIs legados inalterados (consumidor v1 simulado).
- **Rollout:** consumidores antes de produtores (regra BACKWARD).
- **Validação:** `make evolution` (demo empírica), `make test` (contrato + Gold),
  checks F5 (`batch_schema_v2_network_type`, `runtime_v2_missing_network_type`).
- **Doc:** `CONTRACTS/SCHEMA_EVOLUTION.md` com diagrama Mermaid e checklist.

## 4. Trade-offs e garantias

- **Exactly-once vs at-least-once:** producer at-least-once (idempotente) na borda;
  dedupe por `event_id` na Silver/Gold. Exactly-once "efetivo" vem da idempotência do
  sink (overwrite determinístico), não de transações no broker.
- **Late-arriving data (watermark replay vs live):** o `EventClock` define o watermark
  como _(maior timestamp visto − wait) + tempo de sistema decorrido_. Num **replay
  bounded mais rápido que o tempo real**, o maior timestamp dispara o watermark à
  frente e descartaria eventos antigos como late. Por isso, no replay usamos
  `WATERMARK_WAIT_SECONDS` grande → as janelas só fecham no **EOF** e os agregados
  ficam **exatos** (late_events vazio, que é o correto: OOO ≤15s está na tolerância).
  Em **produção/live**, `ALLOWED_LATENESS_SECONDS` (~20s) dá near-RT (p95<30s) e
  eventos mais atrasados que o wait vão para o side output `late_events` (re-emissão).
  Os dois modos são a mesma pipeline, só muda o parâmetro de espera do watermark.
- **Idempotência:** Bronze append-only (replay por offset 0 → mesmas partições); Gold
  por overwrite determinístico de partição. **Comprovado:** reprocessar a Bronze gera
  Gold com hash de conteúdo idêntico (a menos de timestamps de execução, que não entram
  nas tabelas).

### Por que duas camadas (Silver streaming × Gold batch)?

- **Silver (near-real-time):** otimizada para **latência** (p95 < 30s). Serve a sala de
  controle (QoE por CDN/min, CCV) enquanto o jogo acontece. Aceita aproximações:
  janelas que fecham por watermark, dedup com estado limitado, sessões que podem ser
  emitidas antes de terminar.
- **Gold (batch, fonte da verdade):** otimizada para **correção e auditabilidade**.
  Reprocessa o dia inteiro da Bronze, com dedup global e só sessões fechadas. É a base
  para finanças/relatórios e para reprocessar histórico quando a lógica muda.

**Quando vão divergir (em produção/live):**
1. **Dados atrasados:** eventos além do `allowed_lateness` viram `late_events` na Silver,
   mas entram normalmente na Gold (que vê tudo). 
2. **Escopo do dedup:** a Silver deduplica por janela/estado; a Gold é global → captura
   duplicatas separadas por muito tempo.
3. **Sessões abertas:** no corte do dia, a Silver pode ter emitido sessão parcial; a Gold
   só conta a sessão fechada.
4. **Correções de lógica/backfill:** a Gold é recomputável; a Silver é um fluxo contínuo.

**Por que aqui elas batem 100%:** neste exercício rodamos um **replay bounded** com
`watermark_wait` grande (a Silver processa tudo até o EOF, sem descartes) e o mesmo
critério de sessão/dedup ⇒ convergência exata. É o cenário ideal de reconciliação; a
divergência real só apareceria em operação contínua pelos motivos acima.

**Como reconciliar:** a Gold é a referência. Comparamos linha a linha por chave
(`session_id`, `window_start`+dims) e medimos o gap (contagem, soma de |diff|, métricas
por CDN). Em produção isso vira um **check diário** (ver F5): se o gap Silver↔Gold passar
de um limiar, alerta — sinaliza late data excessivo, bug de janela ou clock skew.
- **Custo (24/7):** gargalo dominante = **volume de `player_events`** (~525k eventos /
  2k sessões no default; escala linear com CCV). Em 8M CCV: broker (partições + retenção
  24h) e Silver (stateful dedup + windowing por sessão) dominiam custo de compute; Gold
  roda 1×/dia (batch barato em DuckDB→BigQuery/Spark em prod). Parquet no lake é barato;
  o dashboard/query é leve (DuckDB embarcado). **Primeira alavanca de escala:** particionar
  broker por `session_id`, autoscaling do consumer Silver, e Gold incremental por `event_date`.
- **LGPD:** `user_id` chega **já anonimizado** (hash) do gerador — tratamos como
  pseudônimo. Em produção: chave de re-identificação viveria em **vault separado**
  (HSM/KMS), fora do lake; pipeline só vê o hash. Retenção: Bronze 90d, Gold agregado
  sem `user_id` nas tabelas de serving (hoje mantemos para QoE por sessão — em prod
  agregaria ou tokenizaria). Direito ao esquecimento = purge por `user_id` na Bronze
  + reprocessamento Gold.
- **Recuperação:** broker down 30 min → ver `RUNBOOK.md`. Resumo: restaurar Redpanda,
  replay `make bronze` (offset 0, idempotente), reprocessar Silver/Gold. Late events
  acumulados entram na Gold; Silver live os roteia para `late_events`.

## 5. Escopo: o que decidimos NÃO fazer (por enquanto)

### Contratos de streaming apenas para os streams de telemetria

A F1 pede contrato dos "três streams principais". Interpretamos os **streams de
telemetria em tempo real** como **dois**: `player_events` (Stream A) e
`scte35_markers` (Stream B) — são eles que fluem pelo broker e alimentam a Silver.

- **`content_metadata` (Dataset C)** é tratado como **dado de referência / dimensão
  (SCD)**, não como stream. Ele muda raramente e é consumido no **join da Gold (F3)**.
  Decisão: carregá-lo **direto do `raw` na Gold** (DuckDB lê o JSONL), sem tópico nem
  camada de streaming. **Implementado:** `gold_qoe_sessions` é enriquecida com gênero,
  premium e política de ad pod. Um contrato versionado dele (SCD Tipo 2) é extensão
  natural, mas fora do caminho crítico do slice.
- **`ad_decisions` (Dataset D)** é opcional no desafio; **implementado** na reconciliação
  comercial da Gold (`gold_ad_impact`), via join por `marker_id` + janela temporal
  (sessões concorrentes na quebra). A ponte é o `marker_id` porque o `user_id_anon` do
  ad server não casa com o `user_id` do player.

**Trade-off assumido:** priorizamos profundidade no caminho de telemetria
(contrato + evolução + producer + Bronze validados) em vez de cobrir formalmente
o catálogo. Se o avaliador considerar `content_metadata` um "stream", o custo de
adicionar o contrato é baixo (o loader e o schema já são triviais).

## 6. Se eu tivesse mais 2 semanas

Priorizaria transformar o slice em **produto de plataforma reutilizável**:

1. **Contratos Avro + CI gate** — migrar `player_events` para Avro no Registry (checker
   BACKWARD mais rigoroso que JSON Schema) + teste de compat no PR.
2. **Gold incremental** — particionar por `event_date` com merge idempotente (Iceberg/Delta)
   em vez de overwrite full; habilita reprocessamento de janela sem reescrever o dia.
3. **Lineage + OpenLineage** — emitir eventos de lineage Bronze→Silver→Gold; Marquez local.
4. **Observabilidade produção** — checks runtime exportados para Prometheus; alertas
   Grafana a partir dos SLOs em `OBSERVABILITY/slos.yaml`.
5. **Modo live da Silver** — `WATERMARK_WAIT_SECONDS` baixo + side output `late_events`
   com re-emissão automática; dashboard consumindo Silver (near-RT) com fallback Gold.
6. **Testes de carga** — simular 8M CCV com `k6`/gerador escalado; perfilar gargalo real
   do Bytewax e dimensionar particionamento do broker.
7. **`make demo` em CI** — GitHub Actions com Redpanda service container + smoke tests.

---

### Stack final (resumo)

| Camada | Escolha |
|---|---|
| Broker | Redpanda (+ Schema Registry) |
| Contrato | JSON Schema (draft-07), compat BACKWARD |
| Streaming (Silver) | Bytewax (Python) |
| Lake | Parquet puro, particionado |
| Batch (Gold) / Query | DuckDB |
| Serving (dashboard) | Streamlit + Altair sobre DuckDB |
| Orquestração local | Makefile + docker compose |
