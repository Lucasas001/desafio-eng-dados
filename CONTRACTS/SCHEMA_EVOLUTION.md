# Schema evolution end-to-end — `network_type` (F6)

Este documento descreve como o campo **`network_type`** evolui da v1 para a v2
do contrato `player_events`, atravessa todo o pipeline e chega ao dashboard —
**sem quebrar consumidores que ainda só conhecem v1**.

## Resumo da mudança

| Aspecto | v1 | v2 |
|---|---|---|
| Campos novos | — | `schema_version`, `network_type` |
| Obrigatoriedade | — | **Opcionais** (com default) |
| Default | `schema_version` ausente ⇒ `"v1"` | `network_type` ausente ⇒ `"unknown"` |
| Volume no gerador | ~99,5% | ~0,5% (anomalia intencional) |

## Política de compatibilidade: BACKWARD

Configurada globalmente no Schema Registry (`make schemas`):

> **BACKWARD** = um consumidor com schema **novo** consegue ler dados escritos
> com schema **antigo**.

Implicações:

- Campo novo deve ser **opcional** + ter **default** documentado.
- **Ordem de rollout:** consumidores primeiro, produtores depois.
- Consumidor v1 **não** lê eventos v2 que dependam de campos novos — mas como
  `network_type` é opcional e ignorável, pipelines v1 continuam funcionando.

### O que o Registry garante (e o que não garante)

Verificado empiricamente (ver `CONTRACTS/README.md`):

- ✅ Aceita campo opcional `network_type`
- ❌ Rejeita apertar tipo (`event_id` string→integer)
- ❌ Rejeita fechar modelo (`additionalProperties: false`)
- ⚠️ Aceita tornar campo obrigatório (limitação do checker JSON — mitigamos com testes CI)

## Fluxo camada a camada

```mermaid
flowchart LR
  subgraph contrato [Contrato]
    V1[player_event.v1.json]
    V2[player_event.v2.json]
    SR[Schema Registry BACKWARD]
  end
  subgraph ingestao [Ingestão]
    P[Producer valida v2]
    B[Bronze payload cru]
  end
  subgraph streaming [Streaming]
    S[Silver parse + default]
    RT[Runtime QC v2/network]
  end
  subgraph batch [Batch]
    G[Gold COALESCE unknown]
  end
  subgraph serving [Serving]
    D[Dashboard network_type]
  end
  V1 --> SR
  V2 --> SR
  SR --> P --> B --> S --> G --> D
  S --> RT
```

### 1. Contrato (`CONTRACTS/`)

- `player_event.v1.json` — baseline; `additionalProperties: true`.
- `player_event.v2.json` — adiciona `schema_version` e `network_type` como opcionais
  com enum e default.
- Registry: `make schemas` registra v1 depois v2 no subject `player_events-value`.

### 2. Producer (borda)

- Valida **todos** os eventos contra o schema **v2** (`maracana.common.contracts`).
- Eventos v1 (sem `network_type`) passam — campos novos são opcionais.
- Eventos inválidos → dead-letter (`data/bronze/_deadletter/`).

### 3. Bronze (imutável)

- Guarda payload JSON **cru** — v1 e v2 coexistem no mesmo Parquet.
- Schema-on-read: nenhuma coluna tipada na Bronze; drift não quebra ingestão.

### 4. Silver (streaming / Bytewax)

Em `silver/transforms.py`:

```python
rec.setdefault("schema_version", "v1")   # default do contrato
# ...
network_type = e["network_type"] if present else "unknown" at session finalize
```

- **Runtime QC** (`observability/runtime.py`): evento v2 sem `network_type` → violação.
- Output `qoe_sessions` inclui colunas `schema_version` e `network_type`.

### 5. Gold (batch / DuckDB)

Em `gold/sql.py`:

```sql
COALESCE(json_extract_string(payload,'$.schema_version'),'v1') AS schema_version
coalesce(m.network_type,'unknown') AS network_type
```

- Dedup global; sessões fechadas; default `"unknown"` para v1.

### 6. Dashboard (serving)

- Painel **Schema v2 · network_type**: distribuição por tipo de rede (wifi/cellular/…).
- KPI de sessões v2; consumidor v1 (KPIs legados) inalterado.

## Consumidor v1 vs v2

| Consumidor | Comportamento |
|---|---|
| **v1** | Ignora `network_type`; métricas de QoE (rebuffer, bitrate, CCV) intactas. |
| **v2** | Lê `network_type`; segmenta QoE por tipo de rede. |

Demonstração: `make evolution` simula projeção v1 (3 colunas legadas) sobre Gold.

## Checklist de rollout seguro

1. [ ] Registrar v2 no Registry (`make schemas`) — gate BACKWARD
2. [ ] Deploy Silver + Gold + Dashboard (aplicam defaults)
3. [ ] `make checks` — schema v2 rate + runtime v2/network
4. [ ] Deploy produtores v2 (apps que enviam `network_type`)
5. [ ] Monitorar `batch_schema_v2_network_type` e painel network_type
6. [ ] Rollback produtor (não consumidor) se taxa v2 explodir

## Validação automatizada

```bash
make evolution          # demo end-to-end com evidências do data lake
uv run pytest tests/    # testes de contrato + propagação
make checks             # inclui batch_schema_v2_network_type
```

## Referências

- ADR-005 e ADR-011 em `DESIGN.md`
- Runbook schema drift em `RUNBOOK.md`
- Definições de check em `OBSERVABILITY/checks.yaml`
