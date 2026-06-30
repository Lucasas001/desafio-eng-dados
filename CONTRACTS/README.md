# CONTRACTS — contratos de dados versionados

Contratos dos streams de entrada, em **JSON Schema (draft-07)**. São a fronteira
de governança entre produtores e consumidores: definem formato, validação e a
política de evolução. (Ver ADR-005 no `DESIGN.md`.)

## Por que JSON Schema (e não Avro/Protobuf)?

- A origem já chega em JSON Lines; JSON Schema valida o payload sem etapa de
  (de)serialização binária — menos atrito para um slice local.
- Legível por humano e versionável em PR (diff de schema claro).
- O Schema Registry do Redpanda suporta o tipo `JSON` com checagem de
  compatibilidade nativa, então não perdemos o gate de governança.

Trade-off assumido: Avro/Protobuf seriam mais compactos no wire. Para 8M CCV em
produção, migraríamos os `player_events` para Avro + Schema Registry.

## Arquivos e subjects

O subject segue a `TopicNameStrategy` (`<tópico>-value`), padrão de mercado.

| Arquivo | Subject (Registry) | Descrição |
|---|---|---|
| `player_event.v1.json` | `player_events-value` (v1) | Baseline do Stream A. |
| `player_event.v2.json` | `player_events-value` (v2) | Adiciona `network_type` + `schema_version`. |
| `scte35_marker.json` | `scte35_markers-value` (v1) | Stream B (SCTE-35). |

## Modelagem: núcleo estrito + evolução tolerante

- **Núcleo obrigatório** (identidade e roteamento): `event_id`, `session_id`,
  `user_id`, `timestamp`, `event_type`, `content_id`, `cdn`. Sem esses campos, o
  evento é inútil para o pipeline → falham na validação.
- **Telemetria opcional/nullable**: `bitrate_kbps`, `buffer_length_ms`,
  `playhead_position_s`, `error_code` (este último é `string | null` — só
  preenchido em `event_type=error`).
- **Modelo aberto** (`additionalProperties: true`): permite que um evento **v2**
  (com `network_type`) valide também contra o schema **v1**. Isso é o que torna a
  convivência com a anomalia de schema (~0.5% em v2) suave e a evolução BACKWARD trivial.

## Política de compatibilidade: BACKWARD

O Registry é configurado em **BACKWARD** (global). Significa:

> Uma nova versão do schema consegue **ler dados escritos com a versão anterior**.

Consequência prática na evolução v1 → v2 (campo `network_type`):

- O campo novo é **opcional** e tem **default** (`network_type = "unknown"`,
  `schema_version = "v1"`). Um consumidor que adotou v2 lê eventos v1 sem quebrar.
- **Ordem de rollout obrigatória:** atualizar **consumidores antes** dos produtores.
  BACKWARD garante "novo lê velho", não "velho lê novo".

### O que o Registry de fato rejeita (verificado empiricamente)

Testamos o endpoint `/compatibility` do Redpanda contra a v2 registrada. Resultado real:

| Mudança | `is_compatible` |
|---|---|
| Adicionar campo **opcional** (`network_type`) | `true` (aceita) |
| Tornar `network_type` **obrigatório** | `true` (aceita) ⚠️ |
| **Apertar tipo** (`event_id` string→integer) | `false` (rejeita) |
| **Fechar o modelo** (`additionalProperties: false`) | `false` (rejeita) |

**Limitação importante:** o checker de **JSON Schema** do Registry é menos rígido
que o de **Avro**. Ele pega aperto de tipo e fechamento de modelo, mas **não**
detecta "adicionar campo obrigatório" quando o modelo é aberto
(`additionalProperties: true`). Ou seja, o gate de compat existe e funciona para os
casos mais perigosos, mas **não substitui** um teste de contrato próprio no CI.
Em produção com garantias estritas, isso é um argumento a favor de **Avro** (ver
ADR-005 no `DESIGN.md`) ou de complementar o Registry com um teste de contrato.

## Como inspecionar / validar

```bash
# Listar subjects registrados
curl -s http://localhost:18081/subjects

# Versões de um subject
curl -s http://localhost:18081/subjects/player_events-value/versions

# Schema de uma versão
curl -s http://localhost:18081/subjects/player_events-value/versions/1

# Política de compatibilidade efetiva
curl -s http://localhost:18081/config
```

Também visível na UI do Console (`http://localhost:8080` → Schema Registry).

## Evolução v1 → v2 (`network_type`)

Guia completo end-to-end (contrato → streaming → Gold → dashboard): **`SCHEMA_EVOLUTION.md`**.

Validação: `make evolution` + `make test`.
