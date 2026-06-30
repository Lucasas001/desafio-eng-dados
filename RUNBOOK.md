# Runbooks — Operação Maracanã

Runbooks hipotéticos para incidentes comuns em produção. Adaptados ao slice local
(Redpanda + Bytewax + DuckDB + Streamlit).

---

## Incidente 1 — Broker down por 30 minutos

### Sintomas
- Producer falha com `KafkaError` / timeout ao publicar.
- Bronze consumer para de avançar offsets; lag no Redpanda Console cresce.
- Dashboard Silver fica stale (CCV congelado); alertas de freshness disparam.
- `make checks` falha em `batch_bronze_ingest_lag_p95` ou `batch_gold_session_coverage`.

### Impacto
- **Silver (near-RT):** gap de telemetria — CCV e QoE por CDN desatualizados.
- **Bronze:** eventos acumulados no broker (se producer retomou) ou perdidos (se producer também caiu).
- **Gold:** incompleta até reprocessamento; finanças/comercial não fecham o dia.
- **Comercial:** decisões de ad pod sem sessões concorrentes atualizadas.

### Diagnóstico
1. `make health` — cluster Redpanda saudável?
2. Redpanda Console → Topics → `player_events` → verificar lag por partition.
3. `docker compose logs redpanda | tail -100`
4. Verificar se Bronze consumer commitou offset antes da queda:
   `data/bronze/player_events/` — último `ingest_ts`.

### Mitigação imediata
1. `make up` — restabelecer broker (volume persiste offsets se volume Docker intacto).
2. Se producer estava down: `make produce` (replay dos JSONL — idempotente na borda
   com dedup downstream).
3. Se Bronze parou no meio: **reprocessar do offset 0** (Bronze limpa diretório e reconsome):
   ```bash
   make bronze
   make silver   # gera runtime_metrics + Silver
   make gold     # fonte da verdade
   make checks   # validar reconciliação
   ```
4. Dashboard: `make dashboard` — confirmar alerta cdn-b e CCV retomados.

### Recuperação completa
- Bronze é append-only / replay por offset → reprocessar reconstrói Silver e Gold.
- Gold idempotente: reprocessar Bronze produz Gold bit-a-bit idêntica (ver ADR-008).
- Late events acumulados durante a queda: na Silver live iriam para `late_events`;
  na Gold entram normalmente (dedup global).

### Prevenção
- Producer: `acks=all`, `enable.idempotence=true` (já configurado).
- Alertas: freshness P95, lag Kafka por partition, health check Redpanda.
- Runbook de escalação: > 15 min down → acionar plataforma + comunicar sala comercial.

---

## Incidente 2 — Schema drift detectado em produção

### Sintomas
- Producer passa a rejeitar eventos → crescimento de `data/bronze/_deadletter/`.
- Check `batch_schema_required_fields` ou `runtime_v2_missing_network_type` falha.
- Schema Registry rejeita registro de nova versão (compat BACKWARD violada).
- Consumidores antigos quebram ao ler campo obrigatório novo sem default.

### Impacto
- Perda parcial de telemetria (dead-letter) → CCV subestimado.
- Silver/Gold desatualizados para sessões afetadas.
- Dashboard mostra métricas incompletas; schema v2 rate fora do SLO.

### Diagnóstico
1. `make checks` — qual check de schema falhou?
2. Inspecionar dead-letter:
   ```bash
   head data/bronze/_deadletter/*.jsonl
   ```
3. Schema Registry (Redpanda Console → Schema Registry) — última versão registrada.
4. Comparar payload rejeitado com `CONTRACTS/player_event.v2.json`.
5. Runtime: `data/silver/_observability/runtime_metrics.json` — violações amostradas.

### Mitigação imediata
1. **Não** limpar anomalias do gerador — corrigir contrato ou consumidor.
2. Se campo novo é opcional (evolução BACKWARD correta):
   - Registrar schema v3 com campo **opcional** + default.
   - Deploy consumidores **antes** de produtores (regra BACKWARD).
   - `make schemas` — registrar nova versão.
3. Se produtor envia campo inválido: rollback do deploy do app mobile/CTV.
4. Reprocessar pipeline após correção:
   ```bash
   make produce && make bronze && make silver && make gold && make checks
   ```

### Evolução segura (exemplo `network_type` — F6)
1. Contrato v2: `network_type` opcional com default `"unknown"`.
2. Registry: compat BACKWARD global.
3. Silver/Gold: `COALESCE(network_type, 'unknown')`.
4. Dashboard: exibe coluna sem quebrar KPIs v1.
5. Validar: `batch_schema_v2_network_type` + `runtime_v2_missing_network_type`.

### Prevenção
- CI: teste de contrato + `make checks` antes de merge.
- Producer valida contra schema v2 na borda (já implementado).
- ADR-005: documentar o que o Registry JSON aceita vs rejeita.
- Runbook de escalação: drift em produção → congelar deploy produtor + rollback.

---

## Incidente 3 (bonus) — Degradação CDN não detectada

### Sintomas
- Usuários reportam buffering; dashboard **não** mostra alerta vermelho.
- `batch_distribution_cdn_b_degradation` passa mas QoE real está ruim.
- Limiar `ALERT_REBUFFER_THRESHOLD` possivelmente muito alto.

### Mitigação
1. Revisar `OBSERVABILITY/slos.yaml` e `.env` → `ALERT_REBUFFER_THRESHOLD`.
2. Confirmar burst nos minutos 60–75: gráfico rebuffer rolling no dashboard.
3. Correlacionar com `gold_ad_impact` (mid-roll de 900s × degradação cdn-b).
4. Ação operacional: rebalancear tráfego CDN via DNS/edge config (fora do slice).

---

## Contatos (hipotéticos)

| Papel | Ação |
|---|---|
| Data Platform on-call | Broker, Bronze, checks |
| Streaming on-call | Silver, watermarks, late_events |
| Analytics on-call | Gold, dashboard, comercial |
| Produto / CDN | Rebalanceamento de tráfego |
