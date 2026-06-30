"""SQL da camada Gold (DuckDB), separado de `run.py` para legibilidade.

A Gold é a *fonte da verdade*: recomputa as mesmas métricas da Silver, mas a
partir da Bronze completa do dia, com regras mais rigorosas:

  - Dedup GLOBAL por event_id (não por janela, como na Silver).
  - Sessões FECHADAS apenas (a Silver pode emitir sessões ainda "abertas").
  - Junção com dados de referência `content_metadata` e `ad_decisions`.

Tudo é set-based e determinístico → reprocessar a Bronze produz a Gold idêntica
(idempotência), a menos de timestamps de execução (que não entram nas tabelas).
"""
from __future__ import annotations

# Eventos cujo bitrate reflete playback real (igual ao PLAYBACK_EVENTS da Silver).
_PLAYBACK = "('video_start','heartbeat','bitrate_switch','buffer_end')"

# --- Tabelas-fonte ---------------------------------------------------------

# events: payload cru da Bronze -> colunas tipadas + DEDUP GLOBAL por event_id.
# A Bronze guarda o JSON exatamente como chegou (com ~1% de duplicatas e os
# eventos v2). Aqui aplicamos schema-on-read e ficamos com 1 linha por event_id.
EVENTS = """
CREATE OR REPLACE TABLE events AS
WITH parsed AS (
  SELECT
    json_extract_string(payload,'$.event_id')    AS event_id,
    json_extract_string(payload,'$.session_id')  AS session_id,
    json_extract_string(payload,'$.user_id')     AS user_id,
    json_extract_string(payload,'$.content_id')  AS content_id,
    json_extract_string(payload,'$.event_type')  AS event_type,
    CAST(json_extract_string(payload,'$.timestamp') AS TIMESTAMP) AS event_ts,
    json_extract_string(payload,'$.cdn')          AS cdn,
    json_extract_string(payload,'$.geo.region')   AS region,
    json_extract_string(payload,'$.geo.state')    AS state,
    json_extract_string(payload,'$.device.type')  AS device_type,
    TRY_CAST(json_extract_string(payload,'$.bitrate_kbps') AS BIGINT) AS bitrate_kbps,
    COALESCE(json_extract_string(payload,'$.schema_version'),'v1') AS schema_version,
    json_extract_string(payload,'$.network_type') AS network_type
  FROM read_parquet($bronze_player_glob)
)
SELECT * EXCLUDE (rn) FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts) AS rn
  FROM parsed
  WHERE event_id IS NOT NULL
)
WHERE rn = 1;
"""

# markers: lidos da Bronze (payload cru já ingerido), fiéis ao stream SCTE-35.
MARKERS = """
CREATE OR REPLACE TABLE markers AS
SELECT
  json_extract_string(payload,'$.marker_id')               AS marker_id,
  TRY_CAST(json_extract_string(payload,'$.event_id_scte') AS BIGINT) AS event_id_scte,
  json_extract_string(payload,'$.break_type')              AS break_type,
  CAST(json_extract_string(payload,'$.wallclock') AS TIMESTAMP)      AS wallclock_ts,
  TRY_CAST(json_extract_string(payload,'$.duration_s') AS BIGINT)    AS duration_s
FROM read_parquet($bronze_scte_glob);
"""

# Dados de referência (não passam pelo Kafka): catálogo e decisões de anúncio.
CONTENT = "CREATE OR REPLACE TABLE content AS SELECT * FROM read_json_auto($content_path);"
ADS = "CREATE OR REPLACE TABLE ads AS SELECT * FROM read_json_auto($ads_path);"

# --- Agregados por minuto (espelham a Silver, mas sobre a Bronze completa) --

GOLD_CCV_MINUTE = """
CREATE OR REPLACE TABLE gold_ccv_minute AS
SELECT
  time_bucket(INTERVAL '60 seconds', event_ts) AS window_start,
  region, device_type, cdn,
  count(DISTINCT session_id)                    AS ccv
FROM events
GROUP BY 1,2,3,4;
"""

GOLD_QOE_CDN_MINUTE = f"""
CREATE OR REPLACE TABLE gold_qoe_cdn_minute AS
SELECT
  time_bucket(INTERVAL '60 seconds', event_ts)                 AS window_start,
  cdn,
  count(*)                                                     AS events,
  count(*) FILTER (WHERE event_type='heartbeat')               AS heartbeats,
  count(*) FILTER (WHERE event_type='buffer_start')            AS buffer_starts,
  count(*) FILTER (WHERE event_type='error')                   AS errors,
  count(DISTINCT session_id)                                   AS sessions,
  round(coalesce(count(*) FILTER (WHERE event_type='buffer_start')::DOUBLE
        / nullif(count(*) FILTER (WHERE event_type='heartbeat'),0), 0), 6) AS rebuffer_event_rate,
  round(coalesce(count(*) FILTER (WHERE event_type='error')::DOUBLE
        / nullif(count(*),0), 0), 6)                           AS error_rate,
  round(coalesce(avg(bitrate_kbps) FILTER
        (WHERE event_type IN {_PLAYBACK} AND bitrate_kbps>0), 0), 1) AS avg_bitrate_kbps
FROM events
GROUP BY 1,2;
"""

# --- QoE por sessão (a fonte da verdade) -----------------------------------
# Recomputa a sessionização com regras rígidas e enriquece com content + SCTE.
# Difere da Silver em: (1) dedup global; (2) só sessões FECHADAS; (3) join com
# o catálogo de conteúdo. A lógica de QoE (startup, rebuffer, ratio) é a mesma.
GOLD_QOE_SESSIONS = f"""
CREATE OR REPLACE TABLE gold_qoe_sessions AS
WITH agg AS (
  SELECT
    session_id,
    arg_min(user_id, event_ts)     AS user_id,
    arg_min(content_id, event_ts)  AS content_id,
    arg_min(region, event_ts)      AS region,
    arg_min(state, event_ts)       AS state,
    arg_min(device_type, event_ts) AS device_type,
    arg_min(cdn, event_ts)         AS cdn,
    max(schema_version)            AS schema_version,  -- 'v2' > 'v1'
    max(network_type)              AS network_type,
    min(event_ts)                  AS first_ts,
    max(event_ts)                  AS last_ts,
    count(*)                       AS n_events,
    count(*) FILTER (WHERE event_type='heartbeat') AS heartbeats,
    bool_or(event_type='video_start')              AS started,
    bool_or(event_type='video_end')                AS completed,
    count(*) FILTER (WHERE event_type='error')     AS error_count,
    min(event_ts) FILTER (WHERE event_type='video_start') AS video_start_ts,
    min(event_ts) FILTER (WHERE event_type='heartbeat')   AS first_heartbeat_ts,
    avg(bitrate_kbps) FILTER (WHERE event_type IN {_PLAYBACK} AND bitrate_kbps>0) AS avg_bitrate
  FROM events
  GROUP BY session_id
),
-- Pareamento buffer_start -> buffer_end por sessão (mesmo critério da Silver:
-- cada buffer_end fecha o buffer_start imediatamente anterior).
buffer_evts AS (
  SELECT session_id, event_type, event_ts,
         LAG(event_type) OVER w AS prev_type,
         LAG(event_ts)   OVER w AS prev_ts
  FROM events
  WHERE event_type IN ('buffer_start','buffer_end')
  WINDOW w AS (PARTITION BY session_id ORDER BY event_ts)
),
rebuf AS (
  SELECT session_id,
    sum(epoch_ms(event_ts) - epoch_ms(prev_ts)) AS rebuffer_ms,
    count(*)                                     AS rebuffer_count
  FROM buffer_evts
  WHERE event_type='buffer_end' AND prev_type='buffer_start'
    AND epoch_ms(event_ts) - epoch_ms(prev_ts) >= 0
  GROUP BY session_id
),
-- Janela temporal: quebra comercial SCTE-35 que se sobrepõe à sessão.
scte AS (
  SELECT marker_id, event_id_scte, wallclock_ts AS mstart,
         wallclock_ts + to_seconds(coalesce(duration_s,0)) AS mend
  FROM markers WHERE break_type='commercial'
),
metrics AS (
  SELECT
    a.*,
    coalesce(r.rebuffer_ms, 0.0)    AS rebuffer_ms,
    coalesce(r.rebuffer_count, 0)   AS rebuffer_count,
    greatest(0, epoch_ms(a.last_ts) - epoch_ms(a.first_ts)) AS watch_ms,
    CASE WHEN a.video_start_ts IS NOT NULL AND a.first_heartbeat_ts IS NOT NULL
         THEN greatest(0, epoch_ms(a.first_heartbeat_ts) - epoch_ms(a.video_start_ts))
    END AS startup_ms
  FROM agg a LEFT JOIN rebuf r USING (session_id)
),
-- Sessões abertas vs fechadas: usamos o fim global dos dados como "agora".
bounds AS (SELECT max(last_ts) AS data_end FROM metrics),
enriched AS (
  SELECT
    m.session_id, m.user_id, m.content_id, m.region, m.state, m.device_type, m.cdn,
    m.schema_version, coalesce(m.network_type,'unknown') AS network_type,
    m.first_ts, m.last_ts,
    CAST(m.watch_ms AS DOUBLE)        AS watch_ms,
    m.n_events, m.heartbeats, m.started, m.completed,
    (m.started AND NOT (m.heartbeats > 0 OR m.completed)) AS exit_before_video_start,
    CAST(m.startup_ms AS DOUBLE)      AS startup_ms,
    CAST(m.rebuffer_ms AS DOUBLE)     AS rebuffer_ms,
    m.rebuffer_count,
    round(CASE WHEN m.watch_ms > 0 THEN least(1.0, m.rebuffer_ms / m.watch_ms) ELSE 0.0 END, 6) AS rebuffering_ratio,
    round(coalesce(m.avg_bitrate, 0.0), 1) AS avg_bitrate_kbps,
    m.error_count,
    (m.error_count > 0 AND NOT m.completed) AS ended_with_error,
    -- regra de "sessão fechada": terminou (video_end), errou, ou ficou inativa
    -- por mais que o session_gap antes do fim dos dados.
    (m.completed OR m.error_count > 0
       OR epoch(b.data_end) - epoch(m.last_ts) > $session_gap) AS is_closed,
    -- enriquecimento de catálogo (referência)
    c.title       AS content_title,
    c.genre       AS content_genre,
    c.is_premium  AS content_is_premium,
    c.ad_pod_policy AS content_ad_pod_policy
  FROM metrics m
  CROSS JOIN bounds b
  LEFT JOIN content c ON c.content_id = m.content_id
),
-- escolhe a quebra comercial que contém o último evento; senão a mais recente.
sess_break AS (
  SELECT session_id, marker_id AS ad_break_marker_id, event_id_scte AS ad_break_event_id_scte,
         n_overlap AS ad_breaks_overlapping
  FROM (
    SELECT e.session_id, sc.marker_id, sc.event_id_scte,
      count(*) OVER (PARTITION BY e.session_id) AS n_overlap,
      ROW_NUMBER() OVER (PARTITION BY e.session_id
        ORDER BY (sc.mstart <= e.last_ts AND e.last_ts <= sc.mend) DESC, sc.mstart) AS rn
    FROM enriched e JOIN scte sc
      ON e.first_ts <= sc.mend AND sc.mstart <= e.last_ts
  ) WHERE rn = 1
)
SELECT
  e.* EXCLUDE (is_closed),
  (sb.session_id IS NOT NULL)               AS in_ad_break,
  sb.ad_break_marker_id,
  sb.ad_break_event_id_scte,
  coalesce(sb.ad_breaks_overlapping, 0)     AS ad_breaks_overlapping
FROM enriched e
LEFT JOIN sess_break sb USING (session_id)
WHERE e.is_closed;            -- só a verdade: sessões fechadas
"""

# --- Impacto comercial por marker SCTE-35 (reconciliação com ad_decisions) --
# user_id_anon das ad_decisions NÃO casa com user_id dos eventos; a ponte é o
# marker_id + janela temporal (sessões ativas durante a quebra). Receita por
# impressão = price_cpm_brl / 1000 (CPM = custo por mil impressões).
GOLD_AD_IMPACT = """
CREATE OR REPLACE TABLE gold_ad_impact AS
WITH ad_agg AS (
  SELECT marker_id,
    count(*)                          AS impressions,
    count(DISTINCT advertiser_id)     AS advertisers,
    count(DISTINCT creative_id)       AS creatives,
    round(sum(price_cpm_brl) / 1000.0, 4) AS revenue_brl
  FROM ads
  GROUP BY marker_id
),
brk AS (
  SELECT marker_id, event_id_scte, break_type, wallclock_ts,
         coalesce(duration_s,0) AS duration_s,
         wallclock_ts AS mstart,
         wallclock_ts + to_seconds(coalesce(duration_s,0)) AS mend
  FROM markers WHERE break_type='commercial'
)
SELECT
  b.marker_id, b.event_id_scte, b.break_type, b.wallclock_ts, b.duration_s,
  coalesce(a.impressions, 0)  AS impressions,
  coalesce(a.advertisers, 0)  AS advertisers,
  coalesce(a.creatives, 0)    AS creatives,
  coalesce(a.revenue_brl, 0.0) AS revenue_brl,
  (SELECT count(DISTINCT s.session_id) FROM gold_qoe_sessions s
     WHERE s.first_ts <= b.mend AND b.mstart <= s.last_ts) AS concurrent_sessions
FROM brk b
LEFT JOIN ad_agg a USING (marker_id);
"""
