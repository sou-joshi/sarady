-- Databricks notebook source

-- Read-only live assessment. No output catalog or schema is required.
SET TIME ZONE 'UTC';
DECLARE OR REPLACE VARIABLE ro_workspace_id STRING DEFAULT '7474655912092569';
DECLARE OR REPLACE VARIABLE ro_analysis_end DATE DEFAULT NULL;
DECLARE OR REPLACE VARIABLE ro_window_days INT DEFAULT 7;
DECLARE OR REPLACE VARIABLE ro_now TIMESTAMP DEFAULT current_timestamp();
-- Leave ro_analysis_end=NULL for the normal buffered current assessment.
-- No CREATE, INSERT, UPDATE, DELETE, MERGE or persistent view is executed.


-- COMMAND ----------

WITH
m_context_initial AS (
SELECT
  'default' AS policy_id,
  session.ro_workspace_id AS workspace_id,
  session.ro_analysis_end AS analysis_end_override,
  120 AS history_days,
  session.ro_window_days AS window_days,
  25.0 AS min_cost_delta_usd,
  30.0 AS min_cost_change_pct,
  1000.0 AS min_free_usage_delta,
  3600.0 AS min_effort_delta_seconds,
  8 AS min_runtime_history,
  6 AS min_daily_history,
  2 AS billing_buffer_days,
  120 AS operational_buffer_minutes,
  24 AS operational_window_hours,
  1 AS schema_version,
  COALESCE(session.ro_analysis_end, DATE_ADD(CAST(session.ro_now AS DATE), 2 * -1)) AS analysis_end,
  CASE
    WHEN NOT session.ro_analysis_end IS NULL
    THEN CAST(session.ro_analysis_end AS TIMESTAMP)
    ELSE DATE_ADD(MINUTE, -120, session.ro_now)
  END AS operational_end,
  CASE
    WHEN NOT session.ro_analysis_end IS NULL
    THEN CAST(DATE_ADD(session.ro_analysis_end, session.ro_window_days * -1) AS TIMESTAMP)
    ELSE DATE_ADD(HOUR, -24, DATE_ADD(MINUTE, -120, session.ro_now))
  END AS operational_start
),
m_billing(account_id,record_id,workspace_id,usage_date,sku_name,cloud,usage_unit,product,usage_start_time,usage_end_time,quantity,record_type,ingestion_date,job_id,job_run_id,job_name,warehouse_id,cluster_id,principal_name,agent_id) AS (
SELECT
  u.account_id,
  u.record_id,
  u.workspace_id,
  u.usage_date,
  u.sku_name,
  u.cloud,
  u.usage_unit,
  u.billing_origin_product,
  u.usage_start_time,
  u.usage_end_time,
  CAST(u.usage_quantity AS DOUBLE),
  u.record_type,
  u.ingestion_date,
  GET_JSON_OBJECT(TO_JSON(u.usage_metadata), '$.job_id'),
  GET_JSON_OBJECT(TO_JSON(u.usage_metadata), '$.job_run_id'),
  GET_JSON_OBJECT(TO_JSON(u.usage_metadata), '$.job_name'),
  GET_JSON_OBJECT(TO_JSON(u.usage_metadata), '$.warehouse_id'),
  GET_JSON_OBJECT(TO_JSON(u.usage_metadata), '$.cluster_id'),
  GET_JSON_OBJECT(TO_JSON(u.identity_metadata), '$.run_as'),
  COALESCE(
    GET_JSON_OBJECT(TO_JSON(u.usage_metadata), '$.agent_id'),
    GET_JSON_OBJECT(TO_JSON(u.usage_metadata), '$.genie_space_id')
  )
FROM system.billing.usage AS u
JOIN m_context_initial AS c
  ON u.workspace_id = c.workspace_id
WHERE
  u.cloud = 'AWS'
  AND u.usage_date >= DATE_ADD(c.analysis_end, c.history_days * -1)
  AND u.usage_date < c.analysis_end
),
m_context AS (
SELECT
  c.*,
  b.billing_observed_from
FROM m_context_initial AS c
CROSS JOIN (
  SELECT
    MIN(usage_date) AS billing_observed_from
  FROM m_billing
) AS b
),
m_prices(account_id,sku_name,cloud,usage_unit,currency_code,price_start_time,price_end_time,usd_rate) AS (
SELECT
  p.account_id,
  p.sku_name,
  p.cloud,
  p.usage_unit,
  p.currency_code,
  p.price_start_time,
  p.price_end_time,
  CAST(p.pricing.effective_list.default AS DOUBLE)
FROM system.billing.list_prices AS p
CROSS JOIN m_context AS c
WHERE
  p.currency_code = 'USD'
  AND p.cloud = 'AWS'
  AND p.price_start_time < CAST(c.analysis_end AS TIMESTAMP)
  AND (
    p.price_end_time IS NULL
    OR p.price_end_time >= CAST(DATE_ADD(c.analysis_end, c.history_days * -1) AS TIMESTAMP)
  )
  AND EXISTS(
    SELECT
      1
    FROM m_billing AS b
    WHERE
      b.account_id = p.account_id
      AND b.sku_name = p.sku_name
      AND b.usage_unit = p.usage_unit
      AND b.sku_name <> 'GENIE_FREE_USAGE'
  )
),
m_priced_pieces AS (
WITH m_priced_pieces__raw AS (
  SELECT
    *,
    TIMESTAMPDIFF(MICROSECOND, usage_start_time, usage_end_time) AS duration_us
  FROM m_billing
), m_priced_pieces__pieces AS (
  SELECT
    b.*,
    CASE WHEN b.sku_name = 'GENIE_FREE_USAGE' THEN 0.0 ELSE p.usd_rate END AS usd_rate,
    CASE
      WHEN b.duration_us = 0
      THEN 1.0
      ELSE GREATEST(
        0,
        TIMESTAMPDIFF(
          MICROSECOND,
          GREATEST(b.usage_start_time, COALESCE(p.price_start_time, b.usage_start_time)),
          LEAST(b.usage_end_time, COALESCE(p.price_end_time, b.usage_end_time))
        )
      ) / CAST(b.duration_us AS DOUBLE)
    END AS price_fraction
  FROM m_priced_pieces__raw AS b
  LEFT JOIN m_prices AS p
    ON b.sku_name <> 'GENIE_FREE_USAGE'
    AND b.account_id = p.account_id
    AND b.cloud = p.cloud
    AND b.sku_name = p.sku_name
    AND b.usage_unit = p.usage_unit
    AND (
      (
        b.duration_us > 0
        AND p.price_start_time < b.usage_end_time
        AND (
          p.price_end_time IS NULL OR p.price_end_time > b.usage_start_time
        )
      )
      OR (
        b.duration_us = 0
        AND p.price_start_time <= b.usage_start_time
        AND (
          p.price_end_time IS NULL OR p.price_end_time > b.usage_start_time
        )
      )
    )
)
SELECT
  *,
  quantity * price_fraction AS allocated_quantity,
  quantity * price_fraction * usd_rate AS list_usd
FROM m_priced_pieces__pieces
),
m_cost(workspace_id,usage_date,record_id,product,sku_name,usage_unit,resource_type,resource_id,resource_name,job_id,job_run_id,warehouse_id,quantity,list_usd,price_fraction,record_type) AS (
SELECT
  workspace_id,
  usage_date,
  record_id,
  product,
  sku_name,
  usage_unit,
  CASE
    WHEN product = 'JOBS' AND NOT job_id IS NULL
    THEN 'JOB'
    WHEN NOT warehouse_id IS NULL
    THEN 'WAREHOUSE'
    WHEN product = 'GENIE'
    THEN 'GENIE'
    ELSE 'PRODUCT_RESOURCE'
  END AS resource_type,
  CASE
    WHEN product = 'JOBS' AND NOT job_id IS NULL
    THEN job_id
    WHEN NOT warehouse_id IS NULL
    THEN warehouse_id
    WHEN product = 'GENIE'
    THEN COALESCE(agent_id, principal_name, 'UNATTRIBUTED')
    ELSE COALESCE(cluster_id, job_id, 'UNATTRIBUTED')
  END AS resource_id,
  CASE
    WHEN product = 'JOBS' AND NOT job_id IS NULL
    THEN COALESCE(job_name, job_id)
    WHEN NOT warehouse_id IS NULL
    THEN warehouse_id
    WHEN product = 'GENIE'
    THEN COALESCE(agent_id, principal_name, 'Unattributed Genie usage')
    ELSE COALESCE(cluster_id, product)
  END,
  job_id,
  job_run_id,
  warehouse_id,
  allocated_quantity,
  list_usd,
  price_fraction,
  record_type
FROM m_priced_pieces
),
m_job_names AS (
SELECT
  workspace_id,
  job_id,
  name,
  change_time,
  delete_time
FROM system.lakeflow.jobs
WHERE
  workspace_id = (
    SELECT
      workspace_id
    FROM m_context
  )
QUALIFY
  ROW_NUMBER() OVER (PARTITION BY workspace_id, job_id ORDER BY change_time DESC) = 1
),
m_runs(workspace_id,job_id,run_id,job_name,started_at,ended_at,active_seconds,result_state,trigger_type,terminal_events,regime) AS (
WITH m_runs__parameter_source AS (
  SELECT
    r.*,
    TO_JSON(r.job_parameters) AS parameter_json
  FROM system.lakeflow.job_run_timeline AS r
  CROSS JOIN m_context AS c
  WHERE
    r.workspace_id = c.workspace_id
    AND r.period_start_time >= CAST(DATE_ADD(c.analysis_end, c.history_days * -1) AS TIMESTAMP)
    AND r.period_end_time <= c.operational_end
), m_runs__parameter_entries AS (
  SELECT
    r.*,
    GET_JSON_OBJECT(parameter_json, '$.force_full_refresh') AS refresh_entry,
    GET_JSON_OBJECT(parameter_json, '$.force_full_refresh.value') AS refresh_value,
    GET_JSON_OBJECT(parameter_json, '$.include_tables') AS include_entry,
    GET_JSON_OBJECT(parameter_json, '$.include_tables.value') AS include_value,
    GET_JSON_OBJECT(parameter_json, '$.skip_tables') AS skip_entry,
    GET_JSON_OBJECT(parameter_json, '$.skip_tables.value') AS skip_value
  FROM m_runs__parameter_source AS r
), m_runs__parameter_scalars AS (
  SELECT
    r.*,
    CASE
      WHEN NOT refresh_value IS NULL AND NOT LEFT(LTRIM(refresh_value), 1) IN ('{', '[')
      THEN LOWER(TRIM(refresh_value))
      WHEN refresh_value IS NULL
      AND NOT refresh_entry IS NULL
      AND NOT LEFT(LTRIM(refresh_entry), 1) IN ('{', '[')
      THEN LOWER(TRIM(refresh_entry))
    END AS scope_refresh,
    CASE
      WHEN NOT include_value IS NULL AND NOT LEFT(LTRIM(include_value), 1) IN ('{', '[')
      THEN include_value
      WHEN include_value IS NULL
      AND NOT include_entry IS NULL
      AND NOT LEFT(LTRIM(include_entry), 1) IN ('{', '[')
      THEN include_entry
    END AS scope_include,
    CASE
      WHEN NOT skip_value IS NULL AND NOT LEFT(LTRIM(skip_value), 1) IN ('{', '[')
      THEN skip_value
      WHEN skip_value IS NULL
      AND NOT skip_entry IS NULL
      AND NOT LEFT(LTRIM(skip_entry), 1) IN ('{', '[')
      THEN skip_entry
    END AS scope_skip
  FROM m_runs__parameter_entries AS r
), m_runs__scoped AS (
  SELECT
    r.*,
    CASE
      WHEN (
        NOT scope_refresh IS NULL OR NOT scope_include IS NULL OR NOT scope_skip IS NULL
      )
      AND (
        refresh_entry IS NULL OR NOT scope_refresh IS NULL
      )
      AND (
        include_entry IS NULL OR NOT scope_include IS NULL
      )
      AND (
        skip_entry IS NULL OR NOT scope_skip IS NULL
      )
      THEN TO_JSON(
        STRUCT(
          scope_refresh AS force_full_refresh,
          scope_include AS include_tables,
          scope_skip AS skip_tables
        )
      )
    END AS scope_payload
  FROM m_runs__parameter_scalars AS r
), m_runs__grouped AS (
  SELECT
    r.workspace_id,
    r.job_id,
    r.run_id,
    MIN(r.period_start_time) AS started_at,
    MAX(r.period_end_time) AS ended_at,
    SUM(TIMESTAMPDIFF(MICROSECOND, r.period_start_time, r.period_end_time)) / 1000000.0 AS active_seconds,
    MAX_BY(r.result_state, CASE WHEN NOT r.result_state IS NULL THEN r.period_end_time END) AS result_state,
    MAX(r.trigger_type) AS trigger_type,
    COUNT_IF(NOT r.result_state IS NULL) AS terminal_events,
    CASE
      WHEN COUNT(r.scope_payload) = COUNT(*) AND COUNT(DISTINCT r.scope_payload) = 1
      THEN CONCAT('SCOPE_V2:', SHA2(MIN(r.scope_payload), 256))
      ELSE CONCAT('UNVERIFIED_SCOPE_V2:', r.run_id)
    END AS scope_fingerprint
  FROM m_runs__scoped AS r
  GROUP BY
    r.workspace_id,
    r.job_id,
    r.run_id
  HAVING
    terminal_events > 0
), m_runs__contextual AS (
  SELECT
    r.*,
    j.change_time AS job_metadata_version,
    ROW_NUMBER() OVER (PARTITION BY r.workspace_id, r.job_id, r.run_id ORDER BY j.change_time DESC) AS rn
  FROM m_runs__grouped AS r
  LEFT JOIN system.lakeflow.jobs AS j
    ON r.workspace_id = j.workspace_id
    AND r.job_id = j.job_id
    AND j.change_time <= r.started_at
)
SELECT
  r.workspace_id,
  r.job_id,
  r.run_id,
  COALESCE(n.name, r.job_id),
  r.started_at,
  r.ended_at,
  r.active_seconds,
  r.result_state,
  r.trigger_type,
  r.terminal_events,
  CONCAT(
    r.scope_fingerprint,
    '/',
    COALESCE(CAST(r.job_metadata_version AS STRING), 'UNVERIFIED_METADATA')
  )
FROM m_runs__contextual AS r
LEFT JOIN m_job_names AS n
  ON r.workspace_id = n.workspace_id AND r.job_id = n.job_id
CROSS JOIN m_context AS c
WHERE
  r.rn = 1
  AND r.started_at >= CAST(DATE_ADD(c.analysis_end, (
    c.history_days - 1
  ) * -1) AS TIMESTAMP)
),
m_tasks(workspace_id,job_id,job_run_id,run_id,task_key,job_name,started_at,ended_at,active_seconds,result_state,termination_code,terminal_events,contiguous,regime) AS (
WITH m_tasks__grouped AS (
  SELECT
    t.workspace_id,
    t.job_id,
    t.job_run_id,
    t.run_id,
    t.task_key,
    MIN(t.period_start_time) AS started_at,
    MAX(t.period_end_time) AS ended_at,
    SUM(TIMESTAMPDIFF(MICROSECOND, t.period_start_time, t.period_end_time)) / 1000000.0 AS active_seconds,
    MAX_BY(t.result_state, CASE WHEN NOT t.result_state IS NULL THEN t.period_end_time END) AS result_state,
    MAX_BY(
      t.termination_code,
      CASE WHEN NOT t.result_state IS NULL THEN t.period_end_time END
    ) AS termination_code,
    COUNT_IF(NOT t.result_state IS NULL) AS terminal_events,
    COUNT(*) AS slices
  FROM system.lakeflow.job_task_run_timeline AS t
  CROSS JOIN m_context AS c
  WHERE
    t.workspace_id = c.workspace_id
    AND t.period_start_time >= CAST(DATE_ADD(c.analysis_end, c.history_days * -1) AS TIMESTAMP)
    AND t.period_end_time <= c.operational_end
  GROUP BY
    t.workspace_id,
    t.job_id,
    t.job_run_id,
    t.run_id,
    t.task_key
  HAVING
    terminal_events > 0
), m_tasks__contextual AS (
  SELECT
    t.*,
    j.change_time AS task_metadata_version,
    ROW_NUMBER() OVER (PARTITION BY t.workspace_id, t.job_id, t.run_id ORDER BY j.change_time DESC) AS rn
  FROM m_tasks__grouped AS t
  LEFT JOIN system.lakeflow.job_tasks AS j
    ON t.workspace_id = j.workspace_id
    AND t.job_id = j.job_id
    AND t.task_key = j.task_key
    AND j.change_time <= t.started_at
)
SELECT
  t.workspace_id,
  t.job_id,
  t.job_run_id,
  t.run_id,
  t.task_key,
  COALESCE(r.job_name, t.job_id),
  t.started_at,
  t.ended_at,
  t.active_seconds,
  t.result_state,
  t.termination_code,
  t.terminal_events,
  ABS(
    t.active_seconds - TIMESTAMPDIFF(MICROSECOND, t.started_at, t.ended_at) / 1000000.0
  ) <= GREATEST(2.0, t.slices * 1.0),
  CONCAT(
    COALESCE(r.regime, 'UNVERIFIED_PARENT'),
    '/',
    COALESCE(CAST(t.task_metadata_version AS STRING), 'UNVERIFIED_TASK_METADATA')
  )
FROM m_tasks__contextual AS t
LEFT JOIN m_runs AS r
  ON t.workspace_id = r.workspace_id
  AND t.job_id = r.job_id
  AND t.job_run_id = r.run_id
CROSS JOIN m_context AS c
WHERE
  t.rn = 1
  AND t.started_at >= CAST(DATE_ADD(c.analysis_end, (
    c.history_days - 1
  ) * -1) AS TIMESTAMP)
),
m_queries AS (
SELECT
  q.workspace_id,
  q.statement_id,
  q.end_time,
  CAST(q.end_time AS DATE) AS usage_date,
  q.executed_by AS principal_name,
  q.compute.warehouse_id AS warehouse_id,
  GET_JSON_OBJECT(TO_JSON(q.query_source), '$.job_info.job_id') AS job_id,
  GET_JSON_OBJECT(TO_JSON(q.query_source), '$.job_info.job_run_id') AS parent_run_id,
  GET_JSON_OBJECT(TO_JSON(q.query_source), '$.job_info.job_task_run_id') AS task_run_id,
  CASE
    WHEN NOT GET_JSON_OBJECT(TO_JSON(q.query_source), '$.job_info.job_id') IS NULL
    THEN 'JOB_SQL'
    WHEN NOT GET_JSON_OBJECT(TO_JSON(q.query_source), '$.genie_space_id') IS NULL
    THEN 'GENIE_SQL'
    WHEN NOT GET_JSON_OBJECT(TO_JSON(q.query_source), '$.dashboard_id') IS NULL
    THEN 'DASHBOARD_SQL'
    WHEN NOT GET_JSON_OBJECT(TO_JSON(q.query_source), '$.notebook_id') IS NULL
    THEN 'NOTEBOOK_SQL'
    WHEN NOT GET_JSON_OBJECT(TO_JSON(q.query_source), '$.sql_query_id') IS NULL
    THEN 'SAVED_SQL'
    ELSE 'UNATTRIBUTED_SQL'
  END AS source_type,
  COALESCE(
    GET_JSON_OBJECT(TO_JSON(q.query_source), '$.job_info.job_id'),
    GET_JSON_OBJECT(TO_JSON(q.query_source), '$.genie_space_id'),
    GET_JSON_OBJECT(TO_JSON(q.query_source), '$.dashboard_id'),
    GET_JSON_OBJECT(TO_JSON(q.query_source), '$.notebook_id'),
    GET_JSON_OBJECT(TO_JSON(q.query_source), '$.sql_query_id'),
    'UNATTRIBUTED'
  ) AS source_id,
  CAST(q.total_task_duration_ms AS DOUBLE) / 1000.0 AS task_seconds,
  CAST(q.read_bytes AS DOUBLE) AS read_bytes,
  CAST(q.written_bytes AS DOUBLE) AS written_bytes,
  CAST(q.written_files AS DOUBLE) AS written_files
FROM system.query.history AS q
CROSS JOIN m_context AS c
WHERE
  q.workspace_id = c.workspace_id
  AND q.start_time >= CAST(DATE_ADD(c.analysis_end, c.history_days * -1) AS TIMESTAMP)
  AND q.end_time <= c.operational_end
),
m_query_daily(workspace_id,usage_date,source_type,source_id,principal_name,warehouse_id,query_count,task_seconds,read_bytes) AS (
SELECT
  workspace_id,
  usage_date,
  source_type,
  source_id,
  COALESCE(principal_name, 'UNRESOLVED'),
  warehouse_id,
  COUNT(*),
  SUM(task_seconds),
  SUM(read_bytes)
FROM m_queries
GROUP BY
  workspace_id,
  usage_date,
  source_type,
  source_id,
  principal_name,
  warehouse_id
),
m_run_query_counters(workspace_id,job_id,job_run_id,task_key,job_name,ended_at,written_files,written_bytes,read_bytes) AS (
SELECT
  q.workspace_id,
  q.job_id,
  COALESCE(q.parent_run_id, t.job_run_id),
  COALESCE(t.task_key, 'UNRESOLVED_TASK'),
  MAX(COALESCE(t.job_name, q.job_id)),
  MAX(q.end_time),
  SUM(q.written_files),
  SUM(q.written_bytes),
  SUM(q.read_bytes)
FROM m_queries AS q
LEFT JOIN m_tasks AS t
  ON q.workspace_id = t.workspace_id
  AND q.job_id = t.job_id
  AND q.task_run_id = t.run_id
WHERE
  NOT q.job_id IS NULL AND NOT COALESCE(q.parent_run_id, t.job_run_id) IS NULL
GROUP BY
  q.workspace_id,
  q.job_id,
  COALESCE(q.parent_run_id, t.job_run_id),
  COALESCE(t.task_key, 'UNRESOLVED_TASK')
),
m_windows AS (
WITH m_windows__p AS (
  SELECT
    *,
    DATE_TRUNC('MONTH', DATE_ADD(analysis_end, 1 * -1)) AS month_start
  FROM m_context
), m_windows__matched AS (
  SELECT
    *,
    ADD_MONTHS(month_start, -1) AS prev_start,
    LEAST(
      DATEDIFF(DAY, month_start, analysis_end),
      DATEDIFF(DAY, ADD_MONTHS(month_start, -1), month_start)
    ) AS common_days
  FROM m_windows__p
)
SELECT
  'PRIOR_WEEK_MATCHED_PERIOD' AS comparison_id,
  DATE_ADD(analysis_end, window_days * -1) AS current_start,
  analysis_end AS current_end,
  DATE_ADD(analysis_end, (
    7 + window_days
  ) * -1) AS baseline_start,
  DATE_ADD(analysis_end, 7 * -1) AS baseline_end
FROM m_windows__p
UNION ALL
SELECT
  'FOUR_WEEKS_EARLIER',
  DATE_ADD(analysis_end, window_days * -1),
  analysis_end,
  DATE_ADD(analysis_end, (
    28 + window_days
  ) * -1),
  DATE_ADD(analysis_end, 28 * -1)
FROM m_windows__p
UNION ALL
SELECT
  'MATCHED_MTD',
  CAST(month_start AS DATE),
  DATE_ADD(CAST(month_start AS DATE), common_days),
  CAST(prev_start AS DATE),
  DATE_ADD(CAST(prev_start AS DATE), common_days)
FROM m_windows__matched
WHERE
  common_days > 0
UNION ALL
SELECT
  'COMPLETE_MONTHS_NORMALIZED',
  CAST(ADD_MONTHS(DATE_TRUNC('MONTH', analysis_end), -1) AS DATE),
  CAST(DATE_TRUNC('MONTH', analysis_end) AS DATE),
  CAST(ADD_MONTHS(DATE_TRUNC('MONTH', analysis_end), -2) AS DATE),
  CAST(ADD_MONTHS(DATE_TRUNC('MONTH', analysis_end), -1) AS DATE)
FROM m_windows__p
),
m_leaf_daily AS (
SELECT
  workspace_id,
  usage_date,
  product,
  sku_name,
  usage_unit,
  resource_type,
  resource_id,
  MAX(resource_name) AS resource_name,
  SUM(quantity) AS quantity,
  SUM(list_usd) AS list_usd,
  COUNT(DISTINCT record_id) AS source_records
FROM m_cost
GROUP BY
  workspace_id,
  usage_date,
  product,
  sku_name,
  usage_unit,
  resource_type,
  resource_id
),
m_leaf_comparison AS (
WITH m_leaf_comparison__sides AS (
  SELECT
    w.*,
    d.workspace_id,
    d.product,
    d.sku_name,
    d.usage_unit,
    d.resource_type,
    d.resource_id,
    MAX(d.resource_name) AS resource_name,
    SUM(
      CASE
        WHEN d.usage_date >= w.current_start AND d.usage_date < w.current_end
        THEN d.list_usd
        ELSE 0
      END
    ) AS current_usd,
    SUM(
      CASE
        WHEN d.usage_date >= w.baseline_start AND d.usage_date < w.baseline_end
        THEN d.list_usd
        ELSE 0
      END
    ) AS baseline_usd,
    SUM(
      CASE
        WHEN d.usage_date >= w.current_start AND d.usage_date < w.current_end
        THEN d.quantity
        ELSE 0
      END
    ) AS current_quantity,
    SUM(
      CASE
        WHEN d.usage_date >= w.baseline_start AND d.usage_date < w.baseline_end
        THEN d.quantity
        ELSE 0
      END
    ) AS baseline_quantity
  FROM m_windows AS w
  JOIN m_leaf_daily AS d
    ON (
      d.usage_date >= w.current_start AND d.usage_date < w.current_end
    )
    OR (
      d.usage_date >= w.baseline_start AND d.usage_date < w.baseline_end
    )
  GROUP BY
    w.comparison_id,
    w.current_start,
    w.current_end,
    w.baseline_start,
    w.baseline_end,
    d.workspace_id,
    d.product,
    d.sku_name,
    d.usage_unit,
    d.resource_type,
    d.resource_id
)
SELECT
  *,
  DATEDIFF(DAY, current_start, current_end) * 1.0 / DATEDIFF(DAY, baseline_start, baseline_end) AS day_factor,
  current_usd - baseline_usd AS raw_delta_usd,
  current_usd - baseline_usd * DATEDIFF(DAY, current_start, current_end) / DATEDIFF(DAY, baseline_start, baseline_end) AS normalized_delta_usd,
  current_quantity - baseline_quantity * DATEDIFF(DAY, current_start, current_end) / DATEDIFF(DAY, baseline_start, baseline_end) AS normalized_quantity_delta,
  current_usd / NULLIF(current_quantity, 0) AS current_effective_rate,
  baseline_usd / NULLIF(baseline_quantity, 0) AS baseline_effective_rate
FROM m_leaf_comparison__sides
),
m_totals AS (
SELECT
  w.*,
  c.workspace_id,
  COALESCE(SUM(c.current_usd), 0) AS current_usd,
  COALESCE(SUM(c.baseline_usd), 0) AS baseline_usd,
  COALESCE(SUM(c.raw_delta_usd), 0) AS raw_delta_usd,
  COALESCE(SUM(c.normalized_delta_usd), 0) AS normalized_delta_usd,
  COALESCE(
    SUM(CASE WHEN c.normalized_delta_usd > 0 THEN c.normalized_delta_usd ELSE 0 END),
    0
  ) AS positive_growth_usd,
  SUM(CASE WHEN c.normalized_delta_usd < 0 THEN c.normalized_delta_usd ELSE 0 END) AS offsetting_reductions_usd,
  100 * SUM(c.normalized_delta_usd) / NULLIF(
    SUM(c.baseline_usd) * DATEDIFF(DAY, w.current_start, w.current_end) / DATEDIFF(DAY, w.baseline_start, w.baseline_end),
    0
  ) AS normalized_change_pct
FROM m_windows AS w
LEFT JOIN m_leaf_comparison AS c
  USING (comparison_id, current_start, current_end, baseline_start, baseline_end)
GROUP BY
  w.comparison_id,
  w.current_start,
  w.current_end,
  w.baseline_start,
  w.baseline_end,
  c.workspace_id
),
m_job_periods AS (
SELECT
  w.comparison_id,
  w.current_start,
  w.current_end,
  w.baseline_start,
  w.baseline_end,
  r.workspace_id,
  r.job_id,
  MAX(r.job_name) AS job_name,
  COUNT(
    DISTINCT CASE
      WHEN r.started_at >= w.current_start AND r.started_at < w.current_end
      THEN r.run_id
    END
  ) AS current_runs,
  COUNT(
    DISTINCT CASE
      WHEN r.started_at >= w.baseline_start AND r.started_at < w.baseline_end
      THEN r.run_id
    END
  ) AS baseline_runs,
  COUNT(DISTINCT CASE WHEN r.started_at < w.current_start THEN r.run_id END) AS earlier_observed_runs,
  COUNT(
    DISTINCT CASE
      WHEN r.started_at >= w.current_start
      AND r.started_at < w.current_end
      AND r.result_state IN ('FAILED', 'ERROR', 'TIMED_OUT', 'BLOCKED', 'INTERNAL_ERROR')
      THEN r.run_id
    END
  ) AS current_failed_runs,
  MAX(
    CASE
      WHEN r.started_at >= w.current_start AND r.started_at < w.current_end
      THEN r.active_seconds
    END
  ) AS longest_current_seconds,
  MAX_BY(
    CASE WHEN r.started_at < w.current_start THEN r.active_seconds END,
    CASE WHEN r.started_at < w.current_start THEN r.started_at END
  ) AS latest_earlier_seconds,
  MAX(CASE WHEN r.started_at < w.current_start THEN r.active_seconds END) AS longest_earlier_seconds
FROM m_windows AS w
CROSS JOIN m_runs AS r
GROUP BY
  w.comparison_id,
  w.current_start,
  w.current_end,
  w.baseline_start,
  w.baseline_end,
  r.workspace_id,
  r.job_id
),
m_job_cost_periods AS (
SELECT
  comparison_id,
  workspace_id,
  resource_id AS job_id,
  MAX(resource_name) AS job_name,
  SUM(current_usd) AS current_usd,
  SUM(baseline_usd) AS baseline_usd,
  SUM(normalized_delta_usd) AS delta_usd
FROM m_leaf_comparison
WHERE
  resource_type = 'JOB'
GROUP BY
  comparison_id,
  workspace_id,
  resource_id
),
m_drivers AS (
WITH m_drivers__grouped AS (
  SELECT
    comparison_id,
    workspace_id,
    product,
    resource_type,
    resource_id,
    MAX(resource_name) AS resource_name,
    SUM(current_usd) AS current_usd,
    SUM(baseline_usd) AS baseline_usd,
    SUM(normalized_delta_usd) AS delta_usd
  FROM m_leaf_comparison
  GROUP BY
    comparison_id,
    workspace_id,
    product,
    resource_type,
    resource_id
), m_drivers__ranked AS (
  SELECT
    g.*,
    100 * g.delta_usd / NULLIF(t.normalized_delta_usd, 0) AS contribution_to_net_pct,
    100 * GREATEST(g.delta_usd, 0) / NULLIF(t.positive_growth_usd, 0) AS share_of_positive_growth_pct,
    ROW_NUMBER() OVER (
      PARTITION BY g.comparison_id, g.workspace_id
      ORDER BY g.delta_usd DESC, g.product, g.resource_type, g.resource_id
    ) AS driver_rank
  FROM m_drivers__grouped AS g
  JOIN m_totals AS t
    ON g.comparison_id = t.comparison_id AND g.workspace_id = t.workspace_id
)
SELECT
  r.*,
  j.current_runs,
  j.baseline_runs,
  j.earlier_observed_runs,
  j.current_failed_runs,
  j.longest_current_seconds,
  j.latest_earlier_seconds,
  j.longest_earlier_seconds,
  CASE
    WHEN r.resource_type = 'JOB'
    AND j.current_runs > 0
    AND j.baseline_runs = 0
    AND j.earlier_observed_runs > 0
    THEN 'EXISTING_JOB_RESUMED_AFTER_QUIET_BASELINE'
    WHEN r.resource_type = 'JOB' AND j.current_runs > 0 AND j.baseline_runs = 0
    THEN 'FIRST_OBSERVED_IN_RETAINED_HISTORY'
    WHEN r.resource_type = 'JOB' AND j.current_runs > j.baseline_runs
    THEN 'MORE_JOB_EXECUTIONS'
    WHEN r.resource_type = 'GENIE'
    THEN 'GENIE_BILLED_USAGE_CHANGE'
    WHEN r.resource_type = 'WAREHOUSE'
    THEN 'SHARED_WAREHOUSE_BILL_CHANGE'
    ELSE 'RESOURCE_OR_PRODUCT_MIX_CHANGE'
  END AS explanation_class
FROM m_drivers__ranked AS r
LEFT JOIN m_job_periods AS j
  ON r.comparison_id = j.comparison_id
  AND r.workspace_id = j.workspace_id
  AND r.resource_type = 'JOB'
  AND r.resource_id = j.job_id
),
m_rate_effects AS (
SELECT
  *,
  CASE
    WHEN current_quantity > 0 AND baseline_quantity > 0
    THEN (
      current_quantity - baseline_quantity * day_factor
    ) * baseline_effective_rate
  END AS quantity_effect_usd,
  CASE
    WHEN current_quantity > 0 AND baseline_quantity > 0
    THEN current_quantity * (
      current_effective_rate - baseline_effective_rate
    )
  END AS effective_rate_mix_effect_usd,
  CASE
    WHEN current_quantity > 0 AND baseline_quantity > 0
    THEN 'VALID_WITHIN_SAME_SKU_AND_UNIT'
    ELSE 'NOT_DECOMPOSABLE_ZERO_OR_NEGATIVE_NET_QUANTITY'
  END AS decomposition_status
FROM m_leaf_comparison
),
m_task_failures AS (
SELECT
  t.workspace_id,
  t.job_id,
  t.task_key,
  MAX(t.job_name) AS job_name,
  COUNT(
    DISTINCT CASE
      WHEN t.started_at >= LEAST(
        CAST(DATE_ADD(w.analysis_end, w.window_days * -1) AS TIMESTAMP),
        w.operational_start
      )
      AND t.started_at < w.operational_end
      THEN t.run_id
    END
  ) AS current_failed_attempts,
  COUNT(
    DISTINCT CASE
      WHEN t.started_at < LEAST(
        CAST(DATE_ADD(w.analysis_end, w.window_days * -1) AS TIMESTAMP),
        w.operational_start
      )
      THEN t.run_id
    END
  ) AS historical_failed_attempts,
  MAX(t.ended_at) AS latest_failure_at,
  CONCAT_WS(
    ',',
    SORT_ARRAY(
      COLLECT_SET(
        CASE
          WHEN t.started_at >= LEAST(
            CAST(DATE_ADD(w.analysis_end, w.window_days * -1) AS TIMESTAMP),
            w.operational_start
          )
          AND t.started_at < w.operational_end
          THEN t.job_run_id
        END
      )
    )
  ) AS current_parent_run_ids,
  MAX_BY(t.termination_code, t.ended_at) AS latest_termination_code
FROM m_tasks AS t
CROSS JOIN m_context AS w
WHERE
  t.result_state IN ('FAILED', 'ERROR', 'TIMED_OUT', 'BLOCKED', 'INTERNAL_ERROR')
GROUP BY
  t.workspace_id,
  t.job_id,
  t.task_key
HAVING
  current_failed_attempts > 0
),
m_runtime_reference AS (
WITH m_runtime_reference__matched AS (
  SELECT
    c.workspace_id,
    c.job_id,
    c.job_run_id,
    c.run_id,
    c.task_key,
    c.job_name,
    c.active_seconds AS current_seconds,
    c.started_at,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY
      h.active_seconds) AS expected_seconds,
    COUNT(*) AS baseline_n
  FROM m_tasks AS c
  JOIN m_tasks AS h
    ON c.workspace_id = h.workspace_id
    AND c.job_id = h.job_id
    AND c.task_key = h.task_key
    AND c.regime = h.regime
    AND h.ended_at < c.started_at
    AND h.result_state = 'SUCCEEDED'
    AND h.terminal_events = 1
    AND h.contiguous
  CROSS JOIN m_context AS p
  WHERE
    c.started_at >= p.operational_start
    AND c.started_at < p.operational_end
    AND c.result_state = 'SUCCEEDED'
    AND c.terminal_events = 1
    AND c.contiguous
  GROUP BY
    c.workspace_id,
    c.job_id,
    c.job_run_id,
    c.run_id,
    c.task_key,
    c.job_name,
    c.active_seconds,
    c.started_at
), m_runtime_reference__deviations AS (
  SELECT
    c.*,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY
      ABS(h.active_seconds - c.expected_seconds)) AS mad_seconds
  FROM m_runtime_reference__matched AS c
  JOIN m_tasks AS h
    ON c.workspace_id = h.workspace_id
    AND c.job_id = h.job_id
    AND c.task_key = h.task_key
  JOIN m_tasks AS current_task
    ON current_task.workspace_id = c.workspace_id
    AND current_task.job_id = c.job_id
    AND current_task.run_id = c.run_id
  WHERE
    h.regime = current_task.regime
    AND h.ended_at < c.started_at
    AND h.result_state = 'SUCCEEDED'
    AND h.terminal_events = 1
    AND h.contiguous
  GROUP BY
    c.workspace_id,
    c.job_id,
    c.job_run_id,
    c.run_id,
    c.task_key,
    c.job_name,
    c.current_seconds,
    c.started_at,
    c.expected_seconds,
    c.baseline_n
)
SELECT
  *,
  expected_seconds + GREATEST(4.5 * 1.4826 * mad_seconds, 120.0, expected_seconds * 0.5) AS upper_seconds
FROM m_runtime_reference__deviations
),
m_query_context_periods AS (
SELECT
  w.comparison_id,
  q.workspace_id,
  q.source_type,
  q.source_id,
  q.principal_name,
  q.warehouse_id,
  SUM(
    CASE
      WHEN q.usage_date >= w.current_start AND q.usage_date < w.current_end
      THEN q.query_count
      ELSE 0
    END
  ) AS current_queries,
  SUM(
    CASE
      WHEN q.usage_date >= w.baseline_start AND q.usage_date < w.baseline_end
      THEN q.query_count
      ELSE 0
    END
  ) AS baseline_queries,
  SUM(
    CASE
      WHEN q.usage_date >= w.current_start AND q.usage_date < w.current_end
      THEN q.task_seconds
      ELSE 0
    END
  ) AS current_task_seconds,
  SUM(
    CASE
      WHEN q.usage_date >= w.baseline_start AND q.usage_date < w.baseline_end
      THEN q.task_seconds
      ELSE 0
    END
  ) AS baseline_task_seconds,
  SUM(
    CASE
      WHEN q.usage_date >= w.current_start AND q.usage_date < w.current_end
      THEN q.read_bytes
      ELSE 0
    END
  ) AS current_read_bytes,
  SUM(
    CASE
      WHEN q.usage_date >= w.baseline_start AND q.usage_date < w.baseline_end
      THEN q.read_bytes
      ELSE 0
    END
  ) AS baseline_read_bytes
FROM m_windows AS w
JOIN m_query_daily AS q
  ON (
    q.usage_date >= w.current_start AND q.usage_date < w.current_end
  )
  OR (
    q.usage_date >= w.baseline_start AND q.usage_date < w.baseline_end
  )
GROUP BY
  w.comparison_id,
  q.workspace_id,
  q.source_type,
  q.source_id,
  q.principal_name,
  q.warehouse_id
),
m_daily_baseline AS (
WITH m_daily_baseline__recent AS (
  SELECT
    d.workspace_id,
    d.usage_date,
    SUM(d.list_usd) AS current_usd
  FROM m_leaf_daily AS d
  CROSS JOIN m_context AS p
  WHERE
    d.usage_date >= DATE_ADD(p.analysis_end, p.window_days * -1)
  GROUP BY
    d.workspace_id,
    d.usage_date
), m_daily_baseline__dates AS (
  SELECT
    EXPLODE(
      SEQUENCE(
        DATE_ADD(analysis_end, 84 * -1),
        DATE_ADD(analysis_end, (
          window_days + 1
        ) * -1),
        INTERVAL '1' DAY
      )
    ) AS usage_date
  FROM m_context
), m_daily_baseline__history AS (
  SELECT
    p.workspace_id,
    d.usage_date,
    COALESCE(SUM(l.list_usd), 0) AS usd
  FROM m_daily_baseline__dates AS d
  CROSS JOIN m_context AS p
  LEFT JOIN m_leaf_daily AS l
    ON l.workspace_id = p.workspace_id AND l.usage_date = d.usage_date
  WHERE
    d.usage_date >= p.billing_observed_from
  GROUP BY
    p.workspace_id,
    d.usage_date
), m_daily_baseline__centers AS (
  SELECT
    c.workspace_id,
    c.usage_date,
    c.current_usd,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY
      h.usd) AS expected_usd,
    COUNT(*) AS baseline_n
  FROM m_daily_baseline__recent AS c
  JOIN m_daily_baseline__history AS h
    ON c.workspace_id = h.workspace_id
    AND DAYOFWEEK(c.usage_date) = DAYOFWEEK(h.usage_date)
    AND h.usage_date < c.usage_date
  GROUP BY
    c.workspace_id,
    c.usage_date,
    c.current_usd
), m_daily_baseline__deviations AS (
  SELECT
    c.*,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY
      ABS(h.usd - c.expected_usd)) AS mad_usd
  FROM m_daily_baseline__centers AS c
  JOIN m_daily_baseline__history AS h
    ON c.workspace_id = h.workspace_id
    AND DAYOFWEEK(c.usage_date) = DAYOFWEEK(h.usage_date)
    AND h.usage_date < c.usage_date
  GROUP BY
    c.workspace_id,
    c.usage_date,
    c.current_usd,
    c.expected_usd,
    c.baseline_n
)
SELECT
  *,
  expected_usd + GREATEST(4.5 * 1.4826 * mad_usd, 25.0, expected_usd * 0.5) AS upper_usd
FROM m_daily_baseline__deviations
),
m_findings AS (
SELECT
  'WORKSPACE_COST_INCREASE' AS detector_id,
  CAST(t.workspace_id AS STRING) AS entity_key,
  'P2' AS severity,
  CONCAT('PRD recorded spend increased by $', CAST(ROUND(t.raw_delta_usd, 2) AS STRING)) AS title,
  CONCAT(
    'Recorded list-price cost is $',
    CAST(ROUND(t.current_usd, 2) AS STRING),
    ' versus $',
    CAST(ROUND(t.baseline_usd, 2) AS STRING),
    ' for matched prior-week dates. ',
    COALESCE(d.driver_brief, 'No single positive contributor was available.'),
    ' Compare the four-week and calendar-month context before interpreting this as a persistent growth trend.'
  ) AS summary,
  TO_JSON(
    STRUCT(
      t.comparison_id AS comparison_id,
      t.current_start AS current_start,
      t.current_end AS current_end_exclusive,
      t.baseline_start AS baseline_start,
      t.baseline_end AS baseline_end_exclusive,
      t.current_usd AS current_usd,
      t.baseline_usd AS baseline_usd,
      t.raw_delta_usd AS net_increase_usd,
      t.positive_growth_usd AS positive_growth_usd,
      t.offsetting_reductions_usd AS offsetting_reductions_usd,
      f.normalized_delta_usd AS four_week_change_usd,
      f.normalized_change_pct AS four_week_change_pct,
      'Signed records, historical effective USD list prices. Provisional; excludes AWS infrastructure and contract invoice adjustments.' AS valuation
    )
  ) AS evidence_json,
  'Review the ranked reconciled drivers, exact job runs and failing stages below. Confirm approved backfills and actual run parameters before another broad rerun.' AS recommendation,
  t.current_usd AS observed_value,
  t.baseline_usd AS reference_value,
  t.raw_delta_usd AS effect_value,
  'USD_LIST_ESTIMATE' AS metric_unit,
  t.current_end AS scope_end
FROM m_totals AS t
CROSS JOIN m_context AS p
LEFT JOIN m_totals AS f
  ON t.workspace_id = f.workspace_id AND f.comparison_id = 'FOUR_WEEKS_EARLIER'
LEFT JOIN (
  SELECT
    comparison_id,
    workspace_id,
    CONCAT_WS(
      ' ',
      COLLECT_LIST(
        CONCAT(
          COALESCE(resource_name, resource_id),
          ' contributed $',
          CAST(ROUND(delta_usd, 2) AS STRING),
          ' (',
          CAST(ROUND(contribution_to_net_pct, 1) AS STRING),
          '% of net increase); ',
          explanation_class,
          '.'
        )
      )
    ) AS driver_brief
  FROM m_drivers
  WHERE
    delta_usd > 0 AND driver_rank <= 3
  GROUP BY
    comparison_id,
    workspace_id
) AS d
  ON t.comparison_id = d.comparison_id AND t.workspace_id = d.workspace_id
WHERE
  t.comparison_id = 'PRIOR_WEEK_MATCHED_PERIOD'
  AND t.current_usd >= 0
  AND t.baseline_usd >= 0
  AND t.baseline_start >= p.billing_observed_from
  AND t.raw_delta_usd >= p.min_cost_delta_usd
  AND (
    t.baseline_usd <= 0 OR t.normalized_change_pct >= p.min_cost_change_pct
  )
UNION ALL
SELECT
  'JOB_EXECUTION_COST_CHANGE' AS detector_id,
  j.job_id AS entity_key,
  'P2' AS severity,
  CONCAT(
    COALESCE(j.job_name, j.job_id),
    ': more executions accompanied higher recorded cost'
  ) AS title,
  CONCAT(
    CAST(j.current_runs AS STRING),
    ' observed parent runs versus ',
    CAST(j.baseline_runs AS STRING),
    ' in matched prior-week dates; ',
    CAST(j.earlier_observed_runs AS STRING),
    ' earlier runs exist in retained history. Recorded direct job cost rose by $',
    CAST(ROUND(c.delta_usd, 2) AS STRING),
    '. ',
    CASE
      WHEN j.baseline_runs = 0 AND j.earlier_observed_runs > 0
      THEN 'This is renewed activity of an existing job, not evidence of a newly created job. '
      ELSE ''
    END,
    CASE
      WHEN NOT j.latest_earlier_seconds IS NULL
      AND j.longest_current_seconds <= j.latest_earlier_seconds
      THEN 'The longest current parent run is shorter than the latest earlier run; this comparison does not support a new duration surge. '
      ELSE 'A separate comparable task-runtime check is required before claiming a performance regression. '
    END,
    CAST(j.current_failed_runs AS STRING),
    ' current parent runs ended with a failure/error state.'
  ) AS summary,
  TO_JSON(
    STRUCT(
      j.job_id AS job_id,
      j.current_runs AS current_runs,
      j.baseline_runs AS baseline_runs,
      j.earlier_observed_runs AS earlier_runs,
      c.current_usd AS direct_job_current_usd,
      c.baseline_usd AS direct_job_baseline_usd,
      c.delta_usd AS cost_delta_usd,
      j.longest_current_seconds AS longest_current_seconds,
      j.latest_earlier_seconds AS latest_earlier_seconds,
      'Parent runtimes can have different table scopes, parameters and code. No unique data growth or root cause is inferred.' AS comparison_limit
    )
  ) AS evidence_json,
  'Inspect actual full-refresh/scope flags and failed task output for these existing runs. Compare matched run modes and successful task durations; do not repeat an expensive export merely to collect its logs.' AS recommendation,
  CAST(j.current_runs AS DOUBLE) AS observed_value,
  CAST(j.baseline_runs AS DOUBLE) AS reference_value,
  c.delta_usd AS effect_value,
  'RUNS_AND_DIRECT_JOB_USD' AS metric_unit,
  j.current_end AS scope_end
FROM m_job_periods AS j
JOIN m_job_cost_periods AS c
  ON j.comparison_id = c.comparison_id
  AND j.workspace_id = c.workspace_id
  AND j.job_id = c.job_id
CROSS JOIN m_context AS p
WHERE
  j.comparison_id = 'PRIOR_WEEK_MATCHED_PERIOD'
  AND j.current_runs > j.baseline_runs
  AND c.delta_usd >= p.min_cost_delta_usd
  AND c.baseline_usd >= 0
UNION ALL
SELECT
  'TASK_FAILURE_PATTERN' AS detector_id,
  CONCAT(t.job_id, '/', t.task_key) AS entity_key,
  'P2' AS severity,
  CONCAT(
    COALESCE(t.job_name, t.job_id),
    ' / ',
    t.task_key,
    ': ',
    CASE
      WHEN t.historical_failed_attempts > 0
      THEN 'recurring failure'
      ELSE 'failure observed'
    END
  ) AS title,
  CONCAT(
    CAST(t.current_failed_attempts AS STRING),
    ' failed task attempts in the current interval and ',
    CAST(t.historical_failed_attempts AS STRING),
    ' before it. Latest termination code: ',
    COALESCE(t.latest_termination_code, 'not recorded'),
    '. ',
    'This identifies the failing stage, not the exact exception or proof of corrupted output.'
  ) AS summary,
  TO_JSON(
    STRUCT(
      t.job_id AS job_id,
      t.task_key AS task_key,
      t.current_failed_attempts AS current_failed_attempts,
      t.historical_failed_attempts AS historical_failed_attempts,
      LEAST(
        CAST(DATE_ADD(p.analysis_end, p.window_days * -1) AS TIMESTAMP),
        p.operational_start
      ) AS review_start,
      p.operational_end AS review_end_exclusive,
      t.current_parent_run_ids AS parent_run_ids,
      t.latest_failure_at AS latest_failure_at,
      CASE
        WHEN t.historical_failed_attempts > 0
        THEN 'EXISTING_PATTERN'
        ELSE 'FIRST_OBSERVED_IN_HISTORY'
      END AS recurrence
    )
  ) AS evidence_json,
  'Open the existing failed task and capture its actual error/trace. Check scope and source-version parity, handoff permissions and the first failing validation. Preserve privacy and correctness checks.' AS recommendation,
  CAST(t.current_failed_attempts AS DOUBLE) AS observed_value,
  CAST(t.historical_failed_attempts AS DOUBLE) AS reference_value,
  CAST(t.current_failed_attempts AS DOUBLE) AS effect_value,
  'FAILED_TASK_ATTEMPTS' AS metric_unit,
  p.analysis_end AS scope_end
FROM m_task_failures AS t
CROSS JOIN m_context AS p
UNION ALL
SELECT
  'TASK_RUNTIME_REGRESSION' AS detector_id,
  CONCAT(r.job_id, '/', r.task_key, '/', r.run_id) AS entity_key,
  'P2' AS severity,
  CONCAT(COALESCE(r.job_name, r.job_id), ' / ', r.task_key, ': unusually long successful task') AS title,
  CONCAT(
    'Task duration ',
    CAST(ROUND(r.current_seconds / 60, 2) AS STRING),
    ' minutes exceeds ',
    CAST(ROUND(r.upper_seconds / 60, 2) AS STRING),
    ' minutes, using ',
    CAST(r.baseline_n AS STRING),
    ' earlier successful comparable task runs. Parent failures and skipped/ambiguous attempts are not used as successful task baselines.'
  ) AS summary,
  TO_JSON(
    STRUCT(
      r.job_id AS job_id,
      r.job_run_id AS parent_run_id,
      r.run_id AS task_run_id,
      r.task_key AS task_key,
      r.current_seconds AS observed_seconds,
      r.expected_seconds AS reference_seconds,
      r.upper_seconds AS upper_seconds,
      r.baseline_n AS reference_n,
      'Recorded job/task metadata and selected scope/refresh parameter fingerprint. Historical notebook revisions and unique business volume remain unverified.' AS context
    )
  ) AS evidence_json,
  'Compare source latency, execution/queue breakdown, actual deployed code and the exact processed batch. Use trusted final counts before attributing the duration to business data growth.' AS recommendation,
  r.current_seconds AS observed_value,
  r.expected_seconds AS reference_value,
  r.current_seconds - r.expected_seconds AS effect_value,
  'SECONDS' AS metric_unit,
  p.analysis_end AS scope_end
FROM m_runtime_reference AS r
CROSS JOIN m_context AS p
WHERE
  r.baseline_n >= p.min_runtime_history AND r.current_seconds > r.upper_seconds
UNION ALL
SELECT
  'FREE_GENIE_ACTIVITY_CHANGE' AS detector_id,
  CONCAT(l.sku_name, '/', l.usage_unit, '/', l.resource_id) AS entity_key,
  'P3' AS severity,
  'Free Genie activity increased; it does not explain a paid cost spike' AS title,
  CONCAT(
    'Recorded free usage increased from ',
    CAST(ROUND(l.baseline_quantity, 2) AS STRING),
    ' to ',
    CAST(ROUND(l.current_quantity, 2) AS STRING),
    ' ',
    l.usage_unit,
    '. Its list-price cost remains zero. Paid Genie SKUs and downstream SQL warehouse charges are evaluated separately.'
  ) AS summary,
  TO_JSON(
    STRUCT(
      l.sku_name AS sku,
      l.usage_unit AS usage_unit,
      l.current_quantity AS current_quantity,
      l.baseline_quantity AS baseline_quantity,
      l.current_usd AS current_usd,
      l.baseline_usd AS baseline_usd
    )
  ) AS evidence_json,
  'Review activity by recorded identity/agent where available. Do not assign this free quantity a paid rate or infer Genie Agent/Code/One subtype from the product label alone.' AS recommendation,
  l.current_quantity AS observed_value,
  l.baseline_quantity AS reference_value,
  l.current_quantity - l.baseline_quantity AS effect_value,
  l.usage_unit AS metric_unit,
  l.current_end AS scope_end
FROM m_leaf_comparison AS l
CROSS JOIN m_context AS p
WHERE
  l.comparison_id = 'PRIOR_WEEK_MATCHED_PERIOD'
  AND l.sku_name = 'GENIE_FREE_USAGE'
  AND l.current_quantity - l.baseline_quantity >= p.min_free_usage_delta
  AND (
    l.baseline_quantity <= 0 OR l.current_quantity >= l.baseline_quantity * 2
  )
UNION ALL
SELECT
  'QUERY_WORKLOAD_CHANGE' AS detector_id,
  CONCAT(
    q.source_type,
    '/',
    q.source_id,
    '/',
    q.principal_name,
    '/',
    COALESCE(q.warehouse_id, 'NO_RECORDED_WAREHOUSE')
  ) AS entity_key,
  'P3' AS severity,
  CONCAT(q.source_type, ' workload increased for source ', q.source_id) AS title,
  CONCAT(
    CAST(q.current_queries AS STRING),
    ' recorded queries versus ',
    CAST(q.baseline_queries AS STRING),
    '; summed task time ',
    CAST(ROUND(q.current_task_seconds / 60, 2) AS STRING),
    ' versus ',
    CAST(ROUND(q.baseline_task_seconds / 60, 2) AS STRING),
    ' minutes. This is measured query effort, not exact user cost or host CPU percentage.'
  ) AS summary,
  TO_JSON(
    STRUCT(
      q.source_type AS source_type,
      q.source_id AS source_id,
      q.principal_name AS principal,
      q.warehouse_id AS warehouse_id,
      q.current_queries AS current_queries,
      q.baseline_queries AS baseline_queries,
      q.current_task_seconds AS current_task_seconds,
      q.baseline_task_seconds AS baseline_task_seconds,
      q.current_read_bytes AS current_read_bytes,
      q.baseline_read_bytes AS baseline_read_bytes
    )
  ) AS evidence_json,
  'Review query source and workload owner, approved backfills and shared warehouse queueing. Inspect actual statement profiles before attributing billed dollars or authorisation.' AS recommendation,
  q.current_task_seconds AS observed_value,
  q.baseline_task_seconds AS reference_value,
  q.current_task_seconds - q.baseline_task_seconds AS effect_value,
  'TASK_SECONDS_PROXY' AS metric_unit,
  p.analysis_end AS scope_end
FROM m_query_context_periods AS q
CROSS JOIN m_context AS p
WHERE
  q.comparison_id = 'PRIOR_WEEK_MATCHED_PERIOD'
  AND q.current_task_seconds - q.baseline_task_seconds >= p.min_effort_delta_seconds
  AND (
    q.baseline_task_seconds <= 0
    OR q.current_task_seconds >= q.baseline_task_seconds * 3
  )
UNION ALL
SELECT
  'WRITE_AMPLIFICATION_PATTERN' AS detector_id,
  CONCAT(q.job_id, '/', q.task_key) AS entity_key,
  'P3' AS severity,
  CONCAT(
    COALESCE(q.job_name, q.job_id),
    ' / ',
    q.task_key,
    ': small-file-heavy recorded writes'
  ) AS title,
  CONCAT(
    CAST(q.written_files AS STRING),
    ' cumulative SQL file writes average ',
    CAST(ROUND(q.written_bytes / NULLIF(q.written_files, 0) / 1000000.0, 3) AS STRING),
    ' MB per file write in parent run ',
    q.job_run_id,
    '. These are cumulative operation counters, not the current target-table file inventory or unique output data.'
  ) AS summary,
  TO_JSON(
    STRUCT(
      q.job_id AS job_id,
      q.job_run_id AS job_run_id,
      q.task_key AS task_key,
      q.written_files AS written_files,
      q.written_bytes AS written_bytes,
      q.read_bytes AS read_bytes,
      q.written_bytes / NULLIF(q.written_files, 0) AS avg_bytes_per_file_write
    )
  ) AS evidence_json,
  'Inspect per-table writes, final file-size distribution and row-based repartition settings. Benchmark batching/file sizing in a lower environment with unchanged privacy/correctness; do not claim a saving before measurement.' AS recommendation,
  q.written_bytes / NULLIF(q.written_files, 0) AS observed_value,
  CAST(1000000 AS DOUBLE) AS reference_value,
  CAST(q.written_files AS DOUBLE) AS effect_value,
  'BYTES_PER_RECORDED_FILE_WRITE' AS metric_unit,
  p.analysis_end AS scope_end
FROM (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY workspace_id, job_id, task_key ORDER BY ended_at DESC, job_run_id) AS rn
  FROM m_run_query_counters
) AS q
CROSS JOIN m_context AS p
WHERE
  q.rn = 1
  AND q.ended_at >= DATE_ADD(p.analysis_end, p.window_days * -1)
  AND q.written_files >= 5000
  AND q.written_bytes / NULLIF(q.written_files, 0) < 1000000
  AND q.written_bytes > 0
UNION ALL
SELECT
  'SEASONAL_DAILY_COST_OUTLIER' AS detector_id,
  CAST(d.usage_date AS STRING) AS entity_key,
  'P2' AS severity,
  CONCAT('Unusual ', CAST(d.usage_date AS STRING), ' spend for its weekday history') AS title,
  CONCAT(
    '$',
    CAST(ROUND(d.current_usd, 2) AS STRING),
    ' versus a same-weekday reference of $',
    CAST(ROUND(d.expected_usd, 2) AS STRING),
    ' and upper range $',
    CAST(ROUND(d.upper_usd, 2) AS STRING),
    '; ',
    CAST(d.baseline_n AS STRING),
    ' previous comparable dates. This is a learned seasonal comparison, separate from week-over-week change.'
  ) AS summary,
  TO_JSON(
    STRUCT(
      d.usage_date AS usage_date,
      d.current_usd AS current_usd,
      d.expected_usd AS median_same_weekday_usd,
      d.mad_usd AS mad_usd,
      d.upper_usd AS upper_usd,
      d.baseline_n AS reference_n
    )
  ) AS evidence_json,
  'Review the same-day resource/product ledger and reconcile the largest positive contributors and offsets. Confirm delivery completeness and approved activity.' AS recommendation,
  d.current_usd AS observed_value,
  d.expected_usd AS reference_value,
  d.current_usd - d.expected_usd AS effect_value,
  'USD_LIST_ESTIMATE' AS metric_unit,
  p.analysis_end AS scope_end
FROM m_daily_baseline AS d
CROSS JOIN m_context AS p
WHERE
  d.baseline_n >= p.min_daily_history AND d.current_usd > d.upper_usd
UNION ALL
SELECT
  'EFFECTIVE_UNIT_RATE_CHANGE' AS detector_id,
  CONCAT(r.resource_type, '/', r.resource_id, '/', r.sku_name, '/', r.usage_unit) AS entity_key,
  'P3' AS severity,
  CONCAT(r.sku_name, ': effective list-price rate/mix increased') AS title,
  CONCAT(
    'Within the same SKU and unit, effective recorded rate changed from ',
    CAST(ROUND(r.baseline_effective_rate, 6) AS STRING),
    ' to ',
    CAST(ROUND(r.current_effective_rate, 6) AS STRING),
    ' USD per ',
    r.usage_unit,
    '. The rate/mix component is $',
    CAST(ROUND(r.effective_rate_mix_effect_usd, 2) AS STRING),
    '; quantity component $',
    CAST(ROUND(r.quantity_effect_usd, 2) AS STRING),
    '. This is an arithmetic decomposition, not a contract invoice or causal price attribution.'
  ) AS summary,
  TO_JSON(
    STRUCT(
      r.sku_name AS sku,
      r.usage_unit AS unit,
      r.current_quantity AS current_quantity,
      r.baseline_quantity AS baseline_quantity,
      r.quantity_effect_usd AS quantity_effect_usd,
      r.effective_rate_mix_effect_usd AS rate_mix_effect_usd,
      r.normalized_delta_usd AS normalized_total_delta_usd
    )
  ) AS evidence_json,
  'Check historical effective list/promotional rates and within-period workload/rate mix. Keep SKU and unit boundaries; do not sum DBU, answer and token quantities together.' AS recommendation,
  r.current_effective_rate AS observed_value,
  r.baseline_effective_rate AS reference_value,
  r.effective_rate_mix_effect_usd AS effect_value,
  'USD_PER_RECORDED_UNIT' AS metric_unit,
  r.current_end AS scope_end
FROM m_rate_effects AS r
CROSS JOIN m_context AS p
WHERE
  r.comparison_id = 'PRIOR_WEEK_MATCHED_PERIOD'
  AND r.decomposition_status = 'VALID_WITHIN_SAME_SKU_AND_UNIT'
  AND r.current_effective_rate >= 0
  AND r.baseline_effective_rate >= 0
  AND r.effective_rate_mix_effect_usd >= p.min_cost_delta_usd
  AND r.current_effective_rate > r.baseline_effective_rate * 1.25
UNION ALL
SELECT
  'RESOURCE_SPEND_INCREASE_WITH_OFFSET' AS detector_id,
  CONCAT(d.product, '/', d.resource_type, '/', d.resource_id) AS entity_key,
  'P2' AS severity,
  CONCAT(
    COALESCE(d.resource_name, d.resource_id),
    ': spend increased despite workspace offsets'
  ) AS title,
  CONCAT(
    'Recorded resource/product cost changed from $',
    CAST(ROUND(d.baseline_usd, 2) AS STRING),
    ' to $',
    CAST(ROUND(d.current_usd, 2) AS STRING),
    '; increase $',
    CAST(ROUND(d.delta_usd, 2) AS STRING),
    '. Other resources offset the growth, so an overall workspace-only detector would hide it.'
  ) AS summary,
  TO_JSON(
    STRUCT(
      d.product AS product,
      d.resource_type AS resource_type,
      d.resource_id AS resource_id,
      d.current_usd AS current_usd,
      d.baseline_usd AS baseline_usd,
      d.delta_usd AS delta_usd,
      t.raw_delta_usd AS workspace_net_delta_usd
    )
  ) AS evidence_json,
  'Review the resource owner, recorded usage/SKU rates, run frequency and workload mix. Reconcile reductions elsewhere separately; a stable total does not make this workload unchanged.' AS recommendation,
  d.current_usd AS observed_value,
  d.baseline_usd AS reference_value,
  d.delta_usd AS effect_value,
  'USD_LIST_ESTIMATE' AS metric_unit,
  t.current_end AS scope_end
FROM m_drivers AS d
JOIN m_totals AS t
  ON d.comparison_id = t.comparison_id AND d.workspace_id = t.workspace_id
CROSS JOIN m_context AS p
WHERE
  d.comparison_id = 'PRIOR_WEEK_MATCHED_PERIOD'
  AND d.current_usd >= 0
  AND d.baseline_usd >= 0
  AND d.delta_usd >= p.min_cost_delta_usd
  AND (
    d.baseline_usd <= 0
    OR 100 * d.delta_usd / d.baseline_usd >= p.min_cost_change_pct
  )
  AND NOT (
    t.raw_delta_usd >= p.min_cost_delta_usd
    AND (
      t.baseline_usd <= 0 OR t.normalized_change_pct >= p.min_cost_change_pct
    )
  )
UNION ALL
SELECT
  'BILLING_ADJUSTMENT_REVIEW' AS detector_id,
  'WORKSPACE' AS entity_key,
  'P3' AS severity,
  'Signed billing credits require accounting review before growth interpretation' AS title,
  CONCAT(
    'Current recorded list-price total $',
    CAST(ROUND(t.current_usd, 2) AS STRING),
    ' versus $',
    CAST(ROUND(t.baseline_usd, 2) AS STRING),
    '. At least one period has a negative net ledger. Credit/correction movements are not classified as ordinary consumption growth.'
  ) AS summary,
  TO_JSON(
    STRUCT(
      t.current_usd AS current_usd,
      t.baseline_usd AS baseline_usd,
      t.raw_delta_usd AS raw_delta_usd,
      t.comparison_id AS comparison
    )
  ) AS evidence_json,
  'Inspect ORIGINAL, RETRACTION and RESTATEMENT records and their effective usage periods; reconcile with billing before assigning a workload-growth cause.' AS recommendation,
  t.current_usd AS observed_value,
  t.baseline_usd AS reference_value,
  t.raw_delta_usd AS effect_value,
  'USD_SIGNED_LEDGER' AS metric_unit,
  t.current_end AS scope_end
FROM m_totals AS t
WHERE
  t.comparison_id = 'PRIOR_WEEK_MATCHED_PERIOD'
  AND (
    t.current_usd < 0 OR t.baseline_usd < 0
  )
),
m_price_intervals AS (
SELECT
  *,
  MAX(COALESCE(price_end_time, CAST('9999-12-31 00:00:00' AS TIMESTAMP))) OVER (
    PARTITION BY account_id, cloud, sku_name, usage_unit, currency_code
    ORDER BY price_start_time
    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
  ) AS preceding_end
FROM m_prices
),
m_price_coverage AS (
SELECT
  account_id,
  record_id,
  SUM(CASE WHEN NOT usd_rate IS NULL THEN price_fraction ELSE 0 END) AS fraction
FROM m_priced_pieces
GROUP BY
  account_id,
  record_id
),
m_validation AS (
SELECT
  (
    SELECT
      COUNT(*)
    FROM m_billing
  ) AS billing_records,
  (
    SELECT
      COUNT(*) - COUNT(DISTINCT CONCAT(account_id, '/', record_id))
    FROM m_billing
  ) AS duplicate_record_ids,
  (
    SELECT
      COUNT_IF(
        quantity IS NULL
        OR ABS(quantity) >= 1e18
        OR usage_start_time IS NULL
        OR usage_end_time IS NULL
        OR usage_end_time < usage_start_time
      )
    FROM m_billing
  ) AS invalid_billing_records,
  (
    SELECT
      MAX(ingestion_date)
    FROM m_billing
  ) AS latest_ingestion_date,
  (
    SELECT
      COUNT_IF(
        price_start_time < preceding_end
        OR usd_rate IS NULL
        OR usd_rate < 0
        OR price_end_time <= price_start_time
      )
    FROM m_price_intervals
  ) AS invalid_price_intervals,
  (
    SELECT
      COUNT_IF(ABS(fraction - 1.0) > 0.00000001)
    FROM m_price_coverage
  ) AS invalid_price_coverage,
  (
    SELECT
      COUNT_IF(ABS(t.normalized_delta_usd - d.delta_usd) > 0.000001)
    FROM m_totals AS t
    JOIN (
      SELECT
        comparison_id,
        workspace_id,
        SUM(delta_usd) AS delta_usd
      FROM m_drivers
      GROUP BY
        comparison_id,
        workspace_id
    ) AS d
      ON t.comparison_id = d.comparison_id AND t.workspace_id = d.workspace_id
  ) AS invalid_reconciliation
),
m_prioritized AS (
SELECT
  f.*
FROM m_findings AS f
WHERE
  NOT (
    f.detector_id = 'SEASONAL_DAILY_COST_OUTLIER'
    AND EXISTS(
      SELECT
        1
      FROM m_findings AS root
      WHERE
        root.detector_id = 'WORKSPACE_COST_INCREASE'
    )
  )
),
m_display AS (
SELECT
  *
FROM m_prioritized
WHERE
  severity IN ('P1', 'P2')
UNION ALL
SELECT
  *
FROM m_prioritized
WHERE
  severity = 'P3'
  AND NOT EXISTS(
    SELECT
      1
    FROM m_prioritized
    WHERE
      severity IN ('P1', 'P2')
  )
),
m_brief AS (
SELECT
  COUNT(*) AS primary_candidates,
  CONCAT_WS(
    '\n\n',
    SORT_ARRAY(
      COLLECT_LIST(CONCAT(severity, ' ', title, '\n', summary, '\nNext: ', recommendation))
    )
  ) AS body
FROM m_display
),
m_details AS (
SELECT
  TO_JSON(
    COLLECT_LIST(
      STRUCT(
        detector_id AS detector_id,
        entity_key AS entity,
        severity AS severity,
        title AS title,
        summary AS summary,
        recommendation AS recommendation,
        evidence_json AS evidence_json
      )
    )
  ) AS finding_details_json
FROM m_findings
)
SELECT
 CASE WHEN NOT(c.workspace_id RLIKE '^[0-9]+$') OR c.window_days NOT BETWEEN 1 AND 7 THEN raise_error('Set a numeric monitored workspace ID and a window of 1..7 days')
 WHEN v.billing_records=0 THEN raise_error('No scoped billing records. Check source SELECT permissions, workspace ID and dates; zero spend is not established.')
 WHEN v.duplicate_record_ids<>0 OR v.invalid_billing_records<>0 THEN raise_error('Invalid or duplicate billing records; no assessment can be established')
 WHEN v.invalid_price_intervals<>0 OR v.invalid_price_coverage<>0 THEN raise_error('Missing, invalid or overlapping paid prices; unknown costs are not zero-filled')
 WHEN v.latest_ingestion_date<date_sub(c.analysis_end,1) THEN raise_error('Billing ingestion watermark is old; check source delivery')
 WHEN v.invalid_reconciliation<>0 THEN raise_error('Contributor amounts do not reconcile')
 ELSE 'READ_ONLY_ASSESSMENT_NO_PERSISTENT_WRITES' END AS assessment_status,
 c.workspace_id,c.analysis_end AS billing_end_exclusive,c.operational_end,
 v.billing_records,(SELECT count(*) FROM m_runs) AS recorded_parent_runs,(SELECT count(*) FROM m_tasks) AS recorded_task_runs,
 (SELECT count(*) FROM m_runs WHERE regime LIKE 'SCOPE_V2:%') AS scope_verified_parent_runs,
 (SELECT count(*) FROM m_runs WHERE regime LIKE 'UNVERIFIED_SCOPE_V2:%') AS scope_unverified_parent_runs,
 b.primary_candidates,
 concat('Read-only operational assessment. ',CASE WHEN b.primary_candidates=0 THEN
 'No candidate findings in the evaluated observations; source completeness and baseline readiness are not proven by this result.'
 ELSE b.body END,
 '\n\nScope readiness: ',cast((SELECT count(*) FROM m_runs WHERE regime LIKE 'SCOPE_V2:%') AS STRING),
 ' parent runs have recognized selected parameter values; ',cast((SELECT count(*) FROM m_runs WHERE regime LIKE 'UNVERIFIED_SCOPE_V2:%') AS STRING),
 ' have missing, unsupported or inconsistent selected parameters and are isolated from cross-run runtime baselines. Other cost, activity and failure detectors still run.',
 '\n\nNo incident history, acknowledgements or notification state is persisted. Cost uses the buffered signed USD list-price ledger; it is not live invoiced spend.') AS operational_brief,
 d.finding_details_json
FROM m_context c CROSS JOIN m_validation v CROSS JOIN m_brief b CROSS JOIN m_details d;
