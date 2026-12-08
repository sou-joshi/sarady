-- Databricks notebook source
-- IFBI warehouse activity assessment v1.0 | Prepared 2026-12-08
-- SQL-only. Source reads + session temporary views. No persistent writes or resource changes.
-- Import as a SQL notebook, attach an approved Pro SQL warehouse, run top to bottom.
-- Read README.md first. Settings are examples, not approved IFBI business hours or sizing rules.

-- COMMAND ----------
-- Q00 SETTINGS: confirm workspace, optionally select one warehouse, and agree business hours.
SET TIME ZONE 'UTC';
CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_config AS
SELECT
  '7474655912092569' AS workspace_id, -- known PRD ID; replace for DEV/ITG/STG
  CAST(NULL AS STRING) AS warehouse_id_filter, -- NULL = all warehouses in selected workspace
  CAST(date_sub(current_date(),32) AS TIMESTAMP) AS analysis_start_utc,
  CAST(date_sub(current_date(),2) AS TIMESTAMP) AS analysis_end_utc, -- exclusive; conservative billing buffer
  'America/Indiana/Indianapolis' AS business_timezone,
  8 AS business_start_hour, 18 AS business_end_hour, -- Mon-Fri 08:00 <= local time < 18:00 EXAMPLE
  60 AS baseline_auto_stop_minutes, 30 AS candidate_auto_stop_minutes,
  10.0 AS small_execution_seconds, 1000000000 AS small_read_bytes,
  1000000000 AS small_shuffle_bytes, 100000000 AS small_written_bytes,
  5.0 AS small_queue_seconds, 20 AS minimum_cohort_statements;
SELECT * FROM ifbi_wr_config;

-- COMMAND ----------
-- Q01 CURRENT INVENTORY. Keep deleted rows visible for historical attribution.
CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_inventory AS
SELECT w.* FROM system.compute.warehouses w CROSS JOIN ifbi_wr_config c
WHERE CAST(w.workspace_id AS STRING)=c.workspace_id
  AND (c.warehouse_id_filter IS NULL OR w.warehouse_id=c.warehouse_id_filter)
QUALIFY row_number() OVER(PARTITION BY w.workspace_id,w.warehouse_id ORDER BY w.change_time DESC)=1;
SELECT warehouse_id,warehouse_name,warehouse_type,warehouse_size,min_clusters,max_clusters,
       auto_stop_minutes,tags,change_time,delete_time,
       CASE WHEN delete_time IS NULL THEN 'CURRENT_CONFIGURATION' ELSE 'DELETED_HISTORICAL_ONLY' END AS inventory_status
FROM ifbi_wr_inventory ORDER BY delete_time NULLS FIRST,warehouse_name;

-- COMMAND ----------
-- Q02 QUERY SOURCE. Keep failed/canceled requests; never infer zero effort from a failure.
-- A request envelope includes provisioning/queueing/compilation. Fetch duration is conservatively
-- added to end_time because end_time excludes fetch. This is NOT CPU busy time or an exact
-- execution timeline. Using these wider envelopes reduces false claims of idle time.
CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_queries_raw AS
SELECT q.* FROM system.query.history q CROSS JOIN ifbi_wr_config c
WHERE CAST(q.workspace_id AS STRING)=c.workspace_id AND q.compute.type='WAREHOUSE'
  AND q.compute.warehouse_id IS NOT NULL
  AND (c.warehouse_id_filter IS NULL OR q.compute.warehouse_id=c.warehouse_id_filter)
  AND q.start_time<c.analysis_end_utc
  AND (q.end_time IS NULL OR timestampadd(MILLISECOND,coalesce(q.result_fetch_duration_ms,0),q.end_time)>c.analysis_start_utc);

CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_queries AS
WITH prepared AS (
 SELECT q.compute.warehouse_id AS warehouse_id,q.statement_id,q.start_time,q.end_time,
   greatest(q.start_time,c.analysis_start_utc) AS request_start,
   least(c.analysis_end_utc,coalesce(timestampadd(MILLISECOND,coalesce(q.result_fetch_duration_ms,0),q.end_time),c.analysis_end_utc)) AS request_end,
   q.execution_status,q.executed_by,q.client_application,q.statement_type,
   q.execution_duration_ms/1000.0 AS execution_seconds,
   q.total_duration_ms/1000.0 AS total_seconds,
   q.waiting_at_capacity_duration_ms/1000.0 AS queue_seconds,
   q.waiting_for_compute_duration_ms/1000.0 AS provisioning_seconds,
   q.read_bytes,q.shuffle_read_bytes,q.written_bytes,q.spilled_local_bytes,q.from_result_cache,
   q.query_source.alert_id AS alert_id,q.query_source.dashboard_id AS dashboard_id,
   q.query_source.legacy_dashboard_id AS legacy_dashboard_id,q.query_source.genie_space_id AS genie_space_id,
   q.query_source.notebook_id AS notebook_id,CAST(q.query_source.job_info.job_id AS STRING) AS job_id,
   CAST(q.query_source.job_info.job_run_id AS STRING) AS job_run_id,
   CAST(q.query_source.job_info.job_task_run_id AS STRING) AS job_task_run_id,
   from_utc_timestamp(q.start_time,c.business_timezone) AS local_request_start,
   CASE WHEN q.query_source.alert_id IS NOT NULL THEN 'ALERT'
        WHEN q.query_source.dashboard_id IS NOT NULL OR q.query_source.legacy_dashboard_id IS NOT NULL THEN 'DASHBOARD'
        WHEN q.query_source.genie_space_id IS NOT NULL THEN 'GENIE'
        WHEN q.query_source.job_info.job_id IS NOT NULL THEN 'JOB'
        WHEN q.query_source.notebook_id IS NOT NULL THEN 'NOTEBOOK'
        ELSE 'OTHER_OR_UNATTRIBUTED' END AS source_class,
   -- Preserve full selected source IDs: precedence above is a display label, not causal order.
   CASE WHEN q.statement_type IN ('SHOW','DESCRIBE','EXPLAIN','USE','SET')
             OR lower(coalesce(q.client_application,'')) LIKE '%collate%'
        THEN TRUE ELSE FALSE END AS metadata_or_control_candidate
 FROM ifbi_wr_queries_raw q CROSS JOIN ifbi_wr_config c
 QUALIFY row_number() OVER(PARTITION BY q.statement_id ORDER BY q.update_time DESC)=1
)
SELECT p.*,
 CASE WHEN dayofweek(local_request_start) BETWEEN 2 AND 6
       AND hour(local_request_start)>=c.business_start_hour AND hour(local_request_start)<c.business_end_hour
      THEN 'BUSINESS_HOURS' ELSE 'OFF_PEAK' END AS request_start_period,
 CASE WHEN execution_status='FINISHED' AND from_result_cache=FALSE
       AND metadata_or_control_candidate=FALSE AND end_time IS NOT NULL
       AND execution_seconds BETWEEN 0 AND c.small_execution_seconds
       AND read_bytes BETWEEN 0 AND c.small_read_bytes
       AND shuffle_read_bytes BETWEEN 0 AND c.small_shuffle_bytes
       AND written_bytes BETWEEN 0 AND c.small_written_bytes
       AND spilled_local_bytes=0 AND queue_seconds BETWEEN 0 AND c.small_queue_seconds
      THEN TRUE ELSE FALSE END AS lightweight_benchmark_candidate
FROM prepared p CROSS JOIN ifbi_wr_config c
WHERE request_end>request_start;

-- COMMAND ----------
-- Q03 EVENT ADAPTER. Last known pre-window state is retained; unknown states are not invented.
-- 400-day bounded history supports predecessor lookup. Missing predecessor means unknown coverage.
CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_event_points AS
SELECT e.warehouse_id,e.event_time,
 CASE WHEN count(DISTINCT e.event_type)=1
        AND count(DISTINCT coalesce(CAST(e.cluster_count AS STRING),'NULL'))=1
      THEN max(e.event_type) ELSE 'UNKNOWN_CONFLICTING_EVENT' END AS event_type,
 CASE WHEN count(DISTINCT e.event_type)=1
        AND count(DISTINCT coalesce(CAST(e.cluster_count AS STRING),'NULL'))=1
      THEN max(e.cluster_count) ELSE CAST(NULL AS INT) END AS cluster_count
FROM system.compute.warehouse_events e CROSS JOIN ifbi_wr_config c
WHERE CAST(e.workspace_id AS STRING)=c.workspace_id
  AND e.event_time>=timestampadd(DAY,-400,c.analysis_start_utc) AND e.event_time<c.analysis_end_utc
  AND (c.warehouse_id_filter IS NULL OR e.warehouse_id=c.warehouse_id_filter)
GROUP BY e.warehouse_id,e.event_time;

CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_event_segments AS
WITH keep_points AS (
 SELECT e.* FROM ifbi_wr_event_points e CROSS JOIN ifbi_wr_config c WHERE e.event_time>=c.analysis_start_utc
 UNION ALL
 SELECT e.* FROM ifbi_wr_event_points e CROSS JOIN ifbi_wr_config c WHERE e.event_time<c.analysis_start_utc
 QUALIFY row_number() OVER(PARTITION BY e.warehouse_id ORDER BY e.event_time DESC)=1
), edges AS (
 SELECT e.*,lead(event_time) OVER(PARTITION BY warehouse_id ORDER BY event_time) AS next_event_time
 FROM keep_points e
)
SELECT warehouse_id,greatest(event_time,c.analysis_start_utc) AS segment_start,
 least(coalesce(next_event_time,c.analysis_end_utc),c.analysis_end_utc) AS segment_end,
 event_type,cluster_count,
 CASE WHEN event_type IN ('RUNNING','SCALED_UP','SCALED_DOWN') AND cluster_count>0
      THEN TRUE ELSE FALSE END AS observed_running
FROM edges CROSS JOIN ifbi_wr_config c
WHERE least(coalesce(next_event_time,c.analysis_end_utc),c.analysis_end_utc)>greatest(event_time,c.analysis_start_utc);

CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_scope AS
SELECT warehouse_id FROM ifbi_wr_inventory
UNION SELECT warehouse_id FROM ifbi_wr_queries
UNION SELECT warehouse_id FROM ifbi_wr_event_segments;

-- COMMAND ----------
-- Q04 COVERAGE. No rows / unreadable source is NOT a healthy zero or evidence of zero activity.
WITH qs AS (
 SELECT compute.warehouse_id AS warehouse_id,count(*) AS raw_statements,
   count_if(end_time IS NULL) AS incomplete_statements,
   count_if(end_time<start_time) AS invalid_time_statements,
   count(*)-count(DISTINCT statement_id) AS duplicate_statement_rows,
   min(start_time) AS earliest_request,max(end_time) AS latest_completed_request
 FROM ifbi_wr_queries_raw GROUP BY compute.warehouse_id
), es AS (
 SELECT warehouse_id,
   sum(timestampdiff(MICROSECOND,segment_start,segment_end))/3600000000.0 AS event_covered_hours,
   sum(CASE WHEN observed_running THEN timestampdiff(MICROSECOND,segment_start,segment_end) ELSE 0 END)/3600000000.0 AS observed_running_hours,
   sum(CASE WHEN event_type IN ('STARTING','STOPPING') THEN timestampdiff(MICROSECOND,segment_start,segment_end) ELSE 0 END)/3600000000.0 AS startup_shutdown_hours_excluded_from_idle,
   count_if(event_type LIKE 'UNKNOWN%' OR (event_type IN ('RUNNING','SCALED_UP','SCALED_DOWN') AND NOT observed_running)) AS unknown_segments
 FROM ifbi_wr_event_segments GROUP BY warehouse_id
)
SELECT s.warehouse_id,i.warehouse_name,i.delete_time,
 q.raw_statements,q.incomplete_statements,q.invalid_time_statements,q.duplicate_statement_rows,
 q.earliest_request,q.latest_completed_request,e.* EXCEPT(warehouse_id),
 timestampdiff(HOUR,c.analysis_start_utc,c.analysis_end_utc) AS requested_window_hours,
 CASE WHEN coalesce(q.raw_statements,0)=0 THEN 'NO_QUERY_RECORDS_REVIEW_COVERAGE'
      WHEN coalesce(q.incomplete_statements,0)>0 OR coalesce(q.invalid_time_statements,0)>0 OR coalesce(q.duplicate_statement_rows,0)>0 THEN 'QUERY_DATA_REVIEW_REQUIRED'
      WHEN coalesce(e.event_covered_hours,0)<timestampdiff(HOUR,c.analysis_start_utc,c.analysis_end_utc)-0.001
        OR coalesce(e.unknown_segments,0)>0 THEN 'EVENT_COVERAGE_REVIEW_REQUIRED'
      ELSE 'SOURCES_PRESENT_NOT_A_COMPLETENESS_CERTIFICATION' END AS assessment_status
FROM ifbi_wr_scope s CROSS JOIN ifbi_wr_config c
LEFT JOIN ifbi_wr_inventory i ON s.warehouse_id=i.warehouse_id
LEFT JOIN qs q ON s.warehouse_id=q.warehouse_id LEFT JOIN es e ON s.warehouse_id=e.warehouse_id
ORDER BY s.warehouse_id;

-- COMMAND ----------
-- Q05 MERGE OVERLAPPING REQUEST ENVELOPES. Running MAX, not just LAG(end), handles nesting.
CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_activity AS
WITH prior AS (
 SELECT warehouse_id,statement_id,request_start,request_end,
   max(request_end) OVER(PARTITION BY warehouse_id ORDER BY request_start,request_end,statement_id
     ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_max_end
 FROM ifbi_wr_queries
), marked AS (
 SELECT *,CASE WHEN prior_max_end IS NULL OR request_start>prior_max_end THEN 1 ELSE 0 END AS new_island FROM prior
), numbered AS (
 SELECT *,sum(new_island) OVER(PARTITION BY warehouse_id ORDER BY request_start,request_end,statement_id
   ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS island_id FROM marked
)
SELECT warehouse_id,island_id,min(request_start) AS activity_start,max(request_end) AS activity_end,
 count(*) AS requests_in_block
FROM numbered GROUP BY warehouse_id,island_id;

SELECT a.*,from_utc_timestamp(activity_start,c.business_timezone) AS activity_start_local,
 from_utc_timestamp(activity_end,c.business_timezone) AS activity_end_local,
 timestampdiff(SECOND,activity_start,activity_end)/60.0 AS request_envelope_minutes
FROM ifbi_wr_activity a CROSS JOIN ifbi_wr_config c ORDER BY warehouse_id,activity_start;

-- COMMAND ----------
-- Q06 GAPS intersected with observed RUNNING intervals. No whole-hour zero-query shortcut.
CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_gaps AS
WITH before_blocks AS (
 SELECT warehouse_id,
   coalesce(lag(activity_end) OVER(PARTITION BY warehouse_id ORDER BY activity_start),c.analysis_start_utc) AS gap_start,
   activity_start AS gap_end,
   lag(activity_end) OVER(PARTITION BY warehouse_id ORDER BY activity_start) AS last_request_end,
   activity_start AS next_request_start,
   CASE WHEN lag(activity_end) OVER(PARTITION BY warehouse_id ORDER BY activity_start) IS NULL
     THEN 'LEFT_CENSORED' ELSE 'BETWEEN_REQUEST_BLOCKS' END AS gap_kind
 FROM ifbi_wr_activity CROSS JOIN ifbi_wr_config c
), tails AS (
 SELECT s.warehouse_id,coalesce(max(a.activity_end),c.analysis_start_utc) AS gap_start,
   c.analysis_end_utc AS gap_end,max(a.activity_end) AS last_request_end,
   CAST(NULL AS TIMESTAMP) AS next_request_start,
   CASE WHEN count(a.island_id)=0 THEN 'NO_REQUESTS_IN_WINDOW' ELSE 'RIGHT_CENSORED' END AS gap_kind
 FROM ifbi_wr_scope s CROSS JOIN ifbi_wr_config c LEFT JOIN ifbi_wr_activity a ON s.warehouse_id=a.warehouse_id
 GROUP BY s.warehouse_id,c.analysis_start_utc,c.analysis_end_utc
)
SELECT * FROM before_blocks WHERE gap_end>gap_start
UNION ALL SELECT * FROM tails WHERE gap_end>gap_start;

CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_gap_segments AS
SELECT g.*,e.segment_start,e.segment_end,e.cluster_count,
 greatest(g.gap_start,e.segment_start) AS no_request_start,
 least(g.gap_end,e.segment_end) AS no_request_end
FROM ifbi_wr_gaps g JOIN ifbi_wr_event_segments e
 ON g.warehouse_id=e.warehouse_id AND e.observed_running
 AND g.gap_start<e.segment_end AND g.gap_end>e.segment_start;

SELECT warehouse_id,gap_start,gap_end,gap_kind,
 round(timestampdiff(MICROSECOND,gap_start,gap_end)/60000000.0,2) AS demand_gap_minutes,
 round(sum(timestampdiff(MICROSECOND,no_request_start,no_request_end))/60000000.0,2) AS observed_running_no_request_minutes,
 round(sum(timestampdiff(MICROSECOND,no_request_start,no_request_end)*cluster_count)/60000000.0,2) AS observed_no_request_cluster_minutes,
 from_utc_timestamp(gap_start,c.business_timezone) AS gap_start_local
FROM ifbi_wr_gap_segments CROSS JOIN ifbi_wr_config c
GROUP BY warehouse_id,gap_start,gap_end,gap_kind,c.business_timezone
ORDER BY observed_no_request_cluster_minutes DESC;

-- COMMAND ----------
-- Q07 WAREHOUSE SUMMARY. Request-covered wall time != sum of query/task durations or CPU use.
WITH r AS (
 SELECT warehouse_id,sum(timestampdiff(MICROSECOND,segment_start,segment_end))/3600000000.0 AS running_hours,
   sum(timestampdiff(MICROSECOND,segment_start,segment_end)*cluster_count)/3600000000.0 AS running_cluster_hours
 FROM ifbi_wr_event_segments WHERE observed_running GROUP BY warehouse_id
), n AS (
 SELECT warehouse_id,sum(timestampdiff(MICROSECOND,no_request_start,no_request_end))/3600000000.0 AS no_request_hours,
   sum(timestampdiff(MICROSECOND,no_request_start,no_request_end)*cluster_count)/3600000000.0 AS no_request_cluster_hours
 FROM ifbi_wr_gap_segments GROUP BY warehouse_id
)
SELECT r.warehouse_id,i.warehouse_name,i.warehouse_size AS current_size,
 round(r.running_hours,2) AS observed_running_hours,
 round(r.running_hours-coalesce(n.no_request_hours,0),2) AS request_covered_running_hours,
 round(coalesce(n.no_request_hours,0),2) AS no_recorded_request_hours,
 round(100.0*coalesce(n.no_request_hours,0)/nullif(r.running_hours,0),2) AS no_recorded_request_pct,
 round(r.running_cluster_hours,2) AS observed_running_cluster_hours,
 round(coalesce(n.no_request_cluster_hours,0),2) AS no_request_cluster_hours,
 'SCREENING_ONLY_RECONCILE_BILLING_AND_Q04' AS interpretation
FROM r LEFT JOIN n ON r.warehouse_id=n.warehouse_id LEFT JOIN ifbi_wr_inventory i ON r.warehouse_id=i.warehouse_id
ORDER BY no_request_cluster_hours DESC;

-- COMMAND ----------
-- Q08 60 -> 30 MINUTES: gross opportunity in actually observed running gaps only.
-- As-of configuration is required. Unknown configs, non-PRO, and non-60-minute gaps are excluded.
-- This does NOT simulate connection-triggered wakeups, queue policy, cold caches or actual savings.
CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_gap_config AS
SELECT g.*,w.warehouse_type,w.warehouse_size,w.auto_stop_minutes,
 w.delete_time AS config_delete_time,c.baseline_auto_stop_minutes,c.candidate_auto_stop_minutes
FROM ifbi_wr_gaps g CROSS JOIN ifbi_wr_config c
LEFT JOIN system.compute.warehouses w ON CAST(w.workspace_id AS STRING)=c.workspace_id
 AND w.warehouse_id=g.warehouse_id AND w.change_time<=g.gap_start
QUALIFY row_number() OVER(PARTITION BY g.warehouse_id,g.gap_start ORDER BY w.change_time DESC)=1;

CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_stop_scenario AS
WITH eligible AS (
 SELECT *,timestampadd(MINUTE,candidate_auto_stop_minutes,last_request_end) AS candidate_stop,
   least(timestampadd(MINUTE,baseline_auto_stop_minutes,last_request_end),gap_end) AS baseline_idle_end
 FROM ifbi_wr_gap_config
 WHERE last_request_end IS NOT NULL AND warehouse_type='PRO' AND config_delete_time IS NULL
   AND auto_stop_minutes=baseline_auto_stop_minutes
   AND candidate_auto_stop_minutes>=10 AND candidate_auto_stop_minutes<baseline_auto_stop_minutes
), overlaps AS (
 SELECT g.*,e.cluster_count,
   greatest(g.candidate_stop,e.segment_start) AS overlap_start,
   least(g.baseline_idle_end,e.segment_end) AS overlap_end
 FROM eligible g JOIN ifbi_wr_event_segments e ON g.warehouse_id=e.warehouse_id AND e.observed_running
   AND e.segment_start<g.baseline_idle_end AND e.segment_end>g.candidate_stop
 WHERE g.baseline_idle_end>g.candidate_stop
)
SELECT warehouse_id,warehouse_size,gap_start,gap_end,gap_kind,next_request_start,
 sum(timestampdiff(MICROSECOND,overlap_start,overlap_end))/3600000000.0 AS gross_avoidable_running_hours,
 sum(timestampdiff(MICROSECOND,overlap_start,overlap_end)*cluster_count)/3600000000.0 AS gross_avoidable_cluster_hours,
 CASE WHEN next_request_start IS NULL THEN CAST(NULL AS INT)
      WHEN next_request_start<timestampadd(MINUTE,baseline_auto_stop_minutes,last_request_end) THEN 1 ELSE 0 END AS potential_additional_restart
FROM overlaps GROUP BY warehouse_id,warehouse_size,gap_start,gap_end,gap_kind,next_request_start,
 baseline_auto_stop_minutes,last_request_end;

SELECT warehouse_id,warehouse_size AS as_of_gap_size,count(*) AS qualifying_gaps,
 round(sum(gross_avoidable_running_hours),2) AS gross_avoidable_running_hours,
 round(sum(gross_avoidable_cluster_hours),2) AS gross_avoidable_cluster_hours,
 sum(coalesce(potential_additional_restart,0)) AS potential_additional_restarts,
 count_if(potential_additional_restart IS NULL) AS end_censored_restart_outcomes,
 'GROSS_SCREENING_BEFORE_STARTUP_AND_WAKEUPS_NOT_A_SAVINGS_FORECAST' AS interpretation
FROM ifbi_wr_stop_scenario GROUP BY warehouse_id,warehouse_size ORDER BY gross_avoidable_cluster_hours DESC;

-- COMMAND ----------
-- Q09 OPTIONAL MONEY INPUT. Keep NULL until Finance validates rates for this exact size/warehouse.
-- Include AWS per-cluster compute rate only when validated; omit AWS here and report DBU-only otherwise.
CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_verified_rates AS
SELECT 'REPLACE_WAREHOUSE_ID' AS warehouse_id,'MEDIUM' AS warehouse_size,
 CAST(NULL AS DOUBLE) AS verified_dbu_per_cluster_hour,
 CAST(NULL AS DOUBLE) AS verified_usd_per_dbu,
 CAST(NULL AS DOUBLE) AS verified_aws_usd_per_cluster_hour;

SELECT s.warehouse_id,s.warehouse_size,sum(s.gross_avoidable_cluster_hours) AS gross_avoidable_cluster_hours,
 CASE WHEN r.verified_dbu_per_cluster_hour>0 AND r.verified_usd_per_dbu>=0
      THEN round(sum(s.gross_avoidable_cluster_hours)*r.verified_dbu_per_cluster_hour*r.verified_usd_per_dbu,2) END AS gross_dbu_charge_opportunity_usd,
 CASE WHEN r.verified_aws_usd_per_cluster_hour>=0
      THEN round(sum(s.gross_avoidable_cluster_hours)*r.verified_aws_usd_per_cluster_hour,2) END AS gross_aws_compute_opportunity_usd,
 'ASSUMED_RATES_NOT_REALIZED_SAVINGS_EXCLUDES_EXTRA_STARTS_AND_OTHER_AWS_COSTS' AS interpretation
FROM ifbi_wr_stop_scenario s LEFT JOIN ifbi_wr_verified_rates r
 ON s.warehouse_id=r.warehouse_id AND s.warehouse_size=r.warehouse_size
GROUP BY s.warehouse_id,s.warehouse_size,r.verified_dbu_per_cluster_hour,r.verified_usd_per_dbu,r.verified_aws_usd_per_cluster_hour;

-- COMMAND ----------
-- Q10 ACTIVITY BY LOCAL HOUR AND DAY. Request-start cohorts, not time-sliced utilization.
SELECT warehouse_id,date_format(local_request_start,'yyyy-MM-dd') AS local_date,
 dayofweek(local_request_start) AS local_day_number,hour(local_request_start) AS local_hour,
 request_start_period,count(*) AS requests,count(DISTINCT executed_by) AS distinct_actors,
 count_if(execution_status='FAILED') AS failed_requests,count_if(from_result_cache) AS cached_requests,
 round(percentile_approx(total_seconds,0.95),2) AS p95_request_seconds,
 round(percentile_approx(queue_seconds,0.95),2) AS p95_queue_seconds,
 round(sum(coalesce(execution_seconds,0)),2) AS summed_execution_seconds_not_wall_time
FROM ifbi_wr_queries GROUP BY warehouse_id,date_format(local_request_start,'yyyy-MM-dd'),
 dayofweek(local_request_start),hour(local_request_start),request_start_period
ORDER BY warehouse_id,local_date,local_hour;

-- COMMAND ----------
-- Q10B Peak simultaneous request envelopes: includes waiting/compilation/fetch proxy,
-- so this is admission demand context, NOT simultaneous executing queries or CPU utilization.
WITH endpoints AS (
 SELECT warehouse_id,request_start AS point_time,1 AS delta FROM ifbi_wr_queries
 UNION ALL SELECT warehouse_id,request_end AS point_time,-1 AS delta FROM ifbi_wr_queries
), points AS (
 SELECT warehouse_id,point_time,sum(delta) AS delta FROM endpoints GROUP BY warehouse_id,point_time
), counts AS (
 SELECT warehouse_id,point_time,sum(delta) OVER(PARTITION BY warehouse_id ORDER BY point_time
  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS active_request_envelopes FROM points
)
SELECT warehouse_id,max(active_request_envelopes) AS peak_simultaneous_request_envelopes,
 'DEMAND_CONTEXT_NOT_EXECUTING_QUERY_CONCURRENCY' AS interpretation
FROM counts GROUP BY warehouse_id;

-- COMMAND ----------
-- Q11 EXACT HOURLY INTERSECTIONS of observed running and request-covered envelopes.
-- UTC bins avoid DST duplicate-hour collisions. Local timestamps are display labels only.
CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_hours AS
SELECT explode(sequence(date_trunc('HOUR',c.analysis_start_utc),
 date_trunc('HOUR',timestampadd(MICROSECOND,-1,c.analysis_end_utc)),INTERVAL 1 HOUR)) AS hour_start
FROM ifbi_wr_config c;

CREATE OR REPLACE TEMPORARY VIEW ifbi_wr_hourly_running AS
SELECT e.warehouse_id,h.hour_start,
 sum(timestampdiff(MICROSECOND,greatest(e.segment_start,h.hour_start),least(e.segment_end,timestampadd(HOUR,1,h.hour_start))))/60000000.0 AS running_minutes,
 sum(timestampdiff(MICROSECOND,greatest(e.segment_start,h.hour_start),least(e.segment_end,timestampadd(HOUR,1,h.hour_start)))*e.cluster_count)/60000000.0 AS running_cluster_minutes
FROM ifbi_wr_event_segments e JOIN ifbi_wr_hours h ON e.observed_running
 AND e.segment_start<timestampadd(HOUR,1,h.hour_start) AND e.segment_end>h.hour_start
GROUP BY e.warehouse_id,h.hour_start;

WITH n AS (
 SELECT e.warehouse_id,h.hour_start,
 sum(timestampdiff(MICROSECOND,greatest(e.no_request_start,h.hour_start),least(e.no_request_end,timestampadd(HOUR,1,h.hour_start))))/60000000.0 AS no_request_minutes
 FROM ifbi_wr_gap_segments e JOIN ifbi_wr_hours h
 ON e.no_request_start<timestampadd(HOUR,1,h.hour_start) AND e.no_request_end>h.hour_start
 GROUP BY e.warehouse_id,h.hour_start
)
SELECT r.warehouse_id,r.hour_start AS hour_start_utc,from_utc_timestamp(r.hour_start,c.business_timezone) AS hour_start_local,
 round(r.running_minutes,2) AS running_minutes,
 round(r.running_minutes-coalesce(n.no_request_minutes,0),2) AS request_covered_running_minutes,
 round(coalesce(n.no_request_minutes,0),2) AS no_request_minutes,
 round(r.running_cluster_minutes,2) AS running_cluster_minutes
FROM ifbi_wr_hourly_running r CROSS JOIN ifbi_wr_config c LEFT JOIN n
 ON r.warehouse_id=n.warehouse_id AND r.hour_start=n.hour_start ORDER BY r.warehouse_id,r.hour_start;

-- COMMAND ----------
-- Q12 OFF-PEAK ACTORS AND WORKLOADS. Selected source IDs remain available together.
SELECT warehouse_id,executed_by,client_application,source_class,job_id,dashboard_id,legacy_dashboard_id,
 genie_space_id,alert_id,notebook_id,count(*) AS off_peak_requests,
 count(DISTINCT CAST(local_request_start AS DATE)) AS active_local_dates,
 round(percentile_approx(execution_seconds,0.95),2) AS p95_execution_seconds,
 round(percentile_approx(total_seconds,0.95),2) AS p95_request_seconds,
 count_if(from_result_cache) AS cached_requests,count_if(metadata_or_control_candidate) AS metadata_control_requests,
 count_if(lightweight_benchmark_candidate) AS lightweight_candidates,
 sum(coalesce(read_bytes,0)) AS cumulative_read_bytes_not_unique_dataset_size,
 min(local_request_start) AS first_local_request,max(local_request_start) AS last_local_request
FROM ifbi_wr_queries WHERE request_start_period='OFF_PEAK'
GROUP BY warehouse_id,executed_by,client_application,source_class,job_id,dashboard_id,legacy_dashboard_id,
 genie_space_id,alert_id,notebook_id ORDER BY off_peak_requests DESC;

-- COMMAND ----------
-- Q13 SMALL-WORKLOAD COHORTS. Fast on Medium is NOT proof of equivalent performance on Small.
-- Unknown metrics and cached results cannot qualify as lightweight benchmark evidence.
SELECT warehouse_id,request_start_period,executed_by,client_application,source_class,job_id,dashboard_id,
 alert_id,genie_space_id,count(*) AS requests,
 count_if(lightweight_benchmark_candidate) AS lightweight_candidate_requests,
 round(100.0*count_if(lightweight_benchmark_candidate)/count(*),2) AS lightweight_candidate_pct,
 count_if(from_result_cache) AS cached_requests,
 count_if(execution_status<>'FINISHED') AS non_success_requests,
 count_if(execution_seconds IS NULL OR read_bytes IS NULL OR shuffle_read_bytes IS NULL
   OR written_bytes IS NULL OR spilled_local_bytes IS NULL OR queue_seconds IS NULL OR from_result_cache IS NULL) AS missing_metric_requests,
 round(percentile_approx(execution_seconds,0.95),2) AS p95_execution_seconds,
 round(percentile_approx(queue_seconds,0.95),2) AS p95_queue_seconds,
 max(read_bytes) AS max_statement_read_bytes,max(spilled_local_bytes) AS max_statement_spill_bytes,
 'BENCHMARK_CANDIDATE_ONLY_NO_AUTOMATIC_ROUTING_OR_DOWNSIZING' AS recommendation_status
FROM ifbi_wr_queries CROSS JOIN ifbi_wr_config c
GROUP BY warehouse_id,request_start_period,executed_by,client_application,source_class,job_id,dashboard_id,
 alert_id,genie_space_id,c.minimum_cohort_statements
HAVING count(*)>=c.minimum_cohort_statements ORDER BY lightweight_candidate_pct DESC,requests DESC;

-- COMMAND ----------
-- Q14 FREQUENT SHORT REQUESTS: candidates to review for metadata/refresh schedule consolidation.
WITH p AS (
 SELECT *,lag(start_time) OVER(PARTITION BY warehouse_id,executed_by,coalesce(client_application,''),
   source_class,coalesce(job_id,''),coalesce(dashboard_id,''),coalesce(alert_id,''),coalesce(genie_space_id,''),
   coalesce(notebook_id,'') ORDER BY start_time,statement_id) AS previous_start
 FROM ifbi_wr_queries
)
SELECT warehouse_id,executed_by,client_application,source_class,job_id,dashboard_id,alert_id,genie_space_id,notebook_id,
 count(*) AS requests,count_if(execution_seconds<=10) AS short_requests,
 count_if(metadata_or_control_candidate) AS metadata_control_requests,
 round(percentile_approx(timestampdiff(SECOND,previous_start,start_time)/60.0,0.5),2) AS median_interarrival_minutes,
 count_if(timestampdiff(SECOND,previous_start,start_time)>0
   AND timestampdiff(SECOND,previous_start,start_time)<c.candidate_auto_stop_minutes*60) AS positive_interarrivals_below_candidate_timeout,
 'TIMING_PATTERN_ONLY_REVIEW_PURPOSE_FRESHNESS_AND_OTHER_CONCURRENT_WORK' AS interpretation
FROM p CROSS JOIN ifbi_wr_config c
GROUP BY warehouse_id,executed_by,client_application,source_class,job_id,dashboard_id,alert_id,genie_space_id,notebook_id
HAVING count(*)>=20 ORDER BY positive_interarrivals_below_candidate_timeout DESC;

-- COMMAND ----------
-- Q15 LIKELY FIRST REQUESTS AFTER A START. Timing correlation is not proof of the triggering actor.
WITH starts AS (
 SELECT e.warehouse_id,e.event_time AS startup_time,
   lead(e.event_time) OVER(PARTITION BY e.warehouse_id ORDER BY e.event_time) AS next_startup
 FROM ifbi_wr_event_points e CROSS JOIN ifbi_wr_config c
 WHERE e.event_type='STARTING' AND e.event_time>=c.analysis_start_utc
), candidates AS (
 SELECT s.warehouse_id,s.startup_time,q.statement_id,q.start_time,q.executed_by,q.client_application,
   q.source_class,q.job_id,q.dashboard_id,q.alert_id,q.provisioning_seconds,
   row_number() OVER(PARTITION BY s.warehouse_id,s.startup_time ORDER BY
     CASE WHEN q.start_time IS NULL THEN 1 ELSE 0 END,q.start_time,q.statement_id) AS rn
 FROM starts s LEFT JOIN ifbi_wr_queries q ON s.warehouse_id=q.warehouse_id
   AND q.start_time>=timestampadd(MINUTE,-5,s.startup_time)
   AND q.start_time<timestampadd(MINUTE,30,s.startup_time)
   AND (s.next_startup IS NULL OR q.start_time<s.next_startup)
)
SELECT * EXCEPT(rn),'FIRST_NEARBY_REQUEST_NOT_PROVEN_START_CAUSE' AS attribution_status
FROM candidates WHERE rn=1 ORDER BY warehouse_id,startup_time;

-- COMMAND ----------
-- Q16 ACTUAL OBSERVED ROUTING. Does not establish CURRENT configured routing or permissions.
SELECT source_class,job_id,dashboard_id,legacy_dashboard_id,alert_id,genie_space_id,notebook_id,
 collect_set(warehouse_id) AS observed_warehouse_ids,count(DISTINCT warehouse_id) AS warehouse_count,
 count(*) AS observed_requests,min(start_time) AS first_request,max(start_time) AS last_request
FROM ifbi_wr_queries
GROUP BY source_class,job_id,dashboard_id,legacy_dashboard_id,alert_id,genie_space_id,notebook_id
ORDER BY observed_requests DESC;

-- COMMAND ----------
-- Q17 HISTORICAL SETTINGS: do not assume the latest size/auto-stop applied all month.
SELECT w.warehouse_id,w.warehouse_name,w.warehouse_type,w.warehouse_size,w.min_clusters,w.max_clusters,
 w.auto_stop_minutes,w.change_time,w.delete_time
FROM system.compute.warehouses w CROSS JOIN ifbi_wr_config c
WHERE CAST(w.workspace_id AS STRING)=c.workspace_id
 AND (c.warehouse_id_filter IS NULL OR w.warehouse_id=c.warehouse_id_filter)
 AND w.change_time>=c.analysis_start_utc AND w.change_time<c.analysis_end_utc
ORDER BY w.warehouse_id,w.change_time;

-- COMMAND ----------
-- Q18 PRESENTATION RECOMMENDATIONS: proposed actions, not generated incident claims.
SELECT * FROM VALUES
 ('P1','Validate paid no-request periods','Q04,Q06,Q07,Q11','Platform / FinOps','Reconcile event coverage and billed usage; no claim that no query means CPU idle.'),
 ('P2','Pilot 60-to-30-minute auto-stop','Q08,Q09,Q15','Platform / BI owners','Keep size and schedules fixed; measure billed cost, starts, cold latency and deadlines.'),
 ('P2','Review recurring metadata and refresh activity','Q12,Q14','Collate / dashboard / monitoring owners','Consolidate noncritical work where freshness permits; preserve critical alerts.'),
 ('P2','Benchmark a smaller approved SQL execution route','Q10,Q12,Q13','Platform / workload owners','Validate correctness, cache effects, peak concurrency and complete cost; do not move solely by time of day.'),
 ('P1','Review effective warehouse permissions','Admin collector','Platform / IAM','Separate general ad hoc access from larger workload capacity; account for groups and run-as identities.'),
 ('P2','Control configured workload placement','Q16 + Admin collector','Platform / CI/CD owners','Bind approved warehouse IDs in jobs and dashboards; restrict edits and review drift.'),
 ('P3','Evaluate scheduled access rules only if required','Recommendation design','IAM / Platform','Default warehouse is guidance. Time-based routing requires automation; review exceptions, in-flight work and rollback.')
 AS recommendations(priority,recommendation,evidence,proposed_owner,acceptance);
