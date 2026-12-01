-- Databricks notebook source
-- MAGIC %md
-- MAGIC # IFBI six-month cross-region compute assessment v2.0

-- COMMAND ----------
-- START HERE — required setup
-- Import this SQL source as a notebook; each COMMAND is a separate cell. Use approved Pro SQL compute. All sources are read-only; only session views are created. Run one notebook per account/region, not one per workspace. No workspace is excluded by default. See the runbook before collection.
SET TIME ZONE 'UTC';

-- COMMAND ----------
-- cs_parameters
-- EDIT collection_region to the actual AWS region. Set lookback_months >=6. For every region use the same override_end_utc and lookback. Blank account_filter includes every accessible account. By default the end is today at 00:00 UTC, excluding the incomplete day. Defaults on 1 Dec 2026 request 1 Jun–1 Dec 2026. Values below are review thresholds, NOT approved business SLOs.
CREATE OR REPLACE TEMP VIEW cs_parameters AS
WITH inputs AS (
 SELECT
   'SET_REGION' AS collection_region,
   'SET_ACCOUNT' AS collection_account_label,
   '' AS account_filter,
   6 AS lookback_months,
   CAST(NULL AS TIMESTAMP) AS override_end_utc,
   'UTC' AS business_timezone,
   'USD' AS currency_code,
   100 AS min_screening_samples,
   5.0 AS queue_review_seconds,
   0.10 AS queued_fraction_review,
   0.05 AS spill_fraction_review,
   1.50 AS growth_ratio_review
), end_point AS (
 SELECT *,coalesce(override_end_utc,date_trunc('DAY',current_timestamp())) AS end_ts FROM inputs
)
SELECT *,CAST(add_months(to_date(end_ts),-lookback_months) AS TIMESTAMP) AS start_ts,
       greatest(CAST(add_months(to_date(end_ts),-lookback_months) AS TIMESTAMP),end_ts-INTERVAL 30 DAYS) AS recent_start_ts
FROM end_point;

-- COMMAND ----------
-- CONFIG RESULT — verify before continuing
SELECT *,
 CASE WHEN collection_account_label='SET_ACCOUNT' OR trim(collection_account_label)='' THEN 'SET_COLLECTION_ACCOUNT_LABEL'
      WHEN collection_region='SET_REGION' OR trim(collection_region)='' THEN 'SET_COLLECTION_REGION'
      WHEN lookback_months<6 THEN 'LOOKBACK_MUST_BE_AT_LEAST_6_MONTHS'
      WHEN end_ts>current_timestamp() OR start_ts>=end_ts THEN 'INVALID_WINDOW'
      ELSE 'READY' END configuration_status
FROM cs_parameters;

-- COMMAND ----------
-- PREFLIGHT system.query.history
-- Run independently. An error is a source/schema/access gap, not zero activity. Do not continue dependent reports with a stale view from another collection; clear/restart the SQL session first.
DESCRIBE TABLE system.query.history;

-- COMMAND ----------
-- PREFLIGHT system.compute.warehouses
-- Run independently. An error is a source/schema/access gap, not zero activity. Do not continue dependent reports with a stale view from another collection; clear/restart the SQL session first.
DESCRIBE TABLE system.compute.warehouses;

-- COMMAND ----------
-- PREFLIGHT system.compute.warehouse_events
-- Run independently. An error is a source/schema/access gap, not zero activity. Do not continue dependent reports with a stale view from another collection; clear/restart the SQL session first.
DESCRIBE TABLE system.compute.warehouse_events;

-- COMMAND ----------
-- PREFLIGHT system.billing.usage
-- Run independently. An error is a source/schema/access gap, not zero activity. Do not continue dependent reports with a stale view from another collection; clear/restart the SQL session first.
DESCRIBE TABLE system.billing.usage;

-- COMMAND ----------
-- PREFLIGHT system.billing.list_prices
-- Run independently. An error is a source/schema/access gap, not zero activity. Do not continue dependent reports with a stale view from another collection; clear/restart the SQL session first.
DESCRIBE TABLE system.billing.list_prices;

-- COMMAND ----------
-- cs_q_all
CREATE OR REPLACE TEMP VIEW cs_q_all AS
SELECT s.* FROM system.query.history s CROSS JOIN cs_parameters p
WHERE (p.account_filter='' OR s.account_id=p.account_filter) AND (start_time>=p.start_ts AND start_time<p.end_ts);

-- COMMAND ----------
-- cs_q
CREATE OR REPLACE TEMP VIEW cs_q AS
SELECT s.*,
 get_json_object(to_json(compute),'$.warehouse_id') AS cs_warehouse_id,
 CASE WHEN end_time IS NOT NULL AND end_time<=p.end_ts THEN true ELSE false END AS cs_completed_in_window
FROM cs_q_all s CROSS JOIN cs_parameters p;

-- COMMAND ----------
-- cs_q_overlap
CREATE OR REPLACE TEMP VIEW cs_q_overlap AS
SELECT s.* FROM system.query.history s CROSS JOIN cs_parameters p
WHERE (p.account_filter='' OR s.account_id=p.account_filter) AND (start_time<p.end_ts AND end_time>p.start_ts AND end_time IS NOT NULL);

-- COMMAND ----------
-- cs_wh_history
CREATE OR REPLACE TEMP VIEW cs_wh_history AS
SELECT s.* FROM system.compute.warehouses s CROSS JOIN cs_parameters p
WHERE (p.account_filter='' OR s.account_id=p.account_filter) AND (change_time<p.end_ts);

-- COMMAND ----------
-- cs_wh
CREATE OR REPLACE TEMP VIEW cs_wh AS
SELECT s.* FROM cs_wh_history s
QUALIFY row_number() OVER(PARTITION BY account_id,workspace_id,warehouse_id ORDER BY change_time DESC)=1;

-- COMMAND ----------
-- cs_events_all
CREATE OR REPLACE TEMP VIEW cs_events_all AS
SELECT s.* FROM system.compute.warehouse_events s CROSS JOIN cs_parameters p
WHERE (p.account_filter='' OR s.account_id=p.account_filter) AND (event_time<p.end_ts);

-- COMMAND ----------
-- cs_usage
CREATE OR REPLACE TEMP VIEW cs_usage AS
SELECT s.* FROM system.billing.usage s CROSS JOIN cs_parameters p
WHERE (p.account_filter='' OR s.account_id=p.account_filter) AND (usage_date>=to_date(p.start_ts) AND usage_date<to_date(p.end_ts));

-- COMMAND ----------
-- D01 — Source coverage and empty-source checks
-- Always returns four rows when sources are accessible. Zero means no observations in scope. An early observed timestamp does not prove continuous delivery; a late first timestamp can mean a new workspace, no early activity or missing history. Missing historical data cannot be recreated by widening the SQL filter.
CREATE OR REPLACE TEMP VIEW cs_report_d01 AS
SELECT 'QUERY_HISTORY' AS source,
 count(*) observed_rows,min(start_time) first_observed,max(start_time) last_observed,
 count(DISTINCT account_id) observed_accounts,count(DISTINCT workspace_id) observed_workspaces
FROM cs_q_all
UNION ALL
SELECT 'WAREHOUSE_CONFIG',count(*),min(change_time),max(change_time),count(DISTINCT account_id),count(DISTINCT workspace_id)
FROM cs_wh_history
UNION ALL
SELECT 'WAREHOUSE_EVENTS_IN_WINDOW',count(*),min(event_time),max(event_time),count(DISTINCT account_id),count(DISTINCT workspace_id)
FROM cs_events_all CROSS JOIN cs_parameters p WHERE event_time>=p.start_ts
UNION ALL
SELECT 'BILLING_ACCOUNT_GLOBAL',count(*),min(usage_start_time),max(usage_start_time),count(DISTINCT account_id),count(DISTINCT workspace_id)
FROM cs_usage;

-- COMMAND ----------
-- D01 RESULT — Source coverage and empty-source checks
-- Always returns four rows when sources are accessible. Zero means no observations in scope. An early observed timestamp does not prove continuous delivery; a late first timestamp can mean a new workspace, no early activity or missing history. Missing historical data cannot be recreated by widening the SQL filter.
SELECT * FROM cs_report_d01;

-- COMMAND ----------
-- D02 — Monthly source presence including zero months
CREATE OR REPLACE TEMP VIEW cs_report_d02 AS
WITH months AS (
 SELECT explode(sequence(date_trunc('MONTH',start_ts),date_trunc('MONTH',end_ts-INTERVAL 1 SECOND),INTERVAL 1 MONTH)) AS month_utc
 FROM cs_parameters
), q AS (SELECT date_trunc('MONTH',start_time) month_utc,count(*) n FROM cs_q GROUP BY 1),
e AS (SELECT date_trunc('MONTH',event_time) month_utc,count(*) n FROM cs_events_all CROSS JOIN cs_parameters p
      WHERE event_time>=p.start_ts GROUP BY 1),
b AS (SELECT date_trunc('MONTH',usage_date) month_utc,count(*) n FROM cs_usage GROUP BY 1)
SELECT m.month_utc,coalesce(q.n,0) query_records,coalesce(e.n,0) warehouse_event_records,coalesce(b.n,0) global_billing_records
FROM months m LEFT JOIN q USING(month_utc) LEFT JOIN e USING(month_utc) LEFT JOIN b USING(month_utc)
ORDER BY month_utc;

-- COMMAND ----------
-- D02 RESULT — Monthly source presence including zero months
SELECT * FROM cs_report_d02;

-- COMMAND ----------
-- D03 — Observed workspaces and source reconciliation
-- Billing-only workspaces can be in other regions. This is an observed footprint, not an authoritative workspace inventory. Map environments/owners in the workload register. Do not infer DEV/PRD from names alone.
CREATE OR REPLACE TEMP VIEW cs_report_d03 AS
WITH evidence AS (
 SELECT account_id,CAST(workspace_id AS STRING) workspace_id,'QUERY' source,count(*) n FROM cs_q GROUP BY 1,2
 UNION ALL
 SELECT account_id,CAST(workspace_id AS STRING),'WAREHOUSE_CONFIG',count(*) FROM cs_wh GROUP BY 1,2
 UNION ALL
 SELECT account_id,CAST(workspace_id AS STRING),'GLOBAL_BILLING',count(*) FROM cs_usage GROUP BY 1,2
)
SELECT account_id,workspace_id,
 sum(CASE WHEN source='QUERY' THEN n ELSE 0 END) regional_query_records,
 sum(CASE WHEN source='WAREHOUSE_CONFIG' THEN n ELSE 0 END) regional_warehouse_records,
 sum(CASE WHEN source='GLOBAL_BILLING' THEN n ELSE 0 END) global_billing_records
FROM evidence GROUP BY 1,2;

-- COMMAND ----------
-- D03 RESULT — Observed workspaces and source reconciliation
-- Billing-only workspaces can be in other regions. This is an observed footprint, not an authoritative workspace inventory. Map environments/owners in the workload register. Do not infer DEV/PRD from names alone.
SELECT * FROM cs_report_d03;

-- COMMAND ----------
-- W01 — Warehouse configuration at assessment cutoff
-- SCD latest-before-cutoff is chosen before checking deletion. Deleted warehouses remain visible with delete_time; filter only for a current-live inventory. NULL delete_time at historical cutoff is an observed configuration, not proof of current state.
CREATE OR REPLACE TEMP VIEW cs_report_w01 AS
SELECT account_id,workspace_id,warehouse_id,warehouse_name,
 warehouse_type,warehouse_size,min_clusters,max_clusters,auto_stop_minutes,tags,change_time,delete_time
FROM cs_wh;

-- COMMAND ----------
-- W01 RESULT — Warehouse configuration at assessment cutoff
-- SCD latest-before-cutoff is chosen before checking deletion. Deleted warehouses remain visible with delete_time; filter only for a current-live inventory. NULL delete_time at historical cutoff is an observed configuration, not proof of current state.
SELECT * FROM cs_report_w01;

-- COMMAND ----------
-- W02 — Warehouse configuration history
-- Use these changes for interpreting historical performance. Do not attach latest warehouse size to six months of executions and call it their historical size.
CREATE OR REPLACE TEMP VIEW cs_report_w02 AS
SELECT account_id,workspace_id,warehouse_id,change_time,delete_time,
 warehouse_type,warehouse_size,min_clusters,max_clusters,auto_stop_minutes
FROM cs_wh_history CROSS JOIN cs_parameters p WHERE change_time>=p.start_ts;

-- COMMAND ----------
-- W02 RESULT — Warehouse configuration history
-- Use these changes for interpreting historical performance. Do not attach latest warehouse size to six months of executions and call it their historical size.
SELECT * FROM cs_report_w02;

-- COMMAND ----------
-- cs_query_month
CREATE OR REPLACE TEMP VIEW cs_query_month AS
SELECT account_id,workspace_id,cs_warehouse_id warehouse_id,date_trunc('MONTH',start_time) month_utc,
 count(*) statements_started,count_if(cs_completed_in_window) terminal_records,
 count_if(cs_completed_in_window AND execution_status='FINISHED') successful,
 count_if(cs_completed_in_window AND execution_status='FAILED') failed,
 count_if(cs_completed_in_window AND execution_status='CANCELED') canceled,
 count(DISTINCT to_date(start_time)) observed_active_days,
 count_if(cs_completed_in_window AND total_duration_ms IS NOT NULL) latency_samples,
 count_if(cs_completed_in_window AND waiting_at_capacity_duration_ms IS NOT NULL) capacity_wait_samples,
 percentile_approx(CASE WHEN cs_completed_in_window AND execution_status='FINISHED' THEN total_duration_ms/1000.0 END,array(0.5,0.95,0.99)) success_latency_seconds,
 percentile_approx(CASE WHEN cs_completed_in_window THEN waiting_at_capacity_duration_ms/1000.0 END,0.95) capacity_wait_p95_seconds,
 percentile_approx(CASE WHEN cs_completed_in_window AND execution_status='FINISHED' THEN execution_duration_ms/1000.0 END,0.95) success_execution_p95_seconds,
 sum(CASE WHEN cs_completed_in_window THEN read_bytes ELSE NULL END) read_bytes,
 sum(CASE WHEN cs_completed_in_window THEN spilled_local_bytes ELSE NULL END) spilled_bytes,
 sum(CASE WHEN cs_completed_in_window THEN shuffle_read_bytes ELSE NULL END) shuffle_read_bytes
FROM cs_q GROUP BY 1,2,3,4;

-- COMMAND ----------
-- Q01 — Monthly SQL workload baseline
-- Success latency is separated from errors/cancellations. Counts include observed starts; completion metrics exclude right-censored/nonterminal rows. Percentiles are not additive across months or regions. Missing metric samples remain visible.
CREATE OR REPLACE TEMP VIEW cs_report_q01 AS
SELECT * FROM cs_query_month;

-- COMMAND ----------
-- Q01 RESULT — Monthly SQL workload baseline
-- Success latency is separated from errors/cancellations. Counts include observed starts; completion metrics exclude right-censored/nonterminal rows. Percentiles are not additive across months or regions. Missing metric samples remain visible.
SELECT * FROM cs_report_q01;

-- COMMAND ----------
-- Q02 — Client workload classes and queue pressure
-- Client names are hints, not proof of Fivetran/dbt/Power BI ownership or Import/DirectQuery mode. Confirm identities and connection configurations before choosing isolation boundaries.
CREATE OR REPLACE TEMP VIEW cs_report_q02 AS
SELECT account_id,workspace_id,cs_warehouse_id warehouse_id,
 client_application,statement_type,count(*) statements_started,
 count_if(cs_completed_in_window) terminal_records,
 percentile_approx(CASE WHEN cs_completed_in_window AND execution_status='FINISHED' THEN total_duration_ms/1000.0 END,0.95) success_latency_p95_seconds,
 percentile_approx(CASE WHEN cs_completed_in_window THEN waiting_at_capacity_duration_ms/1000.0 END,0.95) queue_p95_seconds,
 sum(CASE WHEN cs_completed_in_window THEN waiting_at_capacity_duration_ms ELSE NULL END)/1000.0 capacity_wait_seconds,
 sum(CASE WHEN cs_completed_in_window THEN execution_duration_ms ELSE NULL END)/1000.0 execution_seconds
FROM cs_q GROUP BY 1,2,3,4,5;

-- COMMAND ----------
-- Q02 RESULT — Client workload classes and queue pressure
-- Client names are hints, not proof of Fivetran/dbt/Power BI ownership or Import/DirectQuery mode. Confirm identities and connection configurations before choosing isolation boundaries.
SELECT * FROM cs_report_q02;

-- COMMAND ----------
-- Q03 — Daily local-calendar demand and latency
-- Calendar marker is not the IFBI close calendar; join owner-approved close dates before claiming financial-close contention. Business timezone is explicit, UTC by default.
CREATE OR REPLACE TEMP VIEW cs_report_q03 AS
SELECT account_id,workspace_id,cs_warehouse_id warehouse_id,
 to_date(from_utc_timestamp(start_time,p.business_timezone)) business_date,
 CASE WHEN day(to_date(from_utc_timestamp(start_time,p.business_timezone)))>=
 day(last_day(to_date(from_utc_timestamp(start_time,p.business_timezone))))-2 THEN 'LAST_3_CALENDAR_DAYS' ELSE 'OTHER_DAYS' END calendar_marker,
 count(*) statements_started,
 count_if(cs_completed_in_window AND execution_status='FAILED') failed,
 percentile_approx(CASE WHEN cs_completed_in_window AND execution_status='FINISHED' THEN total_duration_ms/1000.0 END,0.95) success_latency_p95_seconds,
 percentile_approx(CASE WHEN cs_completed_in_window THEN waiting_at_capacity_duration_ms/1000.0 END,0.95) capacity_wait_p95_seconds
FROM cs_q CROSS JOIN cs_parameters p GROUP BY 1,2,3,4,5;

-- COMMAND ----------
-- Q03 RESULT — Daily local-calendar demand and latency
-- Calendar marker is not the IFBI close calendar; join owner-approved close dates before claiming financial-close contention. Business timezone is explicit, UTC by default.
SELECT * FROM cs_report_q03;

-- COMMAND ----------
-- Q04 — Hour-of-week workload heatmap
-- Statements are attributed to start time; long queries span later hours. observed_dates counts active dates, not all possible dates; do not report statements/observed_dates as a calendar-day average.
CREATE OR REPLACE TEMP VIEW cs_report_q04 AS
SELECT account_id,workspace_id,cs_warehouse_id warehouse_id,
 dayofweek(from_utc_timestamp(start_time,p.business_timezone)) business_day_of_week,
 hour(from_utc_timestamp(start_time,p.business_timezone)) business_hour,
 client_application,count(*) statements_started,
 count(DISTINCT to_date(from_utc_timestamp(start_time,p.business_timezone))) observed_dates,
 sum(CASE WHEN cs_completed_in_window THEN execution_duration_ms ELSE NULL END)/1000.0 execution_seconds,
 sum(CASE WHEN cs_completed_in_window THEN waiting_at_capacity_duration_ms ELSE NULL END)/1000.0 capacity_wait_seconds
FROM cs_q CROSS JOIN cs_parameters p GROUP BY 1,2,3,4,5,6;

-- COMMAND ----------
-- Q04 RESULT — Hour-of-week workload heatmap
-- Statements are attributed to start time; long queries span later hours. observed_dates counts active dates, not all possible dates; do not report statements/observed_dates as a calendar-day average.
SELECT * FROM cs_report_q04;

-- COMMAND ----------
-- Q05 — Cache, scan, spill and output profile
-- Query metrics do not cover all classic Spark work. Result cache differs from IO cache. A spill screen triggers plan/layout/size investigation; it does not automatically justify upsizing.
CREATE OR REPLACE TEMP VIEW cs_report_q05 AS
SELECT account_id,workspace_id,cs_warehouse_id warehouse_id,
 count(*) completed_statements,count_if(from_result_cache) result_cache_hits,
 count_if(from_result_cache)*1.0/nullif(count(from_result_cache),0) known_result_cache_fraction,
 count_if(spilled_local_bytes>0) statements_with_spill,
 count(spilled_local_bytes) spill_metric_samples,
 sum(read_bytes) read_bytes,sum(spilled_local_bytes) spilled_bytes,sum(shuffle_read_bytes) shuffle_read_bytes,
 percentile_approx(read_bytes,array(0.5,0.95,0.99)) query_read_bytes,
 percentile_approx(produced_rows,array(0.5,0.95,0.99)) result_rows
FROM cs_q WHERE cs_completed_in_window GROUP BY 1,2,3;

-- COMMAND ----------
-- Q05 RESULT — Cache, scan, spill and output profile
-- Query metrics do not cover all classic Spark work. Result cache differs from IO cache. A spill screen triggers plan/layout/size investigation; it does not automatically justify upsizing.
SELECT * FROM cs_report_q05;

-- COMMAND ----------
-- Q07 — Representative slow-query profile IDs
-- Top 10 observed durations per resource are benchmark candidates, not a representative statistical sample. Inspect the statement IDs in IFBI query profiles; raw SQL, parameters and errors are excluded.
CREATE OR REPLACE TEMP VIEW cs_report_q07 AS
SELECT account_id,workspace_id,cs_warehouse_id warehouse_id,
 statement_id,client_application,execution_status,start_time,
 total_duration_ms/1000.0 total_seconds,execution_duration_ms/1000.0 execution_seconds,
 waiting_at_capacity_duration_ms/1000.0 capacity_wait_seconds,
 waiting_for_compute_duration_ms/1000.0 compute_wait_seconds,
 read_bytes,spilled_local_bytes,shuffle_read_bytes,produced_rows,from_result_cache
FROM cs_q WHERE cs_completed_in_window
QUALIFY row_number() OVER(PARTITION BY account_id,workspace_id,cs_warehouse_id ORDER BY total_duration_ms DESC,statement_id)<=10;

-- COMMAND ----------
-- Q07 RESULT — Representative slow-query profile IDs
-- Top 10 observed durations per resource are benchmark candidates, not a representative statistical sample. Inspect the statement IDs in IFBI query profiles; raw SQL, parameters and errors are excluded.
SELECT * FROM cs_report_q07;

-- COMMAND ----------
-- Q08 — Observed dashboard, Genie and job provenance
-- Supported populated source IDs only. NULL does not establish unused dashboards or missing users. Shared service-principal queries do not identify individual external BI viewers. Nested fields are extracted without binding schema-specific struct members.
CREATE OR REPLACE TEMP VIEW cs_report_q08 AS
SELECT account_id,workspace_id,cs_warehouse_id warehouse_id,
 get_json_object(to_json(query_source),'$.dashboard_id') dashboard_id,
 get_json_object(to_json(query_source),'$.genie_space_id') genie_space_id,
 get_json_object(to_json(query_source),'$.job_info.job_id') job_id,
 client_application,count(*) statements_started,
 percentile_approx(CASE WHEN cs_completed_in_window AND execution_status='FINISHED' THEN total_duration_ms/1000.0 END,0.95) success_latency_p95_seconds
FROM cs_q GROUP BY 1,2,3,4,5,6,7;

-- COMMAND ----------
-- Q08 RESULT — Observed dashboard, Genie and job provenance
-- Supported populated source IDs only. NULL does not establish unused dashboards or missing users. Shared service-principal queries do not identify individual external BI viewers. Nested fields are extracted without binding schema-specific struct members.
SELECT * FROM cs_report_q08;

-- COMMAND ----------
-- cs_inflight_hourly
-- Heavy full-window interval calculation. Half-open boundaries and equal timestamp endpoints are handled before cumulative sums. Includes completed recorded statements crossing the window. Running/unreported statements are unknown; this is request overlap INCLUDING QUEUE, not exact concurrently executing queries.
CREATE OR REPLACE TEMP VIEW cs_inflight_hourly AS
WITH intervals AS (
 SELECT s.account_id,s.workspace_id,get_json_object(to_json(compute),'$.warehouse_id') warehouse_id,
        greatest(start_time,p.start_ts) s,least(end_time,p.end_ts) e
 FROM cs_q_overlap s CROSS JOIN cs_parameters p
 WHERE get_json_object(to_json(compute),'$.warehouse_id') IS NOT NULL AND end_time>start_time
), endpoints AS (
 SELECT account_id,workspace_id,warehouse_id,s t,1 d FROM intervals
 UNION ALL SELECT account_id,workspace_id,warehouse_id,e t,-1 d FROM intervals
), net AS (SELECT account_id,workspace_id,warehouse_id,t,sum(d) d FROM endpoints GROUP BY 1,2,3,4),
levels AS (
 SELECT *,sum(d) OVER(PARTITION BY account_id,workspace_id,warehouse_id ORDER BY t ROWS UNBOUNDED PRECEDING) n,
 lead(t) OVER(PARTITION BY account_id,workspace_id,warehouse_id ORDER BY t) next_t FROM net
), sliced AS (
 SELECT account_id,workspace_id,warehouse_id,n,t,next_t,
 explode(sequence(date_trunc('HOUR',t),date_trunc('HOUR',next_t-INTERVAL 1 MICROSECOND),INTERVAL 1 HOUR)) hour_utc
 FROM levels WHERE next_t>t AND n>0
)
SELECT account_id,workspace_id,warehouse_id,hour_utc,max(n) peak_observed_inflight,
 sum(timestampdiff(MICROSECOND,greatest(t,hour_utc),least(next_t,hour_utc+INTERVAL 1 HOUR)))/1000000.0 observed_inflight_seconds,
 sum(timestampdiff(MICROSECOND,greatest(t,hour_utc),least(next_t,hour_utc+INTERVAL 1 HOUR))*n)/1000000.0 statement_seconds
FROM sliced GROUP BY 1,2,3,4;

-- COMMAND ----------
-- Q06 — Monthly peak request overlap
-- Do not equate request overlap with active SQL execution concurrency or use distinct users as a concurrency substitute. Exact running/queued metrics require warehouse monitoring. Recorded statement-hours sum overlap and can exceed wall-clock hours.
CREATE OR REPLACE TEMP VIEW cs_report_q06 AS
SELECT account_id,workspace_id,warehouse_id,date_trunc('MONTH',hour_utc) month_utc,
 max(peak_observed_inflight) peak_observed_inflight,
 sum(observed_inflight_seconds)/3600.0 hours_with_recorded_inflight_statements,
 sum(statement_seconds)/3600.0 recorded_statement_hours
FROM cs_inflight_hourly GROUP BY 1,2,3,4;

-- COMMAND ----------
-- Q06 RESULT — Monthly peak request overlap
-- Do not equate request overlap with active SQL execution concurrency or use distinct users as a concurrency substitute. Exact running/queued metrics require warehouse monitoring. Recorded statement-hours sum overlap and can exceed wall-clock hours.
SELECT * FROM cs_report_q06;

-- COMMAND ----------
-- cs_event_ties
CREATE OR REPLACE TEMP VIEW cs_event_ties AS
SELECT account_id,workspace_id,warehouse_id,event_time,count(*) rows_at_timestamp,
 count(DISTINCT concat(event_type,':',coalesce(cast(cluster_count AS STRING),'NULL'))) different_states
FROM cs_events_all GROUP BY 1,2,3,4 HAVING count(DISTINCT concat(event_type,':',coalesce(cast(cluster_count AS STRING),'NULL')))>1;

-- COMMAND ----------
-- W03 — Ambiguous equal-timestamp warehouse events
-- Nonempty rows make ordering ambiguous. State-duration outputs for affected warehouses are marked AMBIGUOUS_EVENTS; do not use them for idle/availability decisions.
CREATE OR REPLACE TEMP VIEW cs_report_w03 AS
SELECT * FROM cs_event_ties;

-- COMMAND ----------
-- W03 RESULT — Ambiguous equal-timestamp warehouse events
-- Nonempty rows make ordering ambiguous. State-duration outputs for affected warehouses are marked AMBIGUOUS_EVENTS; do not use them for idle/availability decisions.
SELECT * FROM cs_report_w03;

-- COMMAND ----------
-- cs_state_hourly
-- Reads earlier events to seed state at the left boundary; no event seed means the initial state is unknown. Last known state is carried to cutoff, not a guarantee against undelivered/deleted events. STOPPING is excluded from running estimates.
CREATE OR REPLACE TEMP VIEW cs_state_hourly AS
WITH dedup AS (
 SELECT DISTINCT account_id,workspace_id,warehouse_id,event_time,event_type,cluster_count FROM cs_events_all
), intervals AS (
 SELECT *,lead(event_time) OVER(PARTITION BY account_id,workspace_id,warehouse_id ORDER BY event_time,event_type,cluster_count) next_event_time
 FROM dedup
), clipped AS (
 SELECT account_id,workspace_id,warehouse_id,event_type,cluster_count,
 greatest(event_time,p.start_ts) s,least(coalesce(next_event_time,p.end_ts),p.end_ts) e
 FROM intervals CROSS JOIN cs_parameters p
 WHERE event_time<p.end_ts AND coalesce(next_event_time,p.end_ts)>p.start_ts
), sliced AS (
 SELECT *,explode(sequence(date_trunc('HOUR',s),date_trunc('HOUR',e-INTERVAL 1 MICROSECOND),INTERVAL 1 HOUR)) hour_utc
 FROM clipped WHERE e>s
)
SELECT account_id,workspace_id,warehouse_id,hour_utc,min(s) first_known_time,
 sum(timestampdiff(MICROSECOND,greatest(s,hour_utc),least(e,hour_utc+INTERVAL 1 HOUR)))/1000000.0 known_state_seconds,
 sum(CASE WHEN event_type IN ('RUNNING','SCALED_UP','SCALED_DOWN') THEN
 timestampdiff(MICROSECOND,greatest(s,hour_utc),least(e,hour_utc+INTERVAL 1 HOUR)) ELSE 0 END)/1000000.0 running_seconds,
 sum(CASE WHEN event_type IN ('RUNNING','SCALED_UP','SCALED_DOWN') THEN
 timestampdiff(MICROSECOND,greatest(s,hour_utc),least(e,hour_utc+INTERVAL 1 HOUR))*cluster_count ELSE 0 END)/1000000.0 running_cluster_seconds,
 sum(CASE WHEN event_type='STARTING' THEN timestampdiff(MICROSECOND,greatest(s,hour_utc),least(e,hour_utc+INTERVAL 1 HOUR)) ELSE 0 END)/1000000.0 starting_seconds
FROM sliced GROUP BY 1,2,3,4;

-- COMMAND ----------
-- W04 — Monthly observed warehouse state and usage mismatch
-- The no-recorded-statement bucket metric is a REVIEW SCREEN, not idle seconds, avoidable spend or guaranteed savings. Ingestion/internal work, missing query history and reporting delay can explain it. It is valid only for a consistent visible scope and usable event ordering.
CREATE OR REPLACE TEMP VIEW cs_report_w04 AS
WITH ties AS (
 SELECT DISTINCT account_id,workspace_id,warehouse_id FROM cs_event_ties
)
SELECT h.account_id,h.workspace_id,h.warehouse_id,date_trunc('MONTH',h.hour_utc) month_utc,
 min(h.first_known_time) first_known_time,
 sum(h.known_state_seconds)/3600.0 known_state_hours,
 sum(h.running_seconds)/3600.0 observed_running_hours,
 sum(h.running_cluster_seconds)/3600.0 observed_cluster_hours,
 sum(h.starting_seconds)/3600.0 observed_starting_hours,
 sum(CASE WHEN h.running_seconds>0 AND coalesce(q.observed_inflight_seconds,0)=0 THEN h.running_seconds ELSE 0 END)/3600.0 running_hours_in_buckets_without_recorded_statements,
 CASE WHEN max(CASE WHEN t.warehouse_id IS NOT NULL THEN 1 ELSE 0 END)=1 THEN 'AMBIGUOUS_EVENTS' ELSE 'OBSERVED_STATE_ONLY' END state_quality
FROM cs_state_hourly h LEFT JOIN cs_inflight_hourly q
ON h.account_id=q.account_id AND h.workspace_id=q.workspace_id AND h.warehouse_id=q.warehouse_id AND h.hour_utc=q.hour_utc
LEFT JOIN ties t ON h.account_id=t.account_id AND h.workspace_id=t.workspace_id AND h.warehouse_id=t.warehouse_id
GROUP BY h.account_id,h.workspace_id,h.warehouse_id,date_trunc('MONTH',h.hour_utc);

-- COMMAND ----------
-- W04 RESULT — Monthly observed warehouse state and usage mismatch
-- The no-recorded-statement bucket metric is a REVIEW SCREEN, not idle seconds, avoidable spend or guaranteed savings. Ingestion/internal work, missing query history and reporting delay can explain it. It is valid only for a consistent visible scope and usable event ordering.
SELECT * FROM cs_report_w04;

-- COMMAND ----------
-- cs_price_intervals
CREATE OR REPLACE TEMP VIEW cs_price_intervals AS
SELECT s.*,
 try_cast(get_json_object(to_json(pricing),'$.effective_list.default') AS DECIMAL(20,10)) effective_rate,
 max(coalesce(price_end_time,TIMESTAMP '9999-12-31 00:00:00')) OVER(
 PARTITION BY s.account_id,s.cloud,s.sku_name,s.usage_unit,s.currency_code ORDER BY s.price_start_time
 ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) prior_max_end
FROM system.billing.list_prices s CROSS JOIN cs_parameters p
WHERE s.currency_code=p.currency_code AND (p.account_filter='' OR s.account_id=p.account_filter);

-- COMMAND ----------
-- cs_bad_price_keys
CREATE OR REPLACE TEMP VIEW cs_bad_price_keys AS
SELECT DISTINCT account_id,cloud,sku_name,usage_unit,currency_code
FROM cs_price_intervals WHERE prior_max_end>price_start_time;

-- COMMAND ----------
-- B01 — Price history validation
-- Must be empty for accepted cost estimates. Affected SKU costs are withheld, not multiplied by overlapping prices.
CREATE OR REPLACE TEMP VIEW cs_report_b01 AS
SELECT * FROM cs_bad_price_keys;

-- COMMAND ----------
-- B01 RESULT — Price history validation
-- Must be empty for accepted cost estimates. Affected SKU costs are withheld, not multiplied by overlapping prices.
SELECT * FROM cs_report_b01;

-- COMMAND ----------
-- cs_priced_records
-- Billing is reported by usage_date, not a record-start-only filter. Signed correction records are retained. Rates are time-valid; intra-interval changes use uniform-consumption proration. Missing/partial/overlapping prices withhold the accepted record estimate. Estimates exclude contract terms and cloud/vendor invoices.
CREATE OR REPLACE TEMP VIEW cs_priced_records AS
WITH pieces AS (
 SELECT u.account_id,u.workspace_id,u.record_id,u.usage_date,u.cloud,u.sku_name,u.usage_unit,u.record_type,
 u.usage_quantity,
 get_json_object(to_json(u.usage_metadata),'$.warehouse_id') warehouse_id,
 get_json_object(to_json(u.usage_metadata),'$.cluster_id') cluster_id,
 get_json_object(to_json(u.usage_metadata),'$.job_id') job_id,
 get_json_object(to_json(u.usage_metadata),'$.job_run_id') job_run_id,
 p.effective_rate,
 CASE WHEN p.sku_name IS NULL OR p.effective_rate IS NULL THEN 0.0
 WHEN u.usage_end_time>u.usage_start_time THEN
 timestampdiff(MICROSECOND,greatest(u.usage_start_time,p.price_start_time),
 least(u.usage_end_time,coalesce(p.price_end_time,u.usage_end_time)))*1.0/
 timestampdiff(MICROSECOND,u.usage_start_time,u.usage_end_time)
 ELSE 1.0 END priced_fraction,
 CASE WHEN bad.sku_name IS NOT NULL THEN 1 ELSE 0 END bad_price_key
 FROM cs_usage u LEFT JOIN cs_price_intervals p
 ON u.account_id=p.account_id AND u.cloud=p.cloud AND u.sku_name=p.sku_name AND u.usage_unit=p.usage_unit
 AND ((u.usage_end_time>u.usage_start_time AND u.usage_start_time<coalesce(p.price_end_time,TIMESTAMP '9999-12-31 00:00:00') AND u.usage_end_time>p.price_start_time)
 OR (u.usage_end_time=u.usage_start_time AND u.usage_start_time>=p.price_start_time AND u.usage_start_time<coalesce(p.price_end_time,TIMESTAMP '9999-12-31 00:00:00')))
 LEFT JOIN cs_bad_price_keys bad ON u.account_id=bad.account_id AND u.cloud=bad.cloud AND u.sku_name=bad.sku_name AND u.usage_unit=bad.usage_unit
), per_record AS (
 SELECT account_id,workspace_id,record_id,usage_date,cloud,sku_name,usage_unit,record_type,usage_quantity,
 warehouse_id,cluster_id,job_id,job_run_id,
 sum(priced_fraction) price_coverage_fraction,max(bad_price_key) bad_price_key,
 sum(usage_quantity*priced_fraction*effective_rate) partial_list_cost
 FROM pieces GROUP BY account_id,workspace_id,record_id,usage_date,cloud,sku_name,usage_unit,record_type,usage_quantity,
 warehouse_id,cluster_id,job_id,job_run_id
)
SELECT *,CASE WHEN abs(price_coverage_fraction-1.0)<0.000001 AND bad_price_key=0
 THEN partial_list_cost ELSE NULL END accepted_record_list_cost
FROM per_record;

-- COMMAND ----------
-- B02 — Monthly account-global cost and pricing coverage
-- Use one global billing export per account. Never add the same global billing aggregates from several regions. Quantities stay separated by SKU/unit. No quantity is called money. Currency is recorded in the collection manifest.
CREATE OR REPLACE TEMP VIEW cs_report_b02 AS
SELECT account_id,workspace_id,cloud,sku_name,usage_unit,
 date_trunc('MONTH',usage_date) month_utc,count(*) billing_records,sum(usage_quantity) net_quantity,
 count_if(record_type='RETRACTION') retractions,count_if(record_type='RESTATEMENT') restatements,
 count_if(accepted_record_list_cost IS NULL) unpriced_or_invalid_records,
 sum(CASE WHEN accepted_record_list_cost IS NULL THEN abs(usage_quantity) ELSE 0 END) affected_record_absolute_quantity,
 sum(accepted_record_list_cost) known_priced_list_cost,
 CASE WHEN count_if(accepted_record_list_cost IS NULL)=0 THEN sum(accepted_record_list_cost) ELSE NULL END complete_list_cost
FROM cs_priced_records GROUP BY 1,2,3,4,5,6;

-- COMMAND ----------
-- B02 RESULT — Monthly account-global cost and pricing coverage
-- Use one global billing export per account. Never add the same global billing aggregates from several regions. Quantities stay separated by SKU/unit. No quantity is called money. Currency is recorded in the collection manifest.
SELECT * FROM cs_report_b02;

-- COMMAND ----------
-- B03 — Monthly direct resource costs
-- Direct attribution only; missing resource IDs stay unallocated. Shared-cluster cost is not copied to every job. This is list cost, not invoice or full platform cost.
CREATE OR REPLACE TEMP VIEW cs_report_b03 AS
SELECT account_id,workspace_id,warehouse_id,cluster_id,job_id,sku_name,usage_unit,
 date_trunc('MONTH',usage_date) month_utc,count(*) billing_records,sum(usage_quantity) net_quantity,
 count_if(accepted_record_list_cost IS NULL) unpriced_or_invalid_records,
 CASE WHEN count_if(accepted_record_list_cost IS NULL)=0 THEN sum(accepted_record_list_cost) ELSE NULL END complete_list_cost
FROM cs_priced_records GROUP BY 1,2,3,4,5,6,7,8;

-- COMMAND ----------
-- B03 RESULT — Monthly direct resource costs
-- Direct attribution only; missing resource IDs stay unallocated. Shared-cluster cost is not copied to every job. This is list cost, not invoice or full platform cost.
SELECT * FROM cs_report_b03;

-- COMMAND ----------
-- B04 — Allocation tag completeness
-- Adapt exact case-sensitive keys to IFBI tagging standards. Record completeness differs from value/spend completeness.
CREATE OR REPLACE TEMP VIEW cs_report_b04 AS
SELECT account_id,workspace_id,sku_name,usage_unit,count(*) billing_records,
 count_if(nullif(trim(element_at(custom_tags,'env')),'') IS NULL) records_missing_env,
 count_if(nullif(trim(element_at(custom_tags,'owner')),'') IS NULL) records_missing_owner,
 count_if(nullif(trim(element_at(custom_tags,'cost_center')),'') IS NULL) records_missing_cost_center,
 sum(usage_quantity) net_quantity
FROM cs_usage GROUP BY 1,2,3,4;

-- COMMAND ----------
-- B04 RESULT — Allocation tag completeness
-- Adapt exact case-sensitive keys to IFBI tagging standards. Record completeness differs from value/spend completeness.
SELECT * FROM cs_report_b04;

-- COMMAND ----------
-- cs_recent_warehouse_metrics
CREATE OR REPLACE TEMP VIEW cs_recent_warehouse_metrics AS
SELECT q.account_id,q.workspace_id,q.cs_warehouse_id warehouse_id,
 min(q.start_time) first_observed_query,max(q.start_time) last_observed_query,
 count(*) statements_six_months,
 count_if(q.start_time>=p.recent_start_ts) recent_statements,
 count_if(q.start_time>=p.recent_start_ts AND q.cs_completed_in_window) recent_terminal,
 count_if(q.start_time>=p.recent_start_ts AND q.cs_completed_in_window AND q.waiting_at_capacity_duration_ms IS NOT NULL) recent_queue_samples,
 count_if(q.start_time>=p.recent_start_ts AND q.cs_completed_in_window AND q.waiting_at_capacity_duration_ms>p.queue_review_seconds*1000) recent_over_queue_threshold,
 count_if(q.start_time>=p.recent_start_ts AND q.cs_completed_in_window AND q.spilled_local_bytes IS NOT NULL) recent_spill_samples,
 count_if(q.start_time>=p.recent_start_ts AND q.cs_completed_in_window AND q.spilled_local_bytes>0) recent_spilling,
 count(DISTINCT CASE WHEN q.start_time>=p.recent_start_ts THEN q.client_application END) recent_client_classes,
 percentile_approx(CASE WHEN q.start_time>=p.recent_start_ts AND q.cs_completed_in_window THEN q.waiting_at_capacity_duration_ms/1000.0 END,0.95) recent_queue_p95_seconds,
 percentile_approx(CASE WHEN q.start_time>=p.recent_start_ts AND q.cs_completed_in_window AND q.execution_status='FINISHED' THEN q.execution_duration_ms/1000.0 END,0.95) recent_success_execution_p95_seconds,
 count_if(q.start_time>=p.end_ts-INTERVAL 90 DAYS) last_90d_statements,
 count_if(q.start_time>=p.end_ts-INTERVAL 180 DAYS AND q.start_time<p.end_ts-INTERVAL 90 DAYS) prior_90d_statements
FROM cs_q q CROSS JOIN cs_parameters p WHERE q.cs_warehouse_id IS NOT NULL GROUP BY 1,2,3;

-- COMMAND ----------
-- S01 — Warehouse strategy evidence summary
-- One row per region-observed warehouse. Cost is joined once per resource and must not be added to B02/B03 again. Do not sum percentile fields. A newly observed warehouse cannot substantiate a six-month growth forecast.
CREATE OR REPLACE TEMP VIEW cs_report_s01 AS
WITH keys AS (
 SELECT account_id,workspace_id,warehouse_id FROM cs_wh
 UNION SELECT account_id,workspace_id,warehouse_id FROM cs_recent_warehouse_metrics
), costs AS (
 SELECT account_id,workspace_id,warehouse_id,
 count_if(accepted_record_list_cost IS NULL) unpriced_records,
 CASE WHEN count_if(accepted_record_list_cost IS NULL)=0 THEN sum(accepted_record_list_cost) ELSE NULL END warehouse_list_cost_six_months
 FROM cs_priced_records WHERE warehouse_id IS NOT NULL GROUP BY 1,2,3
), states AS (
 SELECT account_id,workspace_id,warehouse_id,
 sum(observed_running_hours) observed_running_hours,
 sum(running_hours_in_buckets_without_recorded_statements) no_recorded_query_bucket_hours,
 max(CASE WHEN state_quality='AMBIGUOUS_EVENTS' THEN 1 ELSE 0 END) ambiguous_events
 FROM cs_report_w04 GROUP BY 1,2,3
)
SELECT k.account_id,k.workspace_id,k.warehouse_id,w.warehouse_name,w.warehouse_type,w.warehouse_size,
 w.min_clusters,w.max_clusters,w.auto_stop_minutes,w.delete_time,
 q.first_observed_query,q.last_observed_query,q.statements_six_months,q.recent_statements,q.recent_terminal,
 q.recent_queue_samples,q.recent_over_queue_threshold,
 q.recent_over_queue_threshold*1.0/nullif(q.recent_queue_samples,0) recent_queue_threshold_fraction,
 q.recent_queue_p95_seconds,q.recent_success_execution_p95_seconds,
 q.recent_spill_samples,q.recent_spilling*1.0/nullif(q.recent_spill_samples,0) recent_spill_fraction,
 q.recent_client_classes,q.last_90d_statements,q.prior_90d_statements,
 q.last_90d_statements*1.0/nullif(q.prior_90d_statements,0) observed_90d_volume_ratio,
 c.warehouse_list_cost_six_months,c.unpriced_records,
 st.observed_running_hours,st.no_recorded_query_bucket_hours,st.ambiguous_events,
 CASE WHEN q.warehouse_id IS NULL THEN 'NO_QUERY_OBSERVATIONS'
 WHEN q.first_observed_query>p.start_ts+INTERVAL 7 DAYS THEN 'LESS_THAN_FULL_WINDOW_OBSERVED_NEW_OR_PARTIAL'
 ELSE 'EARLY_WINDOW_OBSERVATIONS_PRESENT_NOT_PROOF_OF_COMPLETE_HISTORY' END history_status
FROM keys k LEFT JOIN cs_wh w ON k.account_id=w.account_id AND k.workspace_id=w.workspace_id AND k.warehouse_id=w.warehouse_id
LEFT JOIN cs_recent_warehouse_metrics q ON k.account_id=q.account_id AND k.workspace_id=q.workspace_id AND k.warehouse_id=q.warehouse_id
LEFT JOIN costs c ON k.account_id=c.account_id AND k.workspace_id=c.workspace_id AND k.warehouse_id=c.warehouse_id
LEFT JOIN states st ON k.account_id=st.account_id AND k.workspace_id=st.workspace_id AND k.warehouse_id=st.warehouse_id
CROSS JOIN cs_parameters p;

-- COMMAND ----------
-- S01 RESULT — Warehouse strategy evidence summary
-- One row per region-observed warehouse. Cost is joined once per resource and must not be added to B02/B03 again. Do not sum percentile fields. A newly observed warehouse cannot substantiate a six-month growth forecast.
SELECT * FROM cs_report_s01;

-- COMMAND ----------
-- S02 — Evidence-based strategy candidates
-- Generated findings are review/benchmark candidates, not approvals, automatic resizing, validated savings or final business decisions. No finding is emitted as proof of optimality when sample coverage is insufficient. Compare recent metrics against the six-month baseline and complete workload questionnaires.
CREATE OR REPLACE TEMP VIEW cs_report_s02 AS
WITH findings AS (
 SELECT s.account_id,s.workspace_id,s.warehouse_id,'COVERAGE_REVIEW' decision_area,
 s.history_status finding,
 'Verify source availability, workspace lifecycle, region and required window before concluding utilization.' recommended_action,
 'Source/region inventory and collection status reconciliation.' validation_required,'OBSERVATION_GAP' evidence_level
 FROM cs_report_s01 s WHERE s.history_status<>'EARLY_WINDOW_OBSERVATIONS_PRESENT_NOT_PROOF_OF_COMPLETE_HISTORY'
 UNION ALL
 SELECT s.account_id,s.workspace_id,s.warehouse_id,'CONCURRENCY_CAPACITY_REVIEW',
 concat('Recent queued fraction=',cast(s.recent_queue_threshold_fraction AS STRING),'; p95 wait seconds=',cast(s.recent_queue_p95_seconds AS STRING)),
 'Compare workload scheduling/isolation and max-cluster scale-out. Benchmark size if individual queries are also slow.',
 'Meet approved per-workload latency/freshness SLO under concurrent load; compare complete allocated cost.','SCREENING_CANDIDATE'
 FROM cs_report_s01 s CROSS JOIN cs_parameters p
 WHERE s.recent_queue_samples>=p.min_screening_samples AND s.recent_queue_threshold_fraction>=p.queued_fraction_review
 UNION ALL
 SELECT s.account_id,s.workspace_id,s.warehouse_id,'QUERY_MEMORY_LAYOUT_REVIEW',
 concat('Recent spilling statement fraction=',cast(s.recent_spill_fraction AS STRING)),
 'Inspect heavy query profiles, joins, scan pruning and layout; compare a larger warehouse only with equivalent-correctness benchmarks.',
 'Reduced spill and successful-query latency with acceptable full cost.','SCREENING_CANDIDATE'
 FROM cs_report_s01 s CROSS JOIN cs_parameters p
 WHERE s.recent_spill_samples>=p.min_screening_samples AND s.recent_spill_fraction>=p.spill_fraction_review
 UNION ALL
 SELECT s.account_id,s.workspace_id,s.warehouse_id,'WORKLOAD_ISOLATION_REVIEW',
 concat('Queued fraction=',cast(s.recent_queue_threshold_fraction AS STRING),'; observed client classes=',cast(s.recent_client_classes AS STRING)),
 'Map actual workload identities and overlapping schedules; test isolation for critical BI versus ingestion/SQL transformations.',
 'Confirmed workload mapping, conflicting SLOs and shared-versus-isolated concurrency/cost benchmark.','SCREENING_CANDIDATE'
 FROM cs_report_s01 s CROSS JOIN cs_parameters p
 WHERE s.recent_queue_samples>=p.min_screening_samples AND s.recent_queue_threshold_fraction>=p.queued_fraction_review AND s.recent_client_classes>1
 UNION ALL
 SELECT s.account_id,s.workspace_id,s.warehouse_id,'AVAILABILITY_WINDOW_REVIEW',
 concat('Observed running hours in no-query buckets=',cast(s.no_recorded_query_bucket_hours AS STRING)),
 'Reconcile SQL history against ingestion/internal activity and approved availability windows before testing auto-stop or scheduling changes.',
 'Usable state events, complete query telemetry, tolerable cold-start delay and observed billed-cost reduction.','SCREENING_CANDIDATE'
 FROM cs_report_s01 s WHERE s.no_recorded_query_bucket_hours>0 AND s.ambiguous_events=0
 UNION ALL
 SELECT s.account_id,s.workspace_id,s.warehouse_id,'DEMAND_CHANGE_REVIEW',
 concat('Observed last/prior 90-day statement ratio=',cast(s.observed_90d_volume_ratio AS STRING)),
 'Review changing query mix, onboarding and business forecast; benchmark peak demand with approved growth assumptions.',
 'Comparable source coverage, lifecycle and query shapes across periods; owner-approved forecast.','SCREENING_CANDIDATE'
 FROM cs_report_s01 s CROSS JOIN cs_parameters p
 WHERE s.last_90d_statements>=p.min_screening_samples AND s.prior_90d_statements>=p.min_screening_samples
 AND s.observed_90d_volume_ratio>=p.growth_ratio_review
 UNION ALL
 SELECT s.account_id,s.workspace_id,s.warehouse_id,'COST_COVERAGE_REVIEW',
 concat('Unpriced or invalid billing records=',cast(s.unpriced_records AS STRING)),
 'Resolve list-price coverage and reconcile contract/cloud/vendor costs before cost or savings claims.',
 'Complete price mapping, signed corrections, consistent account windows and actual bill reconciliation.','OBSERVATION_GAP'
 FROM cs_report_s01 s WHERE s.unpriced_records>0
 UNION ALL
 SELECT s.account_id,s.workspace_id,s.warehouse_id,'BILLING_ATTRIBUTION_REVIEW',
 'Query observations exist but no directly attributed warehouse billing was found.',
 'Check account scope, resource IDs, billing delivery and source coverage before assigning cost.',
 'Reconcile warehouse resource metadata against billing records; do not report missing cost as zero.','OBSERVATION_GAP'
 FROM cs_report_s01 s WHERE s.statements_six_months>0 AND s.unpriced_records IS NULL
)
SELECT * FROM findings;

-- COMMAND ----------
-- S02 RESULT — Evidence-based strategy candidates
-- Generated findings are review/benchmark candidates, not approvals, automatic resizing, validated savings or final business decisions. No finding is emitted as proof of optimality when sample coverage is insufficient. Compare recent metrics against the six-month baseline and complete workload questionnaires.
SELECT * FROM cs_report_s02;

-- COMMAND ----------
-- S03 — Collection manifest and decision thresholds
CREATE OR REPLACE TEMP VIEW cs_report_s03 AS
SELECT '2.0' pack_version,collection_region,collection_account_label,account_filter,
 business_timezone,currency_code,lookback_months,start_ts,end_ts,recent_start_ts,min_screening_samples,
 queue_review_seconds,queued_fraction_review,spill_fraction_review,growth_ratio_review,
 CASE WHEN collection_account_label='SET_ACCOUNT' OR trim(collection_account_label)='' THEN 'INVALID_ACCOUNT_LABEL'
 WHEN collection_region='SET_REGION' OR trim(collection_region)='' THEN 'INVALID_REGION_LABEL'
 WHEN lookback_months<6 OR end_ts>current_timestamp() OR start_ts>=end_ts THEN 'INVALID_WINDOW' ELSE 'CONFIGURED' END configuration_status,
 'NOT_A_COMPLETENESS_OR_PERMISSION_CERTIFICATION' manifest_scope,
 (SELECT count(*) FROM cs_report_d01)+(SELECT count(*) FROM cs_report_d02)+(SELECT count(*) FROM cs_report_d03)+(SELECT count(*) FROM cs_report_w01)+(SELECT count(*) FROM cs_report_w02)+(SELECT count(*) FROM cs_report_q01)+(SELECT count(*) FROM cs_report_q02)+(SELECT count(*) FROM cs_report_q03)+(SELECT count(*) FROM cs_report_q04)+(SELECT count(*) FROM cs_report_q05)+(SELECT count(*) FROM cs_report_q07)+(SELECT count(*) FROM cs_report_q08)+(SELECT count(*) FROM cs_report_q06)+(SELECT count(*) FROM cs_report_w03)+(SELECT count(*) FROM cs_report_w04)+(SELECT count(*) FROM cs_report_b01)+(SELECT count(*) FROM cs_report_b02)+(SELECT count(*) FROM cs_report_b03)+(SELECT count(*) FROM cs_report_b04)+(SELECT count(*) FROM cs_report_s01)+(SELECT count(*) FROM cs_report_s02)+1 AS expected_export_rows
FROM cs_parameters;

-- COMMAND ----------
-- S03 RESULT — Collection manifest and decision thresholds
SELECT * FROM cs_report_s03;

-- COMMAND ----------
-- EXPORT ALL CORE RESULTS — run in the SAME session
-- Export this result to CSV inside the approved IFBI environment. It contains aggregates, resource names/IDs, tags and strategy candidates; no raw SQL/parameters/customer rows. Check the UI export for row limits/truncation. D01 and S03 must be present even if most analytical reports are empty. GLOBAL reports repeat across regions and must be deduplicated or collected once per account. See 05_Analyze_Compute_Strategy.py.
SELECT 'D01' report_id,'COLLECTION' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('source',r.`source`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_d01 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'D02' report_id,'COLLECTION' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('month_utc',r.`month_utc`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_d02 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'D03' report_id,'COLLECTION' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_d03 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'W01' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_w01 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'W02' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`,'change_time',r.`change_time`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_w02 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'Q01' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`,'month_utc',r.`month_utc`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_q01 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'Q02' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`,'client_application',r.`client_application`,'statement_type',r.`statement_type`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_q02 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'Q03' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`,'business_date',r.`business_date`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_q03 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'Q04' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`,'business_day_of_week',r.`business_day_of_week`,'business_hour',r.`business_hour`,'client_application',r.`client_application`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_q04 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'Q05' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_q05 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'Q07' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`,'statement_id',r.`statement_id`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_q07 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'Q08' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`,'dashboard_id',r.`dashboard_id`,'genie_space_id',r.`genie_space_id`,'job_id',r.`job_id`,'client_application',r.`client_application`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_q08 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'Q06' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`,'month_utc',r.`month_utc`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_q06 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'W03' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`,'event_time',r.`event_time`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_w03 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'W04' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`,'month_utc',r.`month_utc`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_w04 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'B01' report_id,'GLOBAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'cloud',r.`cloud`,'sku_name',r.`sku_name`,'usage_unit',r.`usage_unit`,'currency_code',r.`currency_code`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_b01 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'B02' report_id,'GLOBAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'cloud',r.`cloud`,'sku_name',r.`sku_name`,'usage_unit',r.`usage_unit`,'month_utc',r.`month_utc`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_b02 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'B03' report_id,'GLOBAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`,'cluster_id',r.`cluster_id`,'job_id',r.`job_id`,'sku_name',r.`sku_name`,'usage_unit',r.`usage_unit`,'month_utc',r.`month_utc`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_b03 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'B04' report_id,'GLOBAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'sku_name',r.`sku_name`,'usage_unit',r.`usage_unit`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_b04 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'S01' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_s01 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'S02' report_id,'REGIONAL' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('account_id',r.`account_id`,'workspace_id',r.`workspace_id`,'warehouse_id',r.`warehouse_id`,'decision_area',r.`decision_area`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_s02 r CROSS JOIN cs_parameters p
UNION ALL
SELECT 'S03' report_id,'COLLECTION' source_scope,
 p.collection_region,p.collection_account_label,p.business_timezone,p.currency_code,p.start_ts window_start_utc,p.end_ts window_end_utc,
 sha2(to_json(named_struct('pack_version',r.`pack_version`)),256) evidence_key,
 to_json(struct(r.*)) evidence_json
FROM cs_report_s03 r CROSS JOIN cs_parameters p;
