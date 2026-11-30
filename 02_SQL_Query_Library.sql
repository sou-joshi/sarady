-- IFBI COMPUTE STRATEGY EVIDENCE | 2026-11-28 | v1.0
-- Run one section at a time on an approved SQL warehouse, using the SAME session.
-- No grants, permanent DDL, feature enablement, table maintenance or workload execution.
-- Failures are evidence gaps. Do not run the whole file blindly when optional tables are absent.
-- Fixed UTC window; change these literals. Repeat 90 days / financial-close as appropriate.
SET TIME ZONE 'UTC';
CREATE OR REPLACE TEMP VIEW ca_parameters AS
SELECT TIMESTAMP '2026-10-29 00:00:00' start_ts, TIMESTAMP '2026-11-28 00:00:00' end_ts;
-- CURRENT workspace by default. To collect a known set use VALUES ('id1'), ('id2').
CREATE OR REPLACE TEMP VIEW ca_scope AS SELECT CAST(current_workspace() AS STRING) workspace_id;
-- For account-wide scope, replace each workspace IN condition below with TRUE.
-- Billing is account-global; operational system tables are regional; UC metadata is metastore-specific.
-- Keep account_id/workspace_id and deduplicate global billing across regional collections.

-- Source view ca_usage; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_usage AS
SELECT s.* FROM system.billing.usage s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (usage_date >= to_date(p.start_ts) AND usage_date <= to_date(p.end_ts) AND usage_start_time >= p.start_ts AND usage_start_time < p.end_ts);

-- Source view ca_cluster_history; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_cluster_history AS
SELECT s.* FROM system.compute.clusters s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (change_time < p.end_ts);

-- Source view ca_nodes_raw; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_nodes_raw AS
SELECT s.* FROM system.compute.node_timeline s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (end_time > p.start_ts AND start_time < p.end_ts);

-- Source view ca_job_slices; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_job_slices AS
SELECT s.* FROM system.lakeflow.job_run_timeline s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (period_end_time > p.start_ts AND period_start_time < p.end_ts);

-- Source view ca_task_slices; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_task_slices AS
SELECT s.* FROM system.lakeflow.job_task_run_timeline s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (period_end_time > p.start_ts AND period_start_time < p.end_ts);

-- Source view ca_queries; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_queries AS
SELECT s.* FROM system.query.history s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (start_time >= p.start_ts AND start_time < p.end_ts AND end_time IS NOT NULL AND end_time <= p.end_ts);

-- Source view ca_query_overlap; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_query_overlap AS
SELECT s.* FROM system.query.history s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (end_time > p.start_ts AND start_time < p.end_ts AND end_time IS NOT NULL);

-- Source view ca_warehouse_events; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_warehouse_events AS
SELECT s.* FROM system.compute.warehouse_events s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (event_time < p.end_ts);

-- Source view ca_lineage; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_lineage AS
SELECT s.* FROM system.access.table_lineage s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (event_date >= to_date(p.start_ts) AND event_date <= to_date(p.end_ts) AND event_time >= p.start_ts AND event_time < p.end_ts);

-- Source view ca_ml_runs; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_ml_runs AS
SELECT s.* FROM system.mlflow.runs_latest s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (start_time >= p.start_ts AND start_time < p.end_ts);

-- Source view ca_ml_overlap; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_ml_overlap AS
SELECT s.* FROM system.mlflow.runs_latest s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (start_time < p.end_ts AND end_time > p.start_ts AND end_time > start_time);

-- Source view ca_audit; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_audit AS
SELECT s.* FROM system.access.audit s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (event_date >= to_date(p.start_ts) AND event_date <= to_date(p.end_ts) AND event_time >= p.start_ts AND event_time < p.end_ts);

-- Source view ca_pipeline_updates; omit this section if the source is inaccessible.
CREATE OR REPLACE TEMP VIEW ca_pipeline_updates AS
SELECT s.* FROM system.lakeflow.pipeline_update_timeline s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND (period_end_time > p.start_ts AND period_start_time < p.end_ts);

CREATE OR REPLACE TEMP VIEW ca_clusters AS SELECT s.* FROM ca_cluster_history s
QUALIFY row_number() OVER(PARTITION BY s.account_id,s.workspace_id,s.cluster_id ORDER BY s.change_time DESC)=1;

CREATE OR REPLACE TEMP VIEW ca_jobs AS SELECT s.* FROM system.lakeflow.jobs s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND s.change_time < p.end_ts
QUALIFY row_number() OVER(PARTITION BY s.account_id,s.workspace_id,s.job_id ORDER BY s.change_time DESC)=1;

CREATE OR REPLACE TEMP VIEW ca_warehouses AS SELECT s.* FROM system.compute.warehouses s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND s.change_time < p.end_ts
QUALIFY row_number() OVER(PARTITION BY s.account_id,s.workspace_id,s.warehouse_id ORDER BY s.change_time DESC)=1;

CREATE OR REPLACE TEMP VIEW ca_pipelines AS SELECT s.* FROM system.lakeflow.pipelines s CROSS JOIN ca_parameters p WHERE CAST(s.workspace_id AS STRING) IN (SELECT workspace_id FROM ca_scope) AND s.change_time < p.end_ts
QUALIFY row_number() OVER(PARTITION BY s.account_id,s.workspace_id,s.pipeline_id ORDER BY s.change_time DESC)=1;

CREATE OR REPLACE TEMP VIEW ca_nodes AS
SELECT n.*,
 timestampdiff(MICROSECOND,greatest(start_time,p.start_ts),least(end_time,p.end_ts))/1000000.0 sample_seconds,
 cpu_user_percent+cpu_system_percent cpu_busy
 FROM ca_nodes_raw n CROSS JOIN ca_parameters p WHERE end_time>start_time;

CREATE OR REPLACE TEMP VIEW ca_runs AS
SELECT account_id,workspace_id,job_id,run_id,
 min(period_start_time) run_start,max(period_end_time) run_end,
 timestampdiff(SECOND,min(period_start_time),max(period_end_time)) elapsed_seconds,
 max_by(result_state,period_end_time) result_state,max_by(termination_code,period_end_time) termination_code,
 min(period_start_time)<=(SELECT start_ts FROM ca_parameters) left_censored
 FROM ca_job_slices GROUP BY account_id,workspace_id,job_id,run_id;

CREATE OR REPLACE TEMP VIEW ca_tasks AS
SELECT account_id,workspace_id,job_id,job_run_id,run_id,task_key,
 min(period_start_time) task_start,max(period_end_time) task_end,
 timestampdiff(SECOND,min(period_start_time),max(period_end_time)) elapsed_seconds,
 array_sort(array_distinct(flatten(collect_list(compute_ids)))) compute_ids,
 max_by(result_state,period_end_time) result_state,
 min(period_start_time)<=(SELECT start_ts FROM ca_parameters) left_censored
 FROM ca_task_slices GROUP BY account_id,workspace_id,job_id,job_run_id,run_id,task_key;

-- E01 | Observed account, cloud and workspace activity | CORE
-- Observed billing footprint only; no usage does not prove a workspace does not exist.
SELECT account_id, cloud, workspace_id, min(usage_date) first_usage_date,
       max(usage_date) last_usage_date, count(*) billing_records
FROM ca_usage GROUP BY account_id, cloud, workspace_id
ORDER BY account_id, workspace_id;

-- B01 | Signed usage by SKU and unit | CORE
-- Retain ORIGINAL, RETRACTION and RESTATEMENT. Never aggregate unlike usage units or treat quantities as money.
SELECT account_id, workspace_id, cloud, sku_name, usage_unit,
       sum(usage_quantity) net_quantity,
       count_if(record_type = 'RETRACTION') retraction_records,
       count_if(record_type = 'RESTATEMENT') restatement_records
FROM ca_usage GROUP BY ALL ORDER BY net_quantity DESC;

-- B02 | Daily time-valid list-price estimate and coverage | CORE
-- USD list estimate, not invoice cost. Splits usage at price changes assuming uniform consumption within each billing interval. Check P02 for overlapping prices and unmatched records. Negative corrections can cancel quantity, so inspect record coverage too.
WITH pieces AS (
 SELECT u.account_id,u.workspace_id,u.usage_date,u.sku_name,u.usage_unit,
        p.currency_code,u.record_id,
        u.usage_quantity *
        CASE WHEN u.usage_end_time > u.usage_start_time THEN
          timestampdiff(MICROSECOND,
            greatest(u.usage_start_time,p.price_start_time),
            least(u.usage_end_time,coalesce(p.price_end_time,u.usage_end_time))) * 1.0 /
          timestampdiff(MICROSECOND,u.usage_start_time,u.usage_end_time)
        ELSE 1.0 END quantity_piece,
        cast(p.pricing.effective_list.default AS DECIMAL(20,10)) rate
 FROM ca_usage u LEFT JOIN system.billing.list_prices p
 ON u.account_id=p.account_id AND u.cloud=p.cloud AND u.sku_name=p.sku_name
 AND u.usage_unit=p.usage_unit AND p.currency_code='USD'
 AND ((u.usage_end_time>u.usage_start_time AND u.usage_start_time<coalesce(p.price_end_time,TIMESTAMP '9999-12-31 00:00:00')
       AND u.usage_end_time>p.price_start_time)
 OR (u.usage_end_time=u.usage_start_time AND u.usage_start_time>=p.price_start_time
       AND u.usage_start_time<coalesce(p.price_end_time,TIMESTAMP '9999-12-31 00:00:00')))
), coverage AS (
 SELECT account_id,workspace_id,usage_date,sku_name,usage_unit,
        count(*) usage_records,sum(usage_quantity) net_quantity
 FROM ca_usage GROUP BY ALL
), priced AS (
 SELECT account_id,workspace_id,usage_date,sku_name,usage_unit,
        sum(quantity_piece*rate) estimated_list_usd,
        sum(CASE WHEN rate IS NOT NULL THEN quantity_piece ELSE 0 END) priced_net_quantity,
        count(DISTINCT CASE WHEN rate IS NULL THEN record_id END) unmatched_records
 FROM pieces GROUP BY ALL
)
SELECT c.*, p.estimated_list_usd,p.priced_net_quantity,p.unmatched_records,
       c.net_quantity-p.priced_net_quantity unpriced_net_quantity
FROM coverage c JOIN priced p USING(account_id,workspace_id,usage_date,sku_name,usage_unit)
ORDER BY usage_date,estimated_list_usd DESC;

-- P02 | List-price interval overlap quality check | CORE
-- Must return zero rows before using B02. Overlapping prices multiply usage. B02 currency is deliberately fixed to USD.
WITH p AS (
 SELECT *,max(coalesce(price_end_time,TIMESTAMP '9999-12-31 00:00:00')) OVER (
 PARTITION BY account_id,cloud,sku_name,usage_unit,currency_code
 ORDER BY price_start_time ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) prior_max_end
 FROM system.billing.list_prices WHERE currency_code='USD'
)
SELECT account_id,cloud,sku_name,usage_unit,currency_code,price_start_time,price_end_time,prior_max_end
FROM p WHERE prior_max_end>price_start_time;

-- B03 | Direct billing attribution to jobs and resources | CORE
-- Direct metadata attribution. Missing job IDs on shared all-purpose compute must stay unallocated; do not duplicate its entire bill onto every task.
SELECT account_id,workspace_id,sku_name,usage_unit,
       usage_metadata.job_id job_id,usage_metadata.job_run_id job_run_id,
       usage_metadata.cluster_id cluster_id,usage_metadata.warehouse_id warehouse_id,
       sum(usage_quantity) net_quantity
FROM ca_usage GROUP BY ALL ORDER BY net_quantity DESC;

-- B04 | Billing tag completeness | CORE
-- Adapt these three case-sensitive tag keys to IFBI standards. Completeness is a record count, not a financial allocation.
SELECT account_id,workspace_id,sku_name,usage_unit,
       count(*) records,
       count_if(nullif(trim(element_at(custom_tags,'env')),'') IS NULL) records_missing_env,
       count_if(nullif(trim(element_at(custom_tags,'owner')),'') IS NULL) records_missing_owner,
       count_if(nullif(trim(element_at(custom_tags,'cost_center')),'') IS NULL) records_missing_cost_center,
       sum(usage_quantity) net_quantity
FROM ca_usage GROUP BY ALL ORDER BY records DESC;

-- B05 | Daily and month-end usage baseline | CORE
-- Calendar marker only; replace with the actual IFBI financial-close calendar. Compare daily averages and workload mix, not unequal bucket totals.
SELECT account_id,workspace_id,usage_date,sku_name,usage_unit,
       CASE WHEN day(usage_date)>=day(last_day(usage_date))-2 THEN 'LAST_3_CALENDAR_DAYS'
            ELSE 'OTHER_DAYS' END calendar_bucket,
       sum(usage_quantity) net_quantity
FROM ca_usage GROUP BY ALL ORDER BY usage_date;

-- C01 | Latest live classic cluster settings | CORE
-- Latest configuration snapshot; not configuration at historical run time. Jobs clusters already deleted are intentionally excluded here.
SELECT account_id,workspace_id,cluster_id,cluster_name,owned_by,cluster_source,
       dbr_version,data_security_mode,policy_id,driver_node_type,worker_node_type,
       worker_count,min_autoscale_workers,max_autoscale_workers,auto_termination_minutes,
       driver_instance_pool_id,worker_instance_pool_id,tags,change_time
FROM ca_clusters WHERE delete_time IS NULL ORDER BY workspace_id,cluster_id;

-- C02 | Historical classic configuration changes | CORE
-- Drift/change evidence. Use a time-valid join for historical attribution; joining latest settings to old runs is misleading.
SELECT account_id,workspace_id,cluster_id,change_time,delete_time,cluster_source,
       dbr_version,driver_node_type,worker_node_type,worker_count,
       min_autoscale_workers,max_autoscale_workers,data_security_mode,policy_id
FROM ca_cluster_history
WHERE change_time >= (SELECT start_ts FROM ca_parameters)
AND change_time < (SELECT end_ts FROM ca_parameters)
ORDER BY workspace_id,cluster_id,change_time;

-- C03 | Classic node utilization by driver and worker | CORE
-- Classic compute only. Node-sample percentiles are not per-run metrics or core-weighted utilization. Memory includes background processes; examine individual nodes and Spark evidence.
SELECT account_id,workspace_id,cluster_id,driver,count(*) node_samples,
       count(DISTINCT instance_id) observed_instances,
       sum(sample_seconds)/3600.0 observed_node_hours,
       sum(cpu_busy*sample_seconds)/nullif(sum(sample_seconds),0) duration_weighted_cpu_percent,
       percentile_approx(cpu_busy,array(0.5,0.95,0.99)) cpu_p50_p95_p99,
       percentile_approx(mem_used_percent,array(0.5,0.95,0.99)) memory_p50_p95_p99,
       percentile_approx(cpu_wait_percent,0.95) io_wait_p95,
       max(mem_swap_percent) peak_swap_percent
FROM ca_nodes GROUP BY account_id,workspace_id,cluster_id,driver
ORDER BY observed_node_hours DESC;

-- C04 | Per-instance pressure to expose hidden skew | CORE
-- A healthy cluster average can hide a saturated executor or driver. This is evidence to inspect partition skew, not proof of it.
SELECT account_id,workspace_id,cluster_id,driver,instance_id,node_type,count(*) samples,
       percentile_approx(cpu_busy,0.95) cpu_p95,
       percentile_approx(mem_used_percent,0.95) memory_p95,
       max(mem_used_percent) memory_peak,max(cpu_wait_percent) io_wait_peak
FROM ca_nodes GROUP BY ALL ORDER BY memory_peak DESC;

-- C05 | Low-CPU node time screening | CORE
-- 10% is a screening threshold, not an idle or savings definition. IO-bound, stateful and latency-sensitive jobs may legitimately have low CPU.
SELECT account_id,workspace_id,cluster_id,driver,
       sum(sample_seconds)/3600.0 observed_node_hours,
       sum(CASE WHEN cpu_busy<10 THEN sample_seconds ELSE 0 END)/3600.0 low_cpu_node_hours,
       sum(CASE WHEN cpu_busy<10 THEN sample_seconds ELSE 0 END)/nullif(sum(sample_seconds),0) low_cpu_fraction
FROM ca_nodes GROUP BY ALL ORDER BY low_cpu_node_hours DESC;

-- C06 | Observed worker scale by minute | CORE
-- Observed minute samples can miss short-lived nodes; compare to configured min/max and provisioning events. Driver-only clusters can have zero workers.
SELECT account_id,workspace_id,cluster_id,date_trunc('MINUTE',start_time) sample_minute,
       count(DISTINCT CASE WHEN NOT driver THEN instance_id END) observed_workers,
       avg(CASE WHEN NOT driver THEN cpu_busy END) worker_cpu_avg,
       max(CASE WHEN NOT driver THEN mem_used_percent END) hottest_worker_memory
FROM ca_nodes GROUP BY ALL ORDER BY workspace_id,cluster_id,sample_minute;

-- C07 | Runtime, access-mode and policy distribution | CORE
-- Includes latest records for deleted historical job clusters. Absence of policy_id is a review candidate, not proof that a policy was bypassed.
SELECT account_id,workspace_id,cluster_source,dbr_version,data_security_mode,policy_id,
       count(*) latest_known_clusters,count_if(delete_time IS NULL) currently_not_deleted
FROM ca_clusters GROUP BY ALL ORDER BY latest_known_clusters DESC;

-- C08 | Node hardware and GPU capability | CORE
-- Hardware inventory only. A GPU node type is not evidence of GPU utilization; use logged GPU metrics. Fleet names may not match a concrete node type.
SELECT c.account_id,c.workspace_id,c.cluster_id,c.cluster_source,c.dbr_version,
       c.worker_node_type,n.core_count,n.memory_mb,n.gpu_count
FROM ca_clusters c LEFT JOIN system.compute.node_types n
ON c.account_id=n.account_id AND c.worker_node_type=n.node_type
ORDER BY n.gpu_count DESC;

-- J01 | Latest job ownership and tags | CORE
-- Creation and run-as identities are not necessarily the business, on-call or budget owners. SDK inventory supplies current schedules, caps, retry rules and task DAGs.
SELECT account_id,workspace_id,job_id,name,creator_id,run_as,tags,change_time,delete_time
FROM ca_jobs ORDER BY workspace_id,job_id;

-- J02 | Job run latency and reliability | CORE
-- One row per logical observed run after hourly slices are combined. Left-censored and nonterminal observations are excluded from duration percentiles. Percentiles pool outcomes; use J04 for outcome/calendar segmentation. Low sample counts reduce confidence.
SELECT account_id,workspace_id,job_id,count(*) observed_runs,
       count_if(result_state='SUCCEEDED') succeeded,
       count_if(result_state IS NULL) unknown_or_nonterminal,
       count_if(NOT left_censored AND result_state IS NOT NULL) complete_eligible_runs,
       percentile_approx(CASE WHEN NOT left_censored AND result_state IS NOT NULL
                        THEN elapsed_seconds END,array(0.5,0.95,0.99)) elapsed_seconds_p50_p95_p99,
       max(CASE WHEN NOT left_censored AND result_state IS NOT NULL THEN elapsed_seconds END) worst_elapsed_seconds
FROM ca_runs GROUP BY account_id,workspace_id,job_id ORDER BY worst_elapsed_seconds DESC;

-- J03 | Failure and termination categories | CORE
-- Do not equate every non-success with compute shortage; join incident RCA and run details. Billing cost remains payable on failed runs.
SELECT account_id,workspace_id,job_id,result_state,termination_code,count(*) runs
FROM ca_runs WHERE result_state IS NOT NULL AND result_state<>'SUCCEEDED'
GROUP BY ALL ORDER BY runs DESC;

-- J04 | Daily job behavior and calendar peaks | CORE
-- UTC date. Map to an approved business calendar/timezone before deciding which days are financial-close peaks.
SELECT account_id,workspace_id,job_id,to_date(run_start) run_date,result_state,
       count(*) runs,percentile_approx(elapsed_seconds,0.95) elapsed_p95_seconds
FROM ca_runs WHERE NOT left_censored AND result_state IS NOT NULL
GROUP BY ALL ORDER BY run_date,elapsed_p95_seconds DESC;

-- J05 | Task duration and compute identity | CORE
-- Task run_id identifies a task attempt; job_run_id identifies its parent job run. Parallel task seconds must not be added and called job elapsed time.
SELECT account_id,workspace_id,job_id,task_key,compute_ids,count(*) task_attempts,
       percentile_approx(CASE WHEN NOT left_censored AND result_state IS NOT NULL
                         THEN elapsed_seconds END,array(0.5,0.95,0.99)) task_elapsed_seconds,
       count_if(result_state IS NOT NULL AND result_state<>'SUCCEEDED') non_success_attempts
FROM ca_tasks GROUP BY ALL ORDER BY task_attempts DESC;

-- J06 | Task setup, queue and execution phases | OPTIONAL
-- Task setup/execution/cleanup columns depend on emitted schema and history; zero is not proof of zero overhead. MAX avoids duplicating run-level phase values across hourly slices. Task timeline does not expose job queue time; selected SDK run samples supplement it.
WITH attempts AS (
 SELECT account_id,workspace_id,job_id,job_run_id,run_id,task_key,
        max(setup_duration_seconds) setup_seconds,
        max(execution_duration_seconds) execution_seconds,
        max(cleanup_duration_seconds) cleanup_seconds,
        max(result_state) result_state
 FROM ca_task_slices GROUP BY account_id,workspace_id,job_id,job_run_id,run_id,task_key
)
SELECT account_id,workspace_id,job_id,task_key,count(*) attempts,
       count_if(setup_seconds IS NULL) missing_setup_attempts,
       percentile_approx(setup_seconds,0.95) setup_p95_seconds,
       percentile_approx(execution_seconds,0.95) execution_p95_seconds,
       percentile_approx(cleanup_seconds,0.95) cleanup_p95_seconds
FROM attempts WHERE result_state IS NOT NULL GROUP BY account_id,workspace_id,job_id,task_key
ORDER BY setup_p95_seconds DESC;

-- J07 | Exact observed task interval overlap | CORE
-- Half-open intervals; starts/ends at the same timestamp are netted before cumulative sum. Includes setup/wait inside task intervals, not simultaneous Spark stages. Nonterminal history can be incomplete due to delivery lag.
WITH endpoints AS (
 SELECT account_id,workspace_id,greatest(task_start,p.start_ts) t,1 delta
 FROM ca_tasks CROSS JOIN ca_parameters p WHERE task_end>p.start_ts AND task_start<p.end_ts
 UNION ALL
 SELECT account_id,workspace_id,least(task_end,p.end_ts) t,-1 delta
 FROM ca_tasks CROSS JOIN ca_parameters p WHERE task_end>p.start_ts AND task_start<p.end_ts
), net AS (SELECT account_id,workspace_id,t,sum(delta) d FROM endpoints GROUP BY ALL), levels AS (
 SELECT *,sum(d) OVER(PARTITION BY account_id,workspace_id ORDER BY t ROWS UNBOUNDED PRECEDING) concurrent_task_intervals
 FROM net
)
SELECT account_id,workspace_id,max(concurrent_task_intervals) peak_observed_task_overlap
FROM levels GROUP BY account_id,workspace_id;

-- J08 | Task-to-cluster/warehouse sharing map | CORE
-- Latest known resource label only, not historical settings. Multiple jobs using the same interactive cluster or warehouse are candidates for contention review.
WITH links AS (
 SELECT DISTINCT account_id,workspace_id,job_id,task_key,explode(compute_ids) compute_id FROM ca_tasks
)
SELECT l.*,c.cluster_source,c.dbr_version,c.policy_id,w.warehouse_type,w.warehouse_name
FROM links l LEFT JOIN ca_clusters c
ON l.account_id=c.account_id AND l.workspace_id=c.workspace_id AND l.compute_id=c.cluster_id
LEFT JOIN ca_warehouses w
ON l.account_id=w.account_id AND l.workspace_id=w.workspace_id AND l.compute_id=w.warehouse_id
ORDER BY workspace_id,compute_id,job_id;

-- J09 | Direct DBUs per successful job run | CORE
-- Windowed direct DBU attribution, not complete run cost when billing/run crosses the window; repeat over aligned complete-run windows for unit economics. Missing IDs and other regions stay visible. Failures are included in first unit metric.
WITH billed AS (
 SELECT account_id,workspace_id,usage_metadata.job_id job_id,usage_metadata.job_run_id run_id,
        sum(usage_quantity) net_dbus
 FROM ca_usage WHERE usage_unit='DBU' AND usage_metadata.job_id IS NOT NULL
 AND usage_metadata.job_run_id IS NOT NULL GROUP BY ALL
)
SELECT b.account_id,b.workspace_id,b.job_id,count(*) directly_attributed_runs,
       sum(b.net_dbus) attributed_dbus_all_outcomes,
       count_if(r.result_state='SUCCEEDED') successful_attributed_runs,
       sum(b.net_dbus)/nullif(count_if(r.result_state='SUCCEEDED'),0) dbus_all_outcomes_per_success,
       sum(CASE WHEN r.result_state='SUCCEEDED' THEN b.net_dbus END)/
          nullif(count_if(r.result_state='SUCCEEDED'),0) dbus_successful_runs_only_average,
       count_if(r.run_id IS NULL) runs_without_regional_timeline
FROM billed b LEFT JOIN ca_runs r
ON b.account_id=r.account_id AND b.workspace_id=r.workspace_id AND b.job_id=r.job_id AND b.run_id=r.run_id
GROUP BY b.account_id,b.workspace_id,b.job_id ORDER BY attributed_dbus_all_outcomes DESC;

-- W01 | Latest SQL warehouse configuration | CORE
-- Inventory all types actually present; it does not recommend enabling serverless. Existing serverless use requires policy review if private compute is mandated.
SELECT account_id,workspace_id,warehouse_id,warehouse_name,warehouse_type,warehouse_size,
       min_clusters,max_clusters,auto_stop_minutes,tags,change_time,delete_time
FROM ca_warehouses ORDER BY workspace_id,warehouse_id;

-- W02 | Warehouse start/stop/scale evidence | CORE
-- Scale events add/remove clusters; resizing a warehouse is a different change. This is not CPU or exact active-query telemetry.
SELECT account_id,workspace_id,warehouse_id,event_type,count(*) events,max(cluster_count) max_reported_clusters
FROM ca_warehouse_events CROSS JOIN ca_parameters p
WHERE event_time>=p.start_ts AND event_time<p.end_ts GROUP BY ALL ORDER BY events DESC;

-- W03 | Warehouse state durations with boundary seed | CORE
-- Uses all available earlier events for state at window start. Missing seed => unknown initial state; first_observed_state_time exposes this. Excludes STOPPING from running hours, so not invoice uptime. Conflicting equal-timestamp events need review; do not turn this directly into savings.
WITH intervals AS (
 SELECT account_id,workspace_id,warehouse_id,event_type,cluster_count,event_time s,
        lead(event_time) OVER(PARTITION BY account_id,workspace_id,warehouse_id ORDER BY event_time) e
 FROM ca_warehouse_events
), clipped AS (
 SELECT account_id,workspace_id,warehouse_id,event_type,cluster_count,
        greatest(s,p.start_ts) s,least(coalesce(e,p.end_ts),p.end_ts) e
 FROM intervals CROSS JOIN ca_parameters p
 WHERE s<p.end_ts AND coalesce(e,p.end_ts)>p.start_ts
)
SELECT account_id,workspace_id,warehouse_id,
       min(s) first_observed_state_time,
       sum(CASE WHEN event_type IN ('RUNNING','SCALED_UP','SCALED_DOWN')
                THEN timestampdiff(SECOND,s,e) ELSE 0 END)/3600.0 observed_running_hours,
       sum(CASE WHEN event_type IN ('RUNNING','SCALED_UP','SCALED_DOWN')
                THEN timestampdiff(SECOND,s,e)*cluster_count ELSE 0 END)/3600.0 observed_cluster_hours,
       sum(CASE WHEN event_type='STARTING' THEN timestampdiff(SECOND,s,e) ELSE 0 END)/3600.0 starting_hours
FROM clipped GROUP BY account_id,workspace_id,warehouse_id;

-- Q01 | SQL latency and queue by client | CORE
-- Completed statements started within the window. Includes failed/canceled statements in pooled percentiles; filter FINISHED for success latency. Databricks statement time excludes BI rendering and result fetch. Client names do not prove Import vs DirectQuery.
SELECT account_id,workspace_id,compute.warehouse_id warehouse_id,client_application,
       count(*) statements,count(DISTINCT executed_by) observed_principals,
       count_if(execution_status='FINISHED') finished,
       count_if(execution_status='FAILED') failed,
       count_if(execution_status='CANCELED') canceled,
       percentile_approx(total_duration_ms/1000.0,array(0.5,0.95,0.99)) latency_seconds_p50_p95_p99,
       percentile_approx(waiting_at_capacity_duration_ms/1000.0,0.95) capacity_queue_p95_seconds,
       percentile_approx(waiting_for_compute_duration_ms/1000.0,0.95) compute_wait_p95_seconds,
       percentile_approx(execution_duration_ms/1000.0,0.95) execution_p95_seconds
FROM ca_queries GROUP BY account_id,workspace_id,compute.warehouse_id,client_application
ORDER BY statements DESC;

-- Q02 | Expensive SQL benchmark candidates without query text | CORE
-- Use statement IDs to open the query profile inside IFBI. Query text, parameter values and raw errors are excluded. Generic classic Spark notebook/job SQL is not fully represented in query.history.
SELECT account_id,workspace_id,statement_id,compute.warehouse_id warehouse_id,client_application,
       execution_status,total_duration_ms/1000.0 duration_seconds,
       waiting_at_capacity_duration_ms/1000.0 capacity_wait_seconds,
       read_bytes,read_rows,produced_rows,spilled_local_bytes,shuffle_read_bytes,
       written_bytes,written_rows,from_result_cache
FROM ca_queries ORDER BY total_duration_ms DESC LIMIT 100;

-- Q03 | Warehouse in-flight statement concurrency | CORE
-- Exact overlap of recorded request intervals, including queue/start/compile. NOT exact simultaneously executing queries. Active execution concurrency needs warehouse monitoring/metrics. Includes completed queries crossing either boundary; running statements absent from history are unknown.
WITH endpoints AS (
 SELECT account_id,workspace_id,compute.warehouse_id warehouse_id,
        greatest(start_time,p.start_ts) t,1 delta
 FROM ca_query_overlap CROSS JOIN ca_parameters p
 WHERE compute.warehouse_id IS NOT NULL AND end_time>start_time
 UNION ALL
 SELECT account_id,workspace_id,compute.warehouse_id warehouse_id,
        least(end_time,p.end_ts) t,-1 delta
 FROM ca_query_overlap CROSS JOIN ca_parameters p
 WHERE compute.warehouse_id IS NOT NULL AND end_time>start_time
), net AS (SELECT account_id,workspace_id,warehouse_id,t,sum(delta) d FROM endpoints GROUP BY ALL), levels AS (
 SELECT *,sum(d) OVER(PARTITION BY account_id,workspace_id,warehouse_id ORDER BY t ROWS UNBOUNDED PRECEDING) inflight
 FROM net
)
SELECT account_id,workspace_id,warehouse_id,max(inflight) peak_observed_inflight_statements
FROM levels GROUP BY account_id,workspace_id,warehouse_id;

-- Q04 | Hourly demand and queue heat map | CORE
-- Counts starts per hour, not concurrency. Work is attributed to its start hour; a long query may execute across later hours. Rebucket in approved business timezone for scheduling.
SELECT account_id,workspace_id,compute.warehouse_id warehouse_id,
       date_trunc('HOUR',start_time) utc_hour,client_application,count(*) statements,
       sum(execution_duration_ms)/1000.0 total_execution_seconds,
       sum(waiting_at_capacity_duration_ms)/1000.0 total_capacity_wait_seconds,
       percentile_approx(total_duration_ms/1000.0,0.95) latency_p95_seconds
FROM ca_queries GROUP BY ALL ORDER BY utc_hour,statements DESC;

-- Q05 | Result-cache and scan efficiency | CORE
-- Average query IO-cache percent is not a byte-weighted ratio. Keep warm/cold cache benchmarks separate; IO caching differs from result caching.
SELECT account_id,workspace_id,compute.warehouse_id warehouse_id,client_application,
       count(*) statements,count_if(from_result_cache) result_cache_hits,
       count_if(from_result_cache)*1.0/nullif(count(*),0) result_cache_fraction,
       sum(read_bytes) total_read_bytes,sum(spilled_local_bytes) total_spill_bytes,
       sum(shuffle_read_bytes) total_shuffle_read_bytes,
       avg(read_io_cache_percent) avg_query_io_cache_percent,
       percentile_approx(produced_rows,0.95) result_rows_p95
FROM ca_queries GROUP BY ALL ORDER BY total_read_bytes DESC;

-- Q06 | Dashboard, Genie and job SQL provenance | OPTIONAL
-- Only populated supported query sources. Shared service-principal execution does not reveal individual Power BI viewers; NULL source is unattributed, not unused.
SELECT account_id,workspace_id,compute.warehouse_id warehouse_id,
       query_source.dashboard_id dashboard_id,query_source.genie_space_id genie_space_id,
       query_source.job_info.job_id job_id,client_application,
       count(*) statements,count(DISTINCT executed_by) observed_principals,
       percentile_approx(total_duration_ms/1000.0,0.95) latency_p95_seconds
FROM ca_queries GROUP BY ALL ORDER BY statements DESC;

-- L01 | Observed workload data lineage | CORE
-- Captured lineage is a subset of access. It does not prove completeness, CDC commit latency or an end-to-end business dependency graph. Paths are excluded.
SELECT account_id,workspace_id,entity_type,entity_id,source_table_full_name,target_table_full_name,
       count(*) observed_events,min(event_time) first_seen,max(event_time) last_seen
FROM ca_lineage GROUP BY ALL ORDER BY observed_events DESC;

-- L02 | Visible Unity Catalog table estate | CORE
-- Current metastore visibility only, not every account/metastore and not Hive metastore. No data scans. T01 supplies selected-table bytes/files/layout.
SELECT table_catalog,table_schema,table_type,data_source_format,count(*) tables
FROM system.information_schema.tables WHERE table_catalog<>'system'
GROUP BY ALL ORDER BY table_catalog,table_schema;

-- L03 | Visible column classification tags | CORE
-- Tag names/values are metadata. A tag does not prove correct classification or enforcement. An absent row can mean no tag or insufficient visibility.
SELECT catalog_name,schema_name,table_name,tag_name,tag_value,count(*) tagged_columns
FROM system.information_schema.column_tags GROUP BY ALL ORDER BY catalog_name,schema_name,table_name;

-- L04 | Visible table privileges | OPTIONAL
-- Reported privilege rows are not a full effective-access or group-membership analysis. Include catalog/schema grants, bindings, SCIM and negative access tests.
SELECT table_catalog,table_schema,table_name,grantee,privilege_type,is_grantable
FROM system.information_schema.table_privileges
WHERE table_catalog<>'system' ORDER BY table_catalog,table_schema,table_name,grantee;

-- L05 | Visible row filters and column masks | OPTIONAL
-- Inventory metadata only, not a complete ABAC policy inventory or proof of protection; inspect governed policies and plans. Control function arguments can contain metadata requiring internal review.
SELECT 'ROW_FILTER' control,to_json(struct(*)) metadata
FROM system.information_schema.row_filters
UNION ALL
SELECT 'COLUMN_MASK' control,to_json(struct(*)) metadata
FROM system.information_schema.column_masks;

-- M01 | MLflow experiment workload and reliability | OPTIONAL
-- MLflow tracked-run wall time can include orchestration and nested trials; not pure model-fit time. Missing MLflow data does not prove ML is out of scope.
SELECT account_id,workspace_id,experiment_id,created_by,count(*) runs,
       count_if(status='FINISHED') finished,count_if(status='FAILED') failed,
       count_if(end_time IS NULL) open_runs,
       percentile_approx(CASE WHEN end_time IS NOT NULL THEN timestampdiff(SECOND,start_time,end_time) END,
                         array(0.5,0.95,0.99)) run_seconds_p50_p95_p99
FROM ca_ml_runs GROUP BY account_id,workspace_id,experiment_id,created_by ORDER BY runs DESC;

-- M02 | Logged ML system metrics and GPU evidence | OPTIONAL
-- Only metrics actually logged. Units/names must be verified, sampling may be irregular, and GPU memory allocation does not prove compute saturation. No metrics => UNKNOWN.
SELECT r.account_id,r.workspace_id,r.experiment_id,m.metric_name,count(*) samples,
       min(m.metric_value) minimum,avg(m.metric_value) sample_average,max(m.metric_value) maximum
FROM system.mlflow.run_metrics_history m JOIN ca_ml_runs r
ON m.account_id=r.account_id AND m.workspace_id=r.workspace_id AND m.run_id=r.run_id
CROSS JOIN ca_parameters p
WHERE m.metric_time>=p.start_ts AND m.metric_time<p.end_ts
AND (lower(m.metric_name) LIKE '%gpu%' OR lower(m.metric_name) LIKE '%cpu%'
 OR lower(m.metric_name) LIKE '%memory%')
GROUP BY r.account_id,r.workspace_id,r.experiment_id,m.metric_name ORDER BY samples DESC;

-- M03 | Observed ML experiment interval overlap | OPTIONAL
-- Completed tracked runs overlapping the window. Nested MLflow runs can overlap without using separate compute; not simultaneous training workers.
WITH points AS (
 SELECT account_id,workspace_id,greatest(start_time,p.start_ts) t,1 d
 FROM ca_ml_overlap CROSS JOIN ca_parameters p
 UNION ALL
 SELECT account_id,workspace_id,least(end_time,p.end_ts) t,-1 d
 FROM ca_ml_overlap CROSS JOIN ca_parameters p
), net AS (SELECT account_id,workspace_id,t,sum(d) d FROM points GROUP BY ALL), levels AS (
 SELECT *,sum(d) OVER(PARTITION BY account_id,workspace_id ORDER BY t ROWS UNBOUNDED PRECEDING) n FROM net
)
SELECT account_id,workspace_id,max(n) peak_tracked_run_overlap FROM levels GROUP BY account_id,workspace_id;

-- M04 | AI and serving SKU usage screening | CORE
-- SKU-name heuristic only; verify actual product metadata and endpoint configuration. Absence does not prove no external AI processing.
SELECT account_id,workspace_id,sku_name,usage_unit,sum(usage_quantity) net_quantity
FROM ca_usage WHERE lower(sku_name) RLIKE 'serving|inference|training|vector|agent|genie'
GROUP BY ALL ORDER BY net_quantity DESC;

-- A01 | Audited control-change activity | OPTIONAL
-- Audit action names vary by service. This heuristic indicates changes to inspect; it cannot prove IaC drift, policy bypass, approval or successful enforcement.
SELECT account_id,workspace_id,service_name,action_name,count(*) events,max(event_time) most_recent
FROM ca_audit
WHERE lower(action_name) RLIKE 'create|edit|update|delete|permission|grant|revoke|resize'
GROUP BY ALL ORDER BY events DESC;

-- A02 | Audited unsuccessful requests | OPTIONAL
-- Raw request parameters, SQL, identity payloads and error messages are excluded. Dedicated compute audit access can have extra serverless-related prerequisites; skip rather than enable an unapproved feature.
SELECT account_id,workspace_id,service_name,action_name,response.statusCode status_code,count(*) requests
FROM ca_audit WHERE response.statusCode>=400 GROUP BY ALL ORDER BY requests DESC;

-- P01 | Pipeline latest inventory | OPTIONAL
-- SDK pipeline detail supplies current triggered/continuous, compute and library configuration. Inventory alone does not show state size or data-quality throughput.
SELECT account_id,workspace_id,pipeline_id,name,change_time,delete_time
FROM ca_pipelines ORDER BY workspace_id,pipeline_id;

-- P03 | Pipeline update observed timeline | OPTIONAL
-- Observed spans can be censored at either boundary; not complete update latency. Use selected pipeline event logs for per-flow backlog and quality outcomes.
SELECT account_id,workspace_id,pipeline_id,update_id,
       min(period_start_time) observed_start,max(period_end_time) observed_end,
       timestampdiff(SECOND,min(period_start_time),max(period_end_time)) observed_elapsed_seconds,
       count(*) timeline_slices
FROM ca_pipeline_updates GROUP BY account_id,workspace_id,pipeline_id,update_id
ORDER BY observed_elapsed_seconds DESC;
