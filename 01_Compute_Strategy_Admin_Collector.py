# Databricks notebook source
# MAGIC %md
# MAGIC # IFBI — compute strategy evidence collection
# MAGIC 28 November 2026 | v1.0 | Read-only sources; temporary session views only.
# MAGIC Import this Python source as a notebook and attach approved **classic standard-access compute** with Unity Catalog.
# MAGIC Start with 30 days, then repeat for 90 days and the actual financial-close period.
# MAGIC This notebook does not configure compute, enable schemas/features, grant access, install packages, or run workloads.
# MAGIC It reads system metadata and workspace configuration APIs. Optional export writes only to an existing approved UC Volume.
# MAGIC Current cloud/account boundaries must be confirmed: the original assessment names AWS, two accounts and four workspaces.
# MAGIC SQL warehouse execution alternative: use `02_SQL_Query_Library.sql` section by section.
# COMMAND ----------
import json, re, time, uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from pyspark.sql import functions as F

for name, default in [
    ('lookback_days','30'), ('end_utc',''), ('workspace_ids','CURRENT'),
    ('account_id',''), ('run_groups','CORE,OPTIONAL'), ('query_ids',''),
    ('collect_workspace_api','true'), ('collect_permissions','false'),
    ('max_api_objects','5000'), ('max_permissions_objects','200'),
    ('selected_tables',''), ('selected_pipeline_ids',''),
    ('sample_run_ids',''), ('export_volume',''), ('max_export_rows','100000'),
    ('display_rows','100')]:
    try: dbutils.widgets.get(name)
    except Exception: dbutils.widgets.text(name, default)

def widget(name): return dbutils.widgets.get(name).strip()
lookback_days = int(widget('lookback_days'))
assert 1 <= lookback_days <= 366, 'lookback_days must be 1..366'
raw_end = widget('end_utc')
end_utc = datetime.fromisoformat(raw_end.replace('Z','+00:00')) if raw_end else datetime.now(timezone.utc)
if end_utc.tzinfo is None: end_utc=end_utc.replace(tzinfo=timezone.utc)
end_utc=end_utc.astimezone(timezone.utc)
start_utc=end_utc-timedelta(days=lookback_days)
spark.conf.set('spark.sql.session.timeZone','UTC')
current_workspace_id=str(spark.sql('SELECT current_workspace() id').first()['id'])
workspace_arg=widget('workspace_ids')
workspace_ids=([current_workspace_id] if workspace_arg.upper()=='CURRENT' else
               [] if workspace_arg=='*' else [v.strip() for v in workspace_arg.split(',') if v.strip()])
assert workspace_arg=='*' or workspace_ids, 'Provide CURRENT, * or comma-separated numeric workspace IDs'
assert all(re.fullmatch(r'[0-9]+',x) for x in workspace_ids), 'Invalid workspace ID'
account_id=widget('account_id')
assert not account_id or re.fullmatch(r'[a-zA-Z0-9-]+',account_id), 'Invalid account ID'
display_rows=int(widget('display_rows'))
assert 1<=display_rows<=1000
max_export_rows=int(widget('max_export_rows'))
assert 1<=max_export_rows<=1000000
run_id=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')+'_'+uuid.uuid4().hex[:8]
export_volume=widget('export_volume').rstrip('/')
assert not export_volume or re.fullmatch(r'/Volumes/[^/]+/[^/]+/[^/]+(?:/[^/]+)*',export_volume), 'Use an existing /Volumes/catalog/schema/volume[/folder]'
if export_volume: assert Path(export_volume).is_dir(), 'Export directory must already exist'
export_dir=Path(export_volume)/('compute_assessment_'+run_id) if export_volume else None
if export_dir: export_dir.mkdir(exist_ok=False)
manifest=[]
results={}
api_data={}
def sql_literal(value): return "'"+str(value).replace("'","''")+"'"
def scoped(alias='s'):
    clauses=[]
    if workspace_ids: clauses.append(f"CAST({alias}.workspace_id AS STRING) IN ("+','.join(sql_literal(x) for x in workspace_ids)+')')
    if account_id: clauses.append(f'{alias}.account_id = '+sql_literal(account_id))
    return ' AND '.join(clauses) or 'TRUE'
spark.sql('CREATE OR REPLACE TEMP VIEW ca_parameters AS SELECT TIMESTAMP '+sql_literal(start_utc.strftime('%Y-%m-%d %H:%M:%S.%f'))+
          ' start_ts, TIMESTAMP '+sql_literal(end_utc.strftime('%Y-%m-%d %H:%M:%S.%f'))+' end_ts')
metadata=dict(run_id=run_id,start_utc=start_utc.isoformat(),end_utc=end_utc.isoformat(),
              current_workspace_id=current_workspace_id,workspace_ids=workspace_ids or ['*'],account_id_filter=account_id or None,
              api_scope='CURRENT_WORKSPACE_ONLY',assessment_version='1.0',timezone='UTC')
print(json.dumps(metadata,indent=2))

def record(id,status,**fields):
    row=dict(id=id,status=status,observed_utc=datetime.now(timezone.utc).isoformat(),**fields)
    manifest.append(row)
    print(id,status)

def export_df(id,df):
    if not export_dir: return
    # Explicitly capped export. The +1 probe identifies truncation; manifest records it.
    data=df.limit(max_export_rows+1).toJSON().collect()
    truncated=len(data)>max_export_rows
    with (export_dir/(id+'.jsonl')).open('w',encoding='utf-8') as out:
        for item in data[:max_export_rows]: out.write(item+'\n')
    record(id+'_EXPORT','TRUNCATED' if truncated else 'EXPORTED',rows=min(len(data),max_export_rows))

def query(id,title,sql,note):
    print('\n'+id+' — '+title+'\n'+note)
    try:
        df=spark.sql(sql)
        # Force at least one action so execution/permission failures are captured here.
        observed=df.limit(display_rows+1).collect()
        results[id]=df
        record(id,'OK' if observed else 'EMPTY',display_is_partial=len(observed)>display_rows)
        display(df.limit(display_rows))
        export_df(id,df)
    except Exception as exc:
        # Raw exception strings can embed SQL, literals and sensitive configuration.
        record(id,'UNAVAILABLE_OR_QUERY_ERROR',error_type=type(exc).__name__)
        print('Inspect source access/schema or execute this query separately inside IFBI for full diagnostics.')

# COMMAND ----------
# MAGIC %md
# MAGIC ## Preflight and session views
# MAGIC A workspace admin role alone does not guarantee system-table access. Availability, region and history differ by source.
# MAGIC `EMPTY` is different from `UNAVAILABLE_OR_QUERY_ERROR`; neither proves a capability is unused.
# MAGIC Each query fails independently. A query failure must remain an evidence gap in the strategy.

BASES = {'ca_usage': ('system.billing.usage', 'usage_date >= to_date(p.start_ts) AND usage_date <= to_date(p.end_ts) AND usage_start_time >= p.start_ts AND usage_start_time < p.end_ts'), 'ca_cluster_history': ('system.compute.clusters', 'change_time < p.end_ts'), 'ca_nodes_raw': ('system.compute.node_timeline', 'end_time > p.start_ts AND start_time < p.end_ts'), 'ca_job_slices': ('system.lakeflow.job_run_timeline', 'period_end_time > p.start_ts AND period_start_time < p.end_ts'), 'ca_task_slices': ('system.lakeflow.job_task_run_timeline', 'period_end_time > p.start_ts AND period_start_time < p.end_ts'), 'ca_queries': ('system.query.history', 'start_time >= p.start_ts AND start_time < p.end_ts AND end_time IS NOT NULL AND end_time <= p.end_ts'), 'ca_query_overlap': ('system.query.history', 'end_time > p.start_ts AND start_time < p.end_ts AND end_time IS NOT NULL'), 'ca_warehouse_events': ('system.compute.warehouse_events', 'event_time < p.end_ts'), 'ca_lineage': ('system.access.table_lineage', 'event_date >= to_date(p.start_ts) AND event_date <= to_date(p.end_ts) AND event_time >= p.start_ts AND event_time < p.end_ts'), 'ca_ml_runs': ('system.mlflow.runs_latest', 'start_time >= p.start_ts AND start_time < p.end_ts'), 'ca_ml_overlap': ('system.mlflow.runs_latest', 'start_time < p.end_ts AND end_time > p.start_ts AND end_time > start_time'), 'ca_audit': ('system.access.audit', 'event_date >= to_date(p.start_ts) AND event_date <= to_date(p.end_ts) AND event_time >= p.start_ts AND event_time < p.end_ts'), 'ca_pipeline_updates': ('system.lakeflow.pipeline_update_timeline', 'period_end_time > p.start_ts AND period_start_time < p.end_ts')}
LATEST = {'ca_clusters': ('ca_cluster_history', ['account_id', 'workspace_id', 'cluster_id']), 'ca_jobs': ('system.lakeflow.jobs', ['account_id', 'workspace_id', 'job_id']), 'ca_warehouses': ('system.compute.warehouses', ['account_id', 'workspace_id', 'warehouse_id']), 'ca_pipelines': ('system.lakeflow.pipelines', ['account_id', 'workspace_id', 'pipeline_id'])}
DERIVED = {'ca_nodes': 'SELECT n.*,\n timestampdiff(MICROSECOND,greatest(start_time,p.start_ts),least(end_time,p.end_ts))/1000000.0 sample_seconds,\n cpu_user_percent+cpu_system_percent cpu_busy\n FROM ca_nodes_raw n CROSS JOIN ca_parameters p WHERE end_time>start_time', 'ca_runs': 'SELECT account_id,workspace_id,job_id,run_id,\n min(period_start_time) run_start,max(period_end_time) run_end,\n timestampdiff(SECOND,min(period_start_time),max(period_end_time)) elapsed_seconds,\n max_by(result_state,period_end_time) result_state,max_by(termination_code,period_end_time) termination_code,\n min(period_start_time)<=(SELECT start_ts FROM ca_parameters) left_censored\n FROM ca_job_slices GROUP BY account_id,workspace_id,job_id,run_id', 'ca_tasks': 'SELECT account_id,workspace_id,job_id,job_run_id,run_id,task_key,\n min(period_start_time) task_start,max(period_end_time) task_end,\n timestampdiff(SECOND,min(period_start_time),max(period_end_time)) elapsed_seconds,\n array_sort(array_distinct(flatten(collect_list(compute_ids)))) compute_ids,\n max_by(result_state,period_end_time) result_state,\n min(period_start_time)<=(SELECT start_ts FROM ca_parameters) left_censored\n FROM ca_task_slices GROUP BY account_id,workspace_id,job_id,job_run_id,run_id,task_key'}

source_tables=sorted(set(t for t,_ in BASES.values())|
    {t for t,_ in LATEST.values() if t.startswith('system.')}|
    {'system.billing.list_prices','system.compute.node_types','system.mlflow.run_metrics_history',
     'system.information_schema.tables','system.information_schema.column_tags',
     'system.information_schema.table_privileges','system.information_schema.row_filters',
     'system.information_schema.column_masks'})
for table in source_tables:
    try:
        schema=spark.table(table).schema.json()
        spark.table(table).limit(1).collect()
        record('SOURCE:'+table,'READABLE',schema=json.loads(schema))
    except Exception as exc: record('SOURCE:'+table,'UNAVAILABLE',error_type=type(exc).__name__)

for name,(table,predicate) in BASES.items():
    # Remove an earlier session view first, so a failed rerun never reuses old scope/data.
    spark.catalog.dropTempView(name)
    try:
        spark.sql(f'CREATE OR REPLACE TEMP VIEW {name} AS SELECT s.* FROM {table} s CROSS JOIN ca_parameters p WHERE '+scoped()+f' AND ({predicate})')
        record('VIEW:'+name,'READY')
    except Exception as exc: record('VIEW:'+name,'UNAVAILABLE',error_type=type(exc).__name__)
for name,(table,keys) in LATEST.items():
    spark.catalog.dropTempView(name)
    try:
        where=(' WHERE '+scoped()+' AND s.change_time < p.end_ts') if table.startswith('system.') else ''
        source=(table+' s CROSS JOIN ca_parameters p') if table.startswith('system.') else table+' s'
        # Rank before delete_time filtering; never resurrect a deleted configuration.
        spark.sql(f'CREATE OR REPLACE TEMP VIEW {name} AS SELECT s.* FROM {source}'+where+
                  ' QUALIFY row_number() OVER(PARTITION BY '+','.join('s.'+k for k in keys)+' ORDER BY s.change_time DESC)=1')
        record('VIEW:'+name,'READY')
    except Exception as exc: record('VIEW:'+name,'UNAVAILABLE',error_type=type(exc).__name__)
for name,sql in DERIVED.items():
    spark.catalog.dropTempView(name)
    try:
        spark.sql(f'CREATE OR REPLACE TEMP VIEW {name} AS '+sql)
        record('VIEW:'+name,'READY')
    except Exception as exc: record('VIEW:'+name,'UNAVAILABLE',error_type=type(exc).__name__)

# Coverage is measured inside the requested window, not asserted from retention documentation.
# A quiet day cannot be distinguished from missing telemetry without an independent inventory.
for view,ts in [('ca_usage','usage_start_time'),('ca_nodes_raw','start_time'),
                ('ca_job_slices','period_start_time'),('ca_task_slices','period_start_time'),
                ('ca_queries','start_time'),('ca_lineage','event_time'),
                ('ca_ml_runs','start_time'),('ca_audit','event_time'),
                ('ca_pipeline_updates','period_start_time')]:
    try:
        coverage=spark.sql(f'SELECT account_id,workspace_id,count(*) observed_rows,min({ts}) first_observed,max({ts}) last_observed '
                           f'FROM {view} GROUP BY account_id,workspace_id')
        rows=[r.asDict() for r in coverage.collect()]
        record('COVERAGE:'+view,'OBSERVED' if rows else 'EMPTY',workspace_coverage=rows)
        display(coverage)
    except Exception as exc: record('COVERAGE:'+view,'UNAVAILABLE',error_type=type(exc).__name__)
# COMMAND ----------
QUERIES = [{'id': 'E01', 'title': 'Observed account, cloud and workspace activity', 'sql': 'SELECT account_id, cloud, workspace_id, min(usage_date) first_usage_date,\n       max(usage_date) last_usage_date, count(*) billing_records\nFROM ca_usage GROUP BY account_id, cloud, workspace_id\nORDER BY account_id, workspace_id', 'note': 'Observed billing footprint only; no usage does not prove a workspace does not exist.', 'group': 'CORE'}, {'id': 'B01', 'title': 'Signed usage by SKU and unit', 'sql': "SELECT account_id, workspace_id, cloud, sku_name, usage_unit,\n       sum(usage_quantity) net_quantity,\n       count_if(record_type = 'RETRACTION') retraction_records,\n       count_if(record_type = 'RESTATEMENT') restatement_records\nFROM ca_usage GROUP BY ALL ORDER BY net_quantity DESC", 'note': 'Retain ORIGINAL, RETRACTION and RESTATEMENT. Never aggregate unlike usage units or treat quantities as money.', 'group': 'CORE'}, {'id': 'B02', 'title': 'Daily time-valid list-price estimate and coverage', 'sql': "WITH pieces AS (\n SELECT u.account_id,u.workspace_id,u.usage_date,u.sku_name,u.usage_unit,\n        p.currency_code,u.record_id,\n        u.usage_quantity *\n        CASE WHEN u.usage_end_time > u.usage_start_time THEN\n          timestampdiff(MICROSECOND,\n            greatest(u.usage_start_time,p.price_start_time),\n            least(u.usage_end_time,coalesce(p.price_end_time,u.usage_end_time))) * 1.0 /\n          timestampdiff(MICROSECOND,u.usage_start_time,u.usage_end_time)\n        ELSE 1.0 END quantity_piece,\n        cast(p.pricing.effective_list.default AS DECIMAL(20,10)) rate\n FROM ca_usage u LEFT JOIN system.billing.list_prices p\n ON u.account_id=p.account_id AND u.cloud=p.cloud AND u.sku_name=p.sku_name\n AND u.usage_unit=p.usage_unit AND p.currency_code='USD'\n AND ((u.usage_end_time>u.usage_start_time AND u.usage_start_time<coalesce(p.price_end_time,TIMESTAMP '9999-12-31 00:00:00')\n       AND u.usage_end_time>p.price_start_time)\n OR (u.usage_end_time=u.usage_start_time AND u.usage_start_time>=p.price_start_time\n       AND u.usage_start_time<coalesce(p.price_end_time,TIMESTAMP '9999-12-31 00:00:00')))\n), coverage AS (\n SELECT account_id,workspace_id,usage_date,sku_name,usage_unit,\n        count(*) usage_records,sum(usage_quantity) net_quantity\n FROM ca_usage GROUP BY ALL\n), priced AS (\n SELECT account_id,workspace_id,usage_date,sku_name,usage_unit,\n        sum(quantity_piece*rate) estimated_list_usd,\n        sum(CASE WHEN rate IS NOT NULL THEN quantity_piece ELSE 0 END) priced_net_quantity,\n        count(DISTINCT CASE WHEN rate IS NULL THEN record_id END) unmatched_records\n FROM pieces GROUP BY ALL\n)\nSELECT c.*, p.estimated_list_usd,p.priced_net_quantity,p.unmatched_records,\n       c.net_quantity-p.priced_net_quantity unpriced_net_quantity\nFROM coverage c JOIN priced p USING(account_id,workspace_id,usage_date,sku_name,usage_unit)\nORDER BY usage_date,estimated_list_usd DESC", 'note': 'USD list estimate, not invoice cost. Splits usage at price changes assuming uniform consumption within each billing interval. Check P02 for overlapping prices and unmatched records. Negative corrections can cancel quantity, so inspect record coverage too.', 'group': 'CORE'}, {'id': 'P02', 'title': 'List-price interval overlap quality check', 'sql': "WITH p AS (\n SELECT *,max(coalesce(price_end_time,TIMESTAMP '9999-12-31 00:00:00')) OVER (\n PARTITION BY account_id,cloud,sku_name,usage_unit,currency_code\n ORDER BY price_start_time ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) prior_max_end\n FROM system.billing.list_prices WHERE currency_code='USD'\n)\nSELECT account_id,cloud,sku_name,usage_unit,currency_code,price_start_time,price_end_time,prior_max_end\nFROM p WHERE prior_max_end>price_start_time", 'note': 'Must return zero rows before using B02. Overlapping prices multiply usage. B02 currency is deliberately fixed to USD.', 'group': 'CORE'}, {'id': 'B03', 'title': 'Direct billing attribution to jobs and resources', 'sql': 'SELECT account_id,workspace_id,sku_name,usage_unit,\n       usage_metadata.job_id job_id,usage_metadata.job_run_id job_run_id,\n       usage_metadata.cluster_id cluster_id,usage_metadata.warehouse_id warehouse_id,\n       sum(usage_quantity) net_quantity\nFROM ca_usage GROUP BY ALL ORDER BY net_quantity DESC', 'note': 'Direct metadata attribution. Missing job IDs on shared all-purpose compute must stay unallocated; do not duplicate its entire bill onto every task.', 'group': 'CORE'}, {'id': 'B04', 'title': 'Billing tag completeness', 'sql': "SELECT account_id,workspace_id,sku_name,usage_unit,\n       count(*) records,\n       count_if(nullif(trim(element_at(custom_tags,'env')),'') IS NULL) records_missing_env,\n       count_if(nullif(trim(element_at(custom_tags,'owner')),'') IS NULL) records_missing_owner,\n       count_if(nullif(trim(element_at(custom_tags,'cost_center')),'') IS NULL) records_missing_cost_center,\n       sum(usage_quantity) net_quantity\nFROM ca_usage GROUP BY ALL ORDER BY records DESC", 'note': 'Adapt these three case-sensitive tag keys to IFBI standards. Completeness is a record count, not a financial allocation.', 'group': 'CORE'}, {'id': 'B05', 'title': 'Daily and month-end usage baseline', 'sql': "SELECT account_id,workspace_id,usage_date,sku_name,usage_unit,\n       CASE WHEN day(usage_date)>=day(last_day(usage_date))-2 THEN 'LAST_3_CALENDAR_DAYS'\n            ELSE 'OTHER_DAYS' END calendar_bucket,\n       sum(usage_quantity) net_quantity\nFROM ca_usage GROUP BY ALL ORDER BY usage_date", 'note': 'Calendar marker only; replace with the actual IFBI financial-close calendar. Compare daily averages and workload mix, not unequal bucket totals.', 'group': 'CORE'}, {'id': 'C01', 'title': 'Latest live classic cluster settings', 'sql': 'SELECT account_id,workspace_id,cluster_id,cluster_name,owned_by,cluster_source,\n       dbr_version,data_security_mode,policy_id,driver_node_type,worker_node_type,\n       worker_count,min_autoscale_workers,max_autoscale_workers,auto_termination_minutes,\n       driver_instance_pool_id,worker_instance_pool_id,tags,change_time\nFROM ca_clusters WHERE delete_time IS NULL ORDER BY workspace_id,cluster_id', 'note': 'Latest configuration snapshot; not configuration at historical run time. Jobs clusters already deleted are intentionally excluded here.', 'group': 'CORE'}, {'id': 'C02', 'title': 'Historical classic configuration changes', 'sql': 'SELECT account_id,workspace_id,cluster_id,change_time,delete_time,cluster_source,\n       dbr_version,driver_node_type,worker_node_type,worker_count,\n       min_autoscale_workers,max_autoscale_workers,data_security_mode,policy_id\nFROM ca_cluster_history\nWHERE change_time >= (SELECT start_ts FROM ca_parameters)\nAND change_time < (SELECT end_ts FROM ca_parameters)\nORDER BY workspace_id,cluster_id,change_time', 'note': 'Drift/change evidence. Use a time-valid join for historical attribution; joining latest settings to old runs is misleading.', 'group': 'CORE'}, {'id': 'C03', 'title': 'Classic node utilization by driver and worker', 'sql': 'SELECT account_id,workspace_id,cluster_id,driver,count(*) node_samples,\n       count(DISTINCT instance_id) observed_instances,\n       sum(sample_seconds)/3600.0 observed_node_hours,\n       sum(cpu_busy*sample_seconds)/nullif(sum(sample_seconds),0) duration_weighted_cpu_percent,\n       percentile_approx(cpu_busy,array(0.5,0.95,0.99)) cpu_p50_p95_p99,\n       percentile_approx(mem_used_percent,array(0.5,0.95,0.99)) memory_p50_p95_p99,\n       percentile_approx(cpu_wait_percent,0.95) io_wait_p95,\n       max(mem_swap_percent) peak_swap_percent\nFROM ca_nodes GROUP BY account_id,workspace_id,cluster_id,driver\nORDER BY observed_node_hours DESC', 'note': 'Classic compute only. Node-sample percentiles are not per-run metrics or core-weighted utilization. Memory includes background processes; examine individual nodes and Spark evidence.', 'group': 'CORE'}, {'id': 'C04', 'title': 'Per-instance pressure to expose hidden skew', 'sql': 'SELECT account_id,workspace_id,cluster_id,driver,instance_id,node_type,count(*) samples,\n       percentile_approx(cpu_busy,0.95) cpu_p95,\n       percentile_approx(mem_used_percent,0.95) memory_p95,\n       max(mem_used_percent) memory_peak,max(cpu_wait_percent) io_wait_peak\nFROM ca_nodes GROUP BY ALL ORDER BY memory_peak DESC', 'note': 'A healthy cluster average can hide a saturated executor or driver. This is evidence to inspect partition skew, not proof of it.', 'group': 'CORE'}, {'id': 'C05', 'title': 'Low-CPU node time screening', 'sql': 'SELECT account_id,workspace_id,cluster_id,driver,\n       sum(sample_seconds)/3600.0 observed_node_hours,\n       sum(CASE WHEN cpu_busy<10 THEN sample_seconds ELSE 0 END)/3600.0 low_cpu_node_hours,\n       sum(CASE WHEN cpu_busy<10 THEN sample_seconds ELSE 0 END)/nullif(sum(sample_seconds),0) low_cpu_fraction\nFROM ca_nodes GROUP BY ALL ORDER BY low_cpu_node_hours DESC', 'note': '10% is a screening threshold, not an idle or savings definition. IO-bound, stateful and latency-sensitive jobs may legitimately have low CPU.', 'group': 'CORE'}, {'id': 'C06', 'title': 'Observed worker scale by minute', 'sql': "SELECT account_id,workspace_id,cluster_id,date_trunc('MINUTE',start_time) sample_minute,\n       count(DISTINCT CASE WHEN NOT driver THEN instance_id END) observed_workers,\n       avg(CASE WHEN NOT driver THEN cpu_busy END) worker_cpu_avg,\n       max(CASE WHEN NOT driver THEN mem_used_percent END) hottest_worker_memory\nFROM ca_nodes GROUP BY ALL ORDER BY workspace_id,cluster_id,sample_minute", 'note': 'Observed minute samples can miss short-lived nodes; compare to configured min/max and provisioning events. Driver-only clusters can have zero workers.', 'group': 'CORE'}, {'id': 'C07', 'title': 'Runtime, access-mode and policy distribution', 'sql': 'SELECT account_id,workspace_id,cluster_source,dbr_version,data_security_mode,policy_id,\n       count(*) latest_known_clusters,count_if(delete_time IS NULL) currently_not_deleted\nFROM ca_clusters GROUP BY ALL ORDER BY latest_known_clusters DESC', 'note': 'Includes latest records for deleted historical job clusters. Absence of policy_id is a review candidate, not proof that a policy was bypassed.', 'group': 'CORE'}, {'id': 'C08', 'title': 'Node hardware and GPU capability', 'sql': 'SELECT c.account_id,c.workspace_id,c.cluster_id,c.cluster_source,c.dbr_version,\n       c.worker_node_type,n.core_count,n.memory_mb,n.gpu_count\nFROM ca_clusters c LEFT JOIN system.compute.node_types n\nON c.account_id=n.account_id AND c.worker_node_type=n.node_type\nORDER BY n.gpu_count DESC', 'note': 'Hardware inventory only. A GPU node type is not evidence of GPU utilization; use logged GPU metrics. Fleet names may not match a concrete node type.', 'group': 'CORE'}, {'id': 'J01', 'title': 'Latest job ownership and tags', 'sql': 'SELECT account_id,workspace_id,job_id,name,creator_id,run_as,tags,change_time,delete_time\nFROM ca_jobs ORDER BY workspace_id,job_id', 'note': 'Creation and run-as identities are not necessarily the business, on-call or budget owners. SDK inventory supplies current schedules, caps, retry rules and task DAGs.', 'group': 'CORE'}, {'id': 'J02', 'title': 'Job run latency and reliability', 'sql': "SELECT account_id,workspace_id,job_id,count(*) observed_runs,\n       count_if(result_state='SUCCEEDED') succeeded,\n       count_if(result_state IS NULL) unknown_or_nonterminal,\n       count_if(NOT left_censored AND result_state IS NOT NULL) complete_eligible_runs,\n       percentile_approx(CASE WHEN NOT left_censored AND result_state IS NOT NULL\n                        THEN elapsed_seconds END,array(0.5,0.95,0.99)) elapsed_seconds_p50_p95_p99,\n       max(CASE WHEN NOT left_censored AND result_state IS NOT NULL THEN elapsed_seconds END) worst_elapsed_seconds\nFROM ca_runs GROUP BY account_id,workspace_id,job_id ORDER BY worst_elapsed_seconds DESC", 'note': 'One row per logical observed run after hourly slices are combined. Left-censored and nonterminal observations are excluded from duration percentiles. Percentiles pool outcomes; use J04 for outcome/calendar segmentation. Low sample counts reduce confidence.', 'group': 'CORE'}, {'id': 'J03', 'title': 'Failure and termination categories', 'sql': "SELECT account_id,workspace_id,job_id,result_state,termination_code,count(*) runs\nFROM ca_runs WHERE result_state IS NOT NULL AND result_state<>'SUCCEEDED'\nGROUP BY ALL ORDER BY runs DESC", 'note': 'Do not equate every non-success with compute shortage; join incident RCA and run details. Billing cost remains payable on failed runs.', 'group': 'CORE'}, {'id': 'J04', 'title': 'Daily job behavior and calendar peaks', 'sql': 'SELECT account_id,workspace_id,job_id,to_date(run_start) run_date,result_state,\n       count(*) runs,percentile_approx(elapsed_seconds,0.95) elapsed_p95_seconds\nFROM ca_runs WHERE NOT left_censored AND result_state IS NOT NULL\nGROUP BY ALL ORDER BY run_date,elapsed_p95_seconds DESC', 'note': 'UTC date. Map to an approved business calendar/timezone before deciding which days are financial-close peaks.', 'group': 'CORE'}, {'id': 'J05', 'title': 'Task duration and compute identity', 'sql': "SELECT account_id,workspace_id,job_id,task_key,compute_ids,count(*) task_attempts,\n       percentile_approx(CASE WHEN NOT left_censored AND result_state IS NOT NULL\n                         THEN elapsed_seconds END,array(0.5,0.95,0.99)) task_elapsed_seconds,\n       count_if(result_state IS NOT NULL AND result_state<>'SUCCEEDED') non_success_attempts\nFROM ca_tasks GROUP BY ALL ORDER BY task_attempts DESC", 'note': 'Task run_id identifies a task attempt; job_run_id identifies its parent job run. Parallel task seconds must not be added and called job elapsed time.', 'group': 'CORE'}, {'id': 'J06', 'title': 'Task setup, queue and execution phases', 'sql': 'WITH attempts AS (\n SELECT account_id,workspace_id,job_id,job_run_id,run_id,task_key,\n        max(setup_duration_seconds) setup_seconds,\n        max(execution_duration_seconds) execution_seconds,\n        max(cleanup_duration_seconds) cleanup_seconds,\n        max(result_state) result_state\n FROM ca_task_slices GROUP BY account_id,workspace_id,job_id,job_run_id,run_id,task_key\n)\nSELECT account_id,workspace_id,job_id,task_key,count(*) attempts,\n       count_if(setup_seconds IS NULL) missing_setup_attempts,\n       percentile_approx(setup_seconds,0.95) setup_p95_seconds,\n       percentile_approx(execution_seconds,0.95) execution_p95_seconds,\n       percentile_approx(cleanup_seconds,0.95) cleanup_p95_seconds\nFROM attempts WHERE result_state IS NOT NULL GROUP BY account_id,workspace_id,job_id,task_key\nORDER BY setup_p95_seconds DESC', 'note': 'Task setup/execution/cleanup columns depend on emitted schema and history; zero is not proof of zero overhead. MAX avoids duplicating run-level phase values across hourly slices. Task timeline does not expose job queue time; selected SDK run samples supplement it.', 'group': 'OPTIONAL'}, {'id': 'J07', 'title': 'Exact observed task interval overlap', 'sql': 'WITH endpoints AS (\n SELECT account_id,workspace_id,greatest(task_start,p.start_ts) t,1 delta\n FROM ca_tasks CROSS JOIN ca_parameters p WHERE task_end>p.start_ts AND task_start<p.end_ts\n UNION ALL\n SELECT account_id,workspace_id,least(task_end,p.end_ts) t,-1 delta\n FROM ca_tasks CROSS JOIN ca_parameters p WHERE task_end>p.start_ts AND task_start<p.end_ts\n), net AS (SELECT account_id,workspace_id,t,sum(delta) d FROM endpoints GROUP BY ALL), levels AS (\n SELECT *,sum(d) OVER(PARTITION BY account_id,workspace_id ORDER BY t ROWS UNBOUNDED PRECEDING) concurrent_task_intervals\n FROM net\n)\nSELECT account_id,workspace_id,max(concurrent_task_intervals) peak_observed_task_overlap\nFROM levels GROUP BY account_id,workspace_id', 'note': 'Half-open intervals; starts/ends at the same timestamp are netted before cumulative sum. Includes setup/wait inside task intervals, not simultaneous Spark stages. Nonterminal history can be incomplete due to delivery lag.', 'group': 'CORE'}, {'id': 'J08', 'title': 'Task-to-cluster/warehouse sharing map', 'sql': 'WITH links AS (\n SELECT DISTINCT account_id,workspace_id,job_id,task_key,explode(compute_ids) compute_id FROM ca_tasks\n)\nSELECT l.*,c.cluster_source,c.dbr_version,c.policy_id,w.warehouse_type,w.warehouse_name\nFROM links l LEFT JOIN ca_clusters c\nON l.account_id=c.account_id AND l.workspace_id=c.workspace_id AND l.compute_id=c.cluster_id\nLEFT JOIN ca_warehouses w\nON l.account_id=w.account_id AND l.workspace_id=w.workspace_id AND l.compute_id=w.warehouse_id\nORDER BY workspace_id,compute_id,job_id', 'note': 'Latest known resource label only, not historical settings. Multiple jobs using the same interactive cluster or warehouse are candidates for contention review.', 'group': 'CORE'}, {'id': 'J09', 'title': 'Direct DBUs per successful job run', 'sql': "WITH billed AS (\n SELECT account_id,workspace_id,usage_metadata.job_id job_id,usage_metadata.job_run_id run_id,\n        sum(usage_quantity) net_dbus\n FROM ca_usage WHERE usage_unit='DBU' AND usage_metadata.job_id IS NOT NULL\n AND usage_metadata.job_run_id IS NOT NULL GROUP BY ALL\n)\nSELECT b.account_id,b.workspace_id,b.job_id,count(*) directly_attributed_runs,\n       sum(b.net_dbus) attributed_dbus_all_outcomes,\n       count_if(r.result_state='SUCCEEDED') successful_attributed_runs,\n       sum(b.net_dbus)/nullif(count_if(r.result_state='SUCCEEDED'),0) dbus_all_outcomes_per_success,\n       sum(CASE WHEN r.result_state='SUCCEEDED' THEN b.net_dbus END)/\n          nullif(count_if(r.result_state='SUCCEEDED'),0) dbus_successful_runs_only_average,\n       count_if(r.run_id IS NULL) runs_without_regional_timeline\nFROM billed b LEFT JOIN ca_runs r\nON b.account_id=r.account_id AND b.workspace_id=r.workspace_id AND b.job_id=r.job_id AND b.run_id=r.run_id\nGROUP BY b.account_id,b.workspace_id,b.job_id ORDER BY attributed_dbus_all_outcomes DESC", 'note': 'Windowed direct DBU attribution, not complete run cost when billing/run crosses the window; repeat over aligned complete-run windows for unit economics. Missing IDs and other regions stay visible. Failures are included in first unit metric.', 'group': 'CORE'}, {'id': 'W01', 'title': 'Latest SQL warehouse configuration', 'sql': 'SELECT account_id,workspace_id,warehouse_id,warehouse_name,warehouse_type,warehouse_size,\n       min_clusters,max_clusters,auto_stop_minutes,tags,change_time,delete_time\nFROM ca_warehouses ORDER BY workspace_id,warehouse_id', 'note': 'Inventory all types actually present; it does not recommend enabling serverless. Existing serverless use requires policy review if private compute is mandated.', 'group': 'CORE'}, {'id': 'W02', 'title': 'Warehouse start/stop/scale evidence', 'sql': 'SELECT account_id,workspace_id,warehouse_id,event_type,count(*) events,max(cluster_count) max_reported_clusters\nFROM ca_warehouse_events CROSS JOIN ca_parameters p\nWHERE event_time>=p.start_ts AND event_time<p.end_ts GROUP BY ALL ORDER BY events DESC', 'note': 'Scale events add/remove clusters; resizing a warehouse is a different change. This is not CPU or exact active-query telemetry.', 'group': 'CORE'}, {'id': 'W03', 'title': 'Warehouse state durations with boundary seed', 'sql': "WITH intervals AS (\n SELECT account_id,workspace_id,warehouse_id,event_type,cluster_count,event_time s,\n        lead(event_time) OVER(PARTITION BY account_id,workspace_id,warehouse_id ORDER BY event_time) e\n FROM ca_warehouse_events\n), clipped AS (\n SELECT account_id,workspace_id,warehouse_id,event_type,cluster_count,\n        greatest(s,p.start_ts) s,least(coalesce(e,p.end_ts),p.end_ts) e\n FROM intervals CROSS JOIN ca_parameters p\n WHERE s<p.end_ts AND coalesce(e,p.end_ts)>p.start_ts\n)\nSELECT account_id,workspace_id,warehouse_id,\n       min(s) first_observed_state_time,\n       sum(CASE WHEN event_type IN ('RUNNING','SCALED_UP','SCALED_DOWN')\n                THEN timestampdiff(SECOND,s,e) ELSE 0 END)/3600.0 observed_running_hours,\n       sum(CASE WHEN event_type IN ('RUNNING','SCALED_UP','SCALED_DOWN')\n                THEN timestampdiff(SECOND,s,e)*cluster_count ELSE 0 END)/3600.0 observed_cluster_hours,\n       sum(CASE WHEN event_type='STARTING' THEN timestampdiff(SECOND,s,e) ELSE 0 END)/3600.0 starting_hours\nFROM clipped GROUP BY account_id,workspace_id,warehouse_id", 'note': 'Uses all available earlier events for state at window start. Missing seed => unknown initial state; first_observed_state_time exposes this. Excludes STOPPING from running hours, so not invoice uptime. Conflicting equal-timestamp events need review; do not turn this directly into savings.', 'group': 'CORE'}, {'id': 'Q01', 'title': 'SQL latency and queue by client', 'sql': "SELECT account_id,workspace_id,compute.warehouse_id warehouse_id,client_application,\n       count(*) statements,count(DISTINCT executed_by) observed_principals,\n       count_if(execution_status='FINISHED') finished,\n       count_if(execution_status='FAILED') failed,\n       count_if(execution_status='CANCELED') canceled,\n       percentile_approx(total_duration_ms/1000.0,array(0.5,0.95,0.99)) latency_seconds_p50_p95_p99,\n       percentile_approx(waiting_at_capacity_duration_ms/1000.0,0.95) capacity_queue_p95_seconds,\n       percentile_approx(waiting_for_compute_duration_ms/1000.0,0.95) compute_wait_p95_seconds,\n       percentile_approx(execution_duration_ms/1000.0,0.95) execution_p95_seconds\nFROM ca_queries GROUP BY account_id,workspace_id,compute.warehouse_id,client_application\nORDER BY statements DESC", 'note': 'Completed statements started within the window. Includes failed/canceled statements in pooled percentiles; filter FINISHED for success latency. Databricks statement time excludes BI rendering and result fetch. Client names do not prove Import vs DirectQuery.', 'group': 'CORE'}, {'id': 'Q02', 'title': 'Expensive SQL benchmark candidates without query text', 'sql': 'SELECT account_id,workspace_id,statement_id,compute.warehouse_id warehouse_id,client_application,\n       execution_status,total_duration_ms/1000.0 duration_seconds,\n       waiting_at_capacity_duration_ms/1000.0 capacity_wait_seconds,\n       read_bytes,read_rows,produced_rows,spilled_local_bytes,shuffle_read_bytes,\n       written_bytes,written_rows,from_result_cache\nFROM ca_queries ORDER BY total_duration_ms DESC LIMIT 100', 'note': 'Use statement IDs to open the query profile inside IFBI. Query text, parameter values and raw errors are excluded. Generic classic Spark notebook/job SQL is not fully represented in query.history.', 'group': 'CORE'}, {'id': 'Q03', 'title': 'Warehouse in-flight statement concurrency', 'sql': 'WITH endpoints AS (\n SELECT account_id,workspace_id,compute.warehouse_id warehouse_id,\n        greatest(start_time,p.start_ts) t,1 delta\n FROM ca_query_overlap CROSS JOIN ca_parameters p\n WHERE compute.warehouse_id IS NOT NULL AND end_time>start_time\n UNION ALL\n SELECT account_id,workspace_id,compute.warehouse_id warehouse_id,\n        least(end_time,p.end_ts) t,-1 delta\n FROM ca_query_overlap CROSS JOIN ca_parameters p\n WHERE compute.warehouse_id IS NOT NULL AND end_time>start_time\n), net AS (SELECT account_id,workspace_id,warehouse_id,t,sum(delta) d FROM endpoints GROUP BY ALL), levels AS (\n SELECT *,sum(d) OVER(PARTITION BY account_id,workspace_id,warehouse_id ORDER BY t ROWS UNBOUNDED PRECEDING) inflight\n FROM net\n)\nSELECT account_id,workspace_id,warehouse_id,max(inflight) peak_observed_inflight_statements\nFROM levels GROUP BY account_id,workspace_id,warehouse_id', 'note': 'Exact overlap of recorded request intervals, including queue/start/compile. NOT exact simultaneously executing queries. Active execution concurrency needs warehouse monitoring/metrics. Includes completed queries crossing either boundary; running statements absent from history are unknown.', 'group': 'CORE'}, {'id': 'Q04', 'title': 'Hourly demand and queue heat map', 'sql': "SELECT account_id,workspace_id,compute.warehouse_id warehouse_id,\n       date_trunc('HOUR',start_time) utc_hour,client_application,count(*) statements,\n       sum(execution_duration_ms)/1000.0 total_execution_seconds,\n       sum(waiting_at_capacity_duration_ms)/1000.0 total_capacity_wait_seconds,\n       percentile_approx(total_duration_ms/1000.0,0.95) latency_p95_seconds\nFROM ca_queries GROUP BY ALL ORDER BY utc_hour,statements DESC", 'note': 'Counts starts per hour, not concurrency. Work is attributed to its start hour; a long query may execute across later hours. Rebucket in approved business timezone for scheduling.', 'group': 'CORE'}, {'id': 'Q05', 'title': 'Result-cache and scan efficiency', 'sql': 'SELECT account_id,workspace_id,compute.warehouse_id warehouse_id,client_application,\n       count(*) statements,count_if(from_result_cache) result_cache_hits,\n       count_if(from_result_cache)*1.0/nullif(count(*),0) result_cache_fraction,\n       sum(read_bytes) total_read_bytes,sum(spilled_local_bytes) total_spill_bytes,\n       sum(shuffle_read_bytes) total_shuffle_read_bytes,\n       avg(read_io_cache_percent) avg_query_io_cache_percent,\n       percentile_approx(produced_rows,0.95) result_rows_p95\nFROM ca_queries GROUP BY ALL ORDER BY total_read_bytes DESC', 'note': 'Average query IO-cache percent is not a byte-weighted ratio. Keep warm/cold cache benchmarks separate; IO caching differs from result caching.', 'group': 'CORE'}, {'id': 'Q06', 'title': 'Dashboard, Genie and job SQL provenance', 'sql': 'SELECT account_id,workspace_id,compute.warehouse_id warehouse_id,\n       query_source.dashboard_id dashboard_id,query_source.genie_space_id genie_space_id,\n       query_source.job_info.job_id job_id,client_application,\n       count(*) statements,count(DISTINCT executed_by) observed_principals,\n       percentile_approx(total_duration_ms/1000.0,0.95) latency_p95_seconds\nFROM ca_queries GROUP BY ALL ORDER BY statements DESC', 'note': 'Only populated supported query sources. Shared service-principal execution does not reveal individual Power BI viewers; NULL source is unattributed, not unused.', 'group': 'OPTIONAL'}, {'id': 'L01', 'title': 'Observed workload data lineage', 'sql': 'SELECT account_id,workspace_id,entity_type,entity_id,source_table_full_name,target_table_full_name,\n       count(*) observed_events,min(event_time) first_seen,max(event_time) last_seen\nFROM ca_lineage GROUP BY ALL ORDER BY observed_events DESC', 'note': 'Captured lineage is a subset of access. It does not prove completeness, CDC commit latency or an end-to-end business dependency graph. Paths are excluded.', 'group': 'CORE'}, {'id': 'L02', 'title': 'Visible Unity Catalog table estate', 'sql': "SELECT table_catalog,table_schema,table_type,data_source_format,count(*) tables\nFROM system.information_schema.tables WHERE table_catalog<>'system'\nGROUP BY ALL ORDER BY table_catalog,table_schema", 'note': 'Current metastore visibility only, not every account/metastore and not Hive metastore. No data scans. T01 supplies selected-table bytes/files/layout.', 'group': 'CORE'}, {'id': 'L03', 'title': 'Visible column classification tags', 'sql': 'SELECT catalog_name,schema_name,table_name,tag_name,tag_value,count(*) tagged_columns\nFROM system.information_schema.column_tags GROUP BY ALL ORDER BY catalog_name,schema_name,table_name', 'note': 'Tag names/values are metadata. A tag does not prove correct classification or enforcement. An absent row can mean no tag or insufficient visibility.', 'group': 'CORE'}, {'id': 'L04', 'title': 'Visible table privileges', 'sql': "SELECT table_catalog,table_schema,table_name,grantee,privilege_type,is_grantable\nFROM system.information_schema.table_privileges\nWHERE table_catalog<>'system' ORDER BY table_catalog,table_schema,table_name,grantee", 'note': 'Reported privilege rows are not a full effective-access or group-membership analysis. Include catalog/schema grants, bindings, SCIM and negative access tests.', 'group': 'OPTIONAL'}, {'id': 'L05', 'title': 'Visible row filters and column masks', 'sql': "SELECT 'ROW_FILTER' control,to_json(struct(*)) metadata\nFROM system.information_schema.row_filters\nUNION ALL\nSELECT 'COLUMN_MASK' control,to_json(struct(*)) metadata\nFROM system.information_schema.column_masks", 'note': 'Inventory metadata only, not a complete ABAC policy inventory or proof of protection; inspect governed policies and plans. Control function arguments can contain metadata requiring internal review.', 'group': 'OPTIONAL'}, {'id': 'M01', 'title': 'MLflow experiment workload and reliability', 'sql': "SELECT account_id,workspace_id,experiment_id,created_by,count(*) runs,\n       count_if(status='FINISHED') finished,count_if(status='FAILED') failed,\n       count_if(end_time IS NULL) open_runs,\n       percentile_approx(CASE WHEN end_time IS NOT NULL THEN timestampdiff(SECOND,start_time,end_time) END,\n                         array(0.5,0.95,0.99)) run_seconds_p50_p95_p99\nFROM ca_ml_runs GROUP BY account_id,workspace_id,experiment_id,created_by ORDER BY runs DESC", 'note': 'MLflow tracked-run wall time can include orchestration and nested trials; not pure model-fit time. Missing MLflow data does not prove ML is out of scope.', 'group': 'OPTIONAL'}, {'id': 'M02', 'title': 'Logged ML system metrics and GPU evidence', 'sql': "SELECT r.account_id,r.workspace_id,r.experiment_id,m.metric_name,count(*) samples,\n       min(m.metric_value) minimum,avg(m.metric_value) sample_average,max(m.metric_value) maximum\nFROM system.mlflow.run_metrics_history m JOIN ca_ml_runs r\nON m.account_id=r.account_id AND m.workspace_id=r.workspace_id AND m.run_id=r.run_id\nCROSS JOIN ca_parameters p\nWHERE m.metric_time>=p.start_ts AND m.metric_time<p.end_ts\nAND (lower(m.metric_name) LIKE '%gpu%' OR lower(m.metric_name) LIKE '%cpu%'\n OR lower(m.metric_name) LIKE '%memory%')\nGROUP BY r.account_id,r.workspace_id,r.experiment_id,m.metric_name ORDER BY samples DESC", 'note': 'Only metrics actually logged. Units/names must be verified, sampling may be irregular, and GPU memory allocation does not prove compute saturation. No metrics => UNKNOWN.', 'group': 'OPTIONAL'}, {'id': 'M03', 'title': 'Observed ML experiment interval overlap', 'sql': 'WITH points AS (\n SELECT account_id,workspace_id,greatest(start_time,p.start_ts) t,1 d\n FROM ca_ml_overlap CROSS JOIN ca_parameters p\n UNION ALL\n SELECT account_id,workspace_id,least(end_time,p.end_ts) t,-1 d\n FROM ca_ml_overlap CROSS JOIN ca_parameters p\n), net AS (SELECT account_id,workspace_id,t,sum(d) d FROM points GROUP BY ALL), levels AS (\n SELECT *,sum(d) OVER(PARTITION BY account_id,workspace_id ORDER BY t ROWS UNBOUNDED PRECEDING) n FROM net\n)\nSELECT account_id,workspace_id,max(n) peak_tracked_run_overlap FROM levels GROUP BY account_id,workspace_id', 'note': 'Completed tracked runs overlapping the window. Nested MLflow runs can overlap without using separate compute; not simultaneous training workers.', 'group': 'OPTIONAL'}, {'id': 'M04', 'title': 'AI and serving SKU usage screening', 'sql': "SELECT account_id,workspace_id,sku_name,usage_unit,sum(usage_quantity) net_quantity\nFROM ca_usage WHERE lower(sku_name) RLIKE 'serving|inference|training|vector|agent|genie'\nGROUP BY ALL ORDER BY net_quantity DESC", 'note': 'SKU-name heuristic only; verify actual product metadata and endpoint configuration. Absence does not prove no external AI processing.', 'group': 'CORE'}, {'id': 'A01', 'title': 'Audited control-change activity', 'sql': "SELECT account_id,workspace_id,service_name,action_name,count(*) events,max(event_time) most_recent\nFROM ca_audit\nWHERE lower(action_name) RLIKE 'create|edit|update|delete|permission|grant|revoke|resize'\nGROUP BY ALL ORDER BY events DESC", 'note': 'Audit action names vary by service. This heuristic indicates changes to inspect; it cannot prove IaC drift, policy bypass, approval or successful enforcement.', 'group': 'OPTIONAL'}, {'id': 'A02', 'title': 'Audited unsuccessful requests', 'sql': 'SELECT account_id,workspace_id,service_name,action_name,response.statusCode status_code,count(*) requests\nFROM ca_audit WHERE response.statusCode>=400 GROUP BY ALL ORDER BY requests DESC', 'note': 'Raw request parameters, SQL, identity payloads and error messages are excluded. Dedicated compute audit access can have extra serverless-related prerequisites; skip rather than enable an unapproved feature.', 'group': 'OPTIONAL'}, {'id': 'P01', 'title': 'Pipeline latest inventory', 'sql': 'SELECT account_id,workspace_id,pipeline_id,name,change_time,delete_time\nFROM ca_pipelines ORDER BY workspace_id,pipeline_id', 'note': 'SDK pipeline detail supplies current triggered/continuous, compute and library configuration. Inventory alone does not show state size or data-quality throughput.', 'group': 'OPTIONAL'}, {'id': 'P03', 'title': 'Pipeline update observed timeline', 'sql': 'SELECT account_id,workspace_id,pipeline_id,update_id,\n       min(period_start_time) observed_start,max(period_end_time) observed_end,\n       timestampdiff(SECOND,min(period_start_time),max(period_end_time)) observed_elapsed_seconds,\n       count(*) timeline_slices\nFROM ca_pipeline_updates GROUP BY account_id,workspace_id,pipeline_id,update_id\nORDER BY observed_elapsed_seconds DESC', 'note': 'Observed spans can be censored at either boundary; not complete update latency. Use selected pipeline event logs for per-flow backlog and quality outcomes.', 'group': 'OPTIONAL'}]
selected_ids={x.strip().upper() for x in widget('query_ids').split(',') if x.strip()}
selected_groups={x.strip().upper() for x in widget('run_groups').split(',') if x.strip()}
unknown_ids=selected_ids-{q['id'] for q in QUERIES}
assert not unknown_ids, 'Unknown query IDs: '+str(unknown_ids)
for q in QUERIES:
    if selected_ids and q['id'] not in selected_ids: continue
    if not selected_ids and q['group'] not in selected_groups: continue
    query(q['id'],q['title'],q['sql'],q['note'])

# COMMAND ----------
# MAGIC %md
# MAGIC ## Read-only workspace API inventory
# MAGIC These calls cover the **current workspace only**, even if SQL scope is `*`.
# MAGIC Run this notebook in each workspace for full configuration coverage. SDK uses notebook-native authentication.
# MAGIC No token input, secret reads, package installs, endpoint invocations or infrastructure changes.
# MAGIC Structured allowlists omit SQL text, task arguments, environment-variable values, Spark secrets and raw error text.

def as_dict(obj):
    return obj.as_dict() if hasattr(obj,'as_dict') else obj if isinstance(obj,dict) else {}

def take(d,keys):
    return {k:d[k] for k in keys.split() if k in d}

TAG_KEYS={'env','environment','owner','cost_center','costcenter','domain','workload','team','project'}
def safe_tags(d):
    # Only common allocation keys; confirm their values are appropriate for internal sharing.
    if isinstance(d,list):
        d={x.get('key'):x.get('value') for x in d if isinstance(x,dict)}
    return {k:v for k,v in (d or {}).items() if str(k).lower() in TAG_KEYS}

SPARK_KEYS={'spark.sql.adaptive.enabled','spark.sql.shuffle.partitions',
 'spark.sql.autoBroadcastJoinThreshold','spark.databricks.io.cache.enabled',
 'spark.speculation','spark.databricks.photon.enabled','spark.sql.session.timeZone',
 'spark.databricks.cluster.profile'}
def safe_cluster(d):
    d=as_dict(d)
    out=take(d,'cluster_id cluster_name creator_user_name state cluster_source spark_version runtime_engine '
             'node_type_id driver_node_type_id num_workers autoscale autotermination_minutes '
             'data_security_mode policy_id instance_pool_id driver_instance_pool_id '
             'enable_elastic_disk start_time terminated_time last_state_loss_time')
    out['custom_tags']=safe_tags(d.get('custom_tags'))
    out['spark_conf']={k:v for k,v in d.get('spark_conf',{}).items() if k in SPARK_KEYS}
    out['init_script_count']=len(d.get('init_scripts',[]))
    out['has_log_destination']=bool(d.get('cluster_log_conf'))
    out['has_custom_container']=bool(d.get('docker_image'))
    for cloud in ['aws_attributes','azure_attributes','gcp_attributes']:
        if cloud in d: out[cloud]=take(d[cloud],'availability first_on_demand spot_bid_price_percent ebs_volume_count ebs_volume_size ebs_volume_type zone_id')
    return out

def safe_library(d):
    # Package coordinates are metadata useful for compatibility; omit repository URLs and credentials.
    if 'pypi' in d: return {'kind':'pypi','package':d['pypi'].get('package')}
    if 'maven' in d: return {'kind':'maven','coordinates':d['maven'].get('coordinates')}
    if 'cran' in d: return {'kind':'cran','package':d['cran'].get('package')}
    return {'kind':next(iter(d),'unknown')}

def safe_job(d):
    d=as_dict(d); s=d.get('settings',{})
    out=take(d,'job_id creator_user_name created_time run_as_user_name')
    out['settings']=take(s,'name max_concurrent_runs timeout_seconds schedule continuous queue run_as edit_mode')
    out['settings']['tags']=safe_tags(s.get('tags'))
    out['settings']['has_event_trigger']=bool(s.get('trigger') or s.get('triggers'))
    out['settings']['job_clusters']=[{'job_cluster_key':x.get('job_cluster_key'),
                                    'new_cluster':safe_cluster(x.get('new_cluster',{}))} for x in s.get('job_clusters',[])]
    tasks=[]
    for task in s.get('tasks',[]):
        row=take(task,'task_key depends_on existing_cluster_id job_cluster_key timeout_seconds '
                      'max_retries min_retry_interval_millis retry_on_timeout run_if')
        row['task_types']=[k for k in task if k.endswith('_task')]
        if 'new_cluster' in task: row['new_cluster']=safe_cluster(task['new_cluster'])
        for kind in row['task_types']:
            row[kind]=take(task[kind],'warehouse_id pipeline_id job_id full_refresh')
        row['libraries']=[safe_library(x) for x in task.get('libraries',[])]
        tasks.append(row)
    out['settings']['tasks']=tasks
    # Values and SQL/task parameters are intentionally omitted.
    out['settings']['parameter_names']=[x.get('name') for x in s.get('parameters',[])]
    return out

def safe_policy(d):
    d=as_dict(d)
    out=take(d,'policy_id name policy_family_id max_clusters_per_user')
    allowed={'spark_version','node_type_id','driver_node_type_id','runtime_engine','num_workers',
             'autoscale.min_workers','autoscale.max_workers','autotermination_minutes','data_security_mode',
             'instance_pool_id','driver_instance_pool_id','aws_attributes.availability','aws_attributes.first_on_demand',
             'dbus_per_hour','cluster_type'}
    for field in ['definition','policy_family_definition_overrides']:
        definition=d.get(field)
        if definition:
            parsed=json.loads(definition) if isinstance(definition,str) else definition
            out[field]={k:v for k,v in parsed.items() if k in allowed or
                        k.startswith('custom_tags.') and k.split('.',1)[1].lower() in TAG_KEYS}
            out[field+'_omitted_rule_count']=len(parsed)-len(out[field])
    return out

def safe_pipeline(d):
    d=as_dict(d); s=d.get('spec',{})
    out=take(d,'pipeline_id name state creator user_id run_as_user_name latest_updates')
    out['spec']=take(s,'name continuous development photon serverless channel edition catalog schema target run_as')
    out['spec']['clusters']=[safe_cluster(c) for c in s.get('clusters',[])]
    out['spec']['library_kinds']=[list(x.keys()) for x in s.get('libraries',[])]
    return out

def safe_warehouse(d):
    d=as_dict(d)
    out=take(d,'id name state cluster_size min_num_clusters max_num_clusters auto_stop_mins '
             'warehouse_type enable_serverless_compute enable_photon creator_name num_active_sessions')
    out['tags']=safe_tags(d.get('tags',{}).get('custom_tags',[]))
    return out

def safe_permissions(d):
    d=as_dict(d)
    return {'object_id':d.get('object_id'),'object_type':d.get('object_type'),
            'access_control_list':[take(x,'user_name service_principal_name group_name all_permissions')
                                   for x in d.get('access_control_list',[])]}

max_objects=int(widget('max_api_objects'))
assert 1<=max_objects<=100000
def collect_api(label,iterator,transform):
    rows=[]; failed=0; partial=False
    try:
        if callable(iterator): iterator=iterator()
        for index,item in enumerate(iterator):
            if index>=max_objects: partial=True; break
            try: rows.append(transform(as_dict(item)))
            except Exception as exc:
                failed+=1; record(label+':OBJECT','UNAVAILABLE',error_type=type(exc).__name__)
        api_data[label]=rows
        record(label,'PARTIAL' if partial or failed else 'OK' if rows else 'EMPTY',
               rows=len(rows),failed_objects=failed,workspace_id=current_workspace_id,
               scope='CURRENT_WORKSPACE_ONLY',limit=max_objects)
    except Exception as exc:
        api_data[label]=rows
        record(label,'PARTIAL' if rows else 'UNAVAILABLE',rows=len(rows),error_type=type(exc).__name__)
    if export_dir:
        with (export_dir/(label+'.json')).open('w',encoding='utf-8') as out:
            json.dump(api_data.get(label,[]),out,indent=2,default=str)
    print(label,'collected',len(rows),'objects; inspect api_data['+repr(label)+']')
    # Do not display config payloads automatically.

w=None
if widget('collect_workspace_api').lower()=='true':
    try:
        from databricks.sdk import WorkspaceClient
        w=WorkspaceClient()
        # SDK iterators handle pagination; current SDK JobsExt.get combines paginated task pages.
        collect_api('API_JOBS',lambda:w.jobs.list(expand_tasks=False),lambda d:safe_job(w.jobs.get(job_id=d['job_id'])))
        collect_api('API_CLUSTERS',lambda:w.clusters.list(),safe_cluster)
        collect_api('API_WAREHOUSES',lambda:w.warehouses.list(),safe_warehouse)
        collect_api('API_POLICIES',lambda:w.cluster_policies.list(),
                    lambda d:safe_policy(w.cluster_policies.get(policy_id=d['policy_id'])))
        collect_api('API_POOLS',lambda:w.instance_pools.list(),lambda d:take(d,'instance_pool_id instance_pool_name node_type_id '
                    'min_idle_instances max_capacity idle_instance_autotermination_minutes preloaded_spark_versions stats'))
        collect_api('API_PIPELINES',lambda:w.pipelines.list_pipelines(),
                    lambda d:safe_pipeline(w.pipelines.get(pipeline_id=d['pipeline_id'])))
        collect_api('API_SERVING',lambda:w.serving_endpoints.list(),lambda d:take(d,'name id creator creation_timestamp '
                    'state endpoint_type'))
        collect_api('API_METASTORE',lambda:[w.metastores.current()],lambda d:take(d,'metastore_id workspace_id default_catalog_name'))
        collect_api('API_CATALOGS',lambda:w.catalogs.list(),lambda d:take(d,'name owner metastore_id isolation_mode catalog_type'))
        catalogs=api_data.get('API_CATALOGS',[])
        def catalog_binding(d):
            return {'catalog_name':d['name'],'isolation_mode':d.get('isolation_mode'),
                    'bindings':[as_dict(b) for b in w.workspace_bindings.get_bindings(
                        securable_type='catalog',securable_name=d['name'],max_results=0)]}
        collect_api('API_CATALOG_BINDINGS',catalogs,catalog_binding)
        if widget('collect_permissions').lower()=='true':
            # Per-resource read calls can be numerous. Explicitly report sampling/limits.
            max_acl=int(widget('max_permissions_objects'))
            assert 1<=max_acl<=10000
            candidates=[]
            for group,kind,key in [('API_JOBS','jobs','job_id'),('API_CLUSTERS','clusters','cluster_id'),
                                   ('API_WAREHOUSES','warehouses','id'),('API_POLICIES','cluster-policies','policy_id'),
                                   ('API_POOLS','instance-pools','instance_pool_id'),('API_PIPELINES','pipelines','pipeline_id')]:
                candidates.extend({'kind':kind,'id':str(x[key])} for x in api_data.get(group,[]) if x.get(key) is not None)
            if len(candidates)>max_acl: record('API_PERMISSIONS_LIMIT','PARTIAL',candidates=len(candidates),limit=max_acl)
            collect_api('API_PERMISSIONS',candidates[:max_acl],lambda d:safe_permissions(w.permissions.get(
                request_object_type=d['kind'],request_object_id=d['id'])))
        # Selected historical run details: no outputs, arguments or error messages.
        ids=[x.strip() for x in widget('sample_run_ids').split(',') if x.strip()]
        assert all(re.fullmatch(r'[0-9]+',x) for x in ids),'Invalid job run ID'
        def run_phases(d):
            r=as_dict(w.jobs.get_run(run_id=int(d['id'])))
            out=take(r,'job_id run_id original_attempt_run_id attempt_number start_time end_time '
                     'setup_duration execution_duration cleanup_duration queue_duration run_duration')
            out['state']=take(r.get('state',{}),'life_cycle_state result_state')
            out['tasks']=[take(t,'task_key run_id start_time end_time setup_duration execution_duration '
                                  'cleanup_duration queue_duration attempt_number') for t in r.get('tasks',[])]
            return out
        collect_api('API_SAMPLE_RUN_PHASES',[{'id':x} for x in ids],run_phases)
    except Exception as exc:
        record('API_INITIALIZATION_OR_COLLECTION','UNAVAILABLE',error_type=type(exc).__name__)
        print('Use an approved installed SDK and notebook-native auth; the SQL results remain usable.')

# COMMAND ----------
# MAGIC %md
# MAGIC ## Selected Delta tables: metadata only
# MAGIC Set `selected_tables` to a comma-separated list of three-part names (`catalog.schema.table`).
# MAGIC Strict identifier validation deliberately excludes unusual names; handle those manually with correctly quoted identifiers.
# MAGIC No table rows are sampled or counted. History metrics describe Delta writes, not source CDC event rates.

selected_tables=[x.strip() for x in widget('selected_tables').split(',') if x.strip()]
assert len(selected_tables)<=100,'Start with <=100 representative tables'
for index,name in enumerate(selected_tables,1):
    assert re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*',name), 'Use simple three-part table identifiers'
    quoted='.'.join('`'+part+'`' for part in name.split('.'))
    try:
        raw=spark.sql('DESCRIBE DETAIL '+quoted)
        allowed=['format','id','name','createdAt','lastModified','partitionColumns','clusteringColumns',
                 'numFiles','sizeInBytes','minReaderVersion','minWriterVersion','tableFeatures']
        detail=raw.select(*[x for x in allowed if x in raw.columns]).withColumn('assessment_table',F.lit(name))
        detail=detail.withColumn('mean_file_bytes',F.col('sizeInBytes')/F.when(F.col('numFiles')>0,F.col('numFiles')))
        results[f'T01_{index:03}']=detail
        display(detail); export_df(f'T01_{index:03}',detail)
        history=spark.sql('DESCRIBE HISTORY '+quoted)
        # No operationParameters, userMetadata or query text.
        history=history.filter((F.col('timestamp')>=F.lit(start_utc.replace(tzinfo=None)))&
                               (F.col('timestamp')<F.lit(end_utc.replace(tzinfo=None))))
        allowed=['version','timestamp','operation','operationMetrics','isBlindAppend','readVersion']
        history=history.select(*[x for x in allowed if x in history.columns]).withColumn('assessment_table',F.lit(name))
        results[f'T02_{index:03}']=history
        display(history.limit(display_rows)); export_df(f'T02_{index:03}',history)
        record('TABLE:'+name,'OK')
    except Exception as exc: record('TABLE:'+name,'UNAVAILABLE',error_type=type(exc).__name__)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Selected pipeline event logs
# MAGIC Optional. Supply pipeline UUIDs in `selected_pipeline_ids`; event-log access is separate from workspace admin.
# MAGIC Only progress, backlog and DQ metrics are selected. No message/error payload or customer row data.
# MAGIC Source-dependent missing metrics stay NULL. This does not describe Fivetran/source-mainframe lag.

for index,pipeline_id in enumerate([x.strip() for x in widget('selected_pipeline_ids').split(',') if x.strip()],1):
    assert re.fullmatch(r'[a-fA-F0-9]{8}(?:-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}',pipeline_id),'Invalid pipeline UUID'
    sql=f"""
    SELECT timestamp,origin.update_id update_id,origin.flow_name flow_name,
      get_json_object(cast(details AS STRING),'$.flow_progress.status') flow_status,
      try_cast(get_json_object(cast(details AS STRING),'$.flow_progress.metrics.num_output_rows') AS BIGINT) output_rows,
      try_cast(get_json_object(cast(details AS STRING),'$.flow_progress.metrics.backlog_bytes') AS BIGINT) backlog_bytes,
      get_json_object(cast(details AS STRING),'$.flow_progress.data_quality.expectations') expectation_metrics
    FROM event_log('{pipeline_id}') CROSS JOIN ca_parameters p
    WHERE event_type='flow_progress' AND timestamp>=p.start_ts AND timestamp<p.end_ts
    ORDER BY timestamp
    """
    query(f'PE01_{index:03}','Pipeline progress / quality / backlog',sql,
          'Event logs are best-effort and source-dependent. Output rows are flow output, not unique source changes.')

# COMMAND ----------
# MAGIC %md
# MAGIC ## Collection manifest and optional internal export
# MAGIC SQL source scope, API workspace scope, source schemas, missing data and truncation are recorded.
# MAGIC Results stay in the notebook unless `export_volume` points to an existing approved UC Volume directory.
# MAGIC Configuration/identity metadata can be sensitive: retain the raw pack inside IFBI and share reviewed aggregates only.

summary=[{k:v for k,v in row.items() if k!='schema'} for row in manifest]
if summary: display(spark.createDataFrame([json.dumps(x) for x in summary],'string'))
if export_dir:
    with (export_dir/'manifest.json').open('w',encoding='utf-8') as out:
        json.dump({'collection':metadata,'results':manifest},out,indent=2,default=str)
    print('Evidence saved:',str(export_dir))
else:
    print('Export disabled. Results: results[query_id]; configurations: api_data[label]; collection status: manifest.')
print('Validate source coverage and gaps before drawing compute recommendations. See 03_Runbook_and_Interpretation.md.')
