-- Databricks notebook source
-- MAGIC %md
-- MAGIC # IFBI — verify ABAC policies and masking UDFs
-- MAGIC
-- MAGIC **Purpose:** demonstrate the behaviour of the deployed controls and recheck the earlier masking risks. This notebook uses **no ML predictions, classifier tables or previous execution results**. It reads current definitions, calls existing UDFs and reads aggregate counts from existing source columns. It creates only temporary session views; it does not alter policies, UDFs, tags, memberships, grants or source data. No model rebuild or deployment is required.
-- MAGIC
-- MAGIC **Run on the IFBI Pro SQL warehouse, in one notebook session.** Run sections 1–8, then the independent policy-capture cells in section 9. If a policy-capture cell fails, keep its error and run the remaining cells individually. Export the notebook with outputs for the presentation. Restrict the notebook/session to the intended reviewers.
-- MAGIC
-- MAGIC The evidence has three levels:
-- MAGIC
-- MAGIC | Evidence | What it establishes | What it does not establish |
-- MAGIC |---|---|---|
-- MAGIC | Direct calls to deployed UDFs | Actual behaviour for the current session identity, on harmless boundary tokens | That a source table is bound to that UDF |
-- MAGIC | Earlier Partial expressions, checked against a fresh definition hash | A reproducible code-design risk if the deployed body is unchanged | Execution as a real Partial user |
-- MAGIC | Real-column aggregate probes + effective policy capture | Observed source behaviour for the reader and sampled rows; contract exceptions when explicitly configured | Every row, role, exception principal or a full security certification |
-- MAGIC
-- MAGIC The earlier review (2 December 2026) found **risks to verify**, not a demonstrated all-role breach: Partial passthrough, short-input disclosure, DATE/TIMESTAMP conversion, free-text NULL changes, amount rounding, group precedence and missing role/binding evidence. This notebook does not carry earlier pass counts forward.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Settings and actual identity
-- MAGIC
-- MAGIC Defaults match DEV. Change the source catalog, UDF catalog/schema and group names below for another environment. Also edit the five literal policy commands at the end; they intentionally remain top-level statements so their outputs are retained.
-- MAGIC
-- MAGIC `enable_source_probes=true` reads at most 12 existing tagged/directly masked columns, up to 25 rows each. A LIMIT bounds returned rows, **not physical bytes scanned**. Reduce the scope with exact schema/table names or disable these probes to collect definitions and UDF behaviour only. No source values are displayed.

-- COMMAND ----------

-- VERIFY:settings
USE CATALOG ifbi_edw_dev_raw;
CREATE OR REPLACE TEMPORARY VIEW abac_verify_settings AS
SELECT 'ifbi_edw_dev_raw' AS source_catalog,
       'ifbi_edw_dev_raw' AS udf_catalog,'governance' AS udf_schema,
       'P DBX EDW Workspace PII Full View DEV' AS full_group,
       'P DBX EDW Workspace PII Partial View DEV' AS partial_group,
       'P DBX EDW Workspace Data Analysts DEV' AS analyst_group,
       'ifbi_sensitivity' AS sensitivity_key,
       cast(array() AS ARRAY<STRING>) AS schema_allowlist,
       cast(array() AS ARRAY<STRING>) AS table_allowlist,
       true AS enable_source_probes,12 AS max_probe_columns,25 AS sample_rows;
CREATE OR REPLACE TEMPORARY VIEW abac_verify_identity AS
SELECT current_user() AS reader,
       is_account_group_member(full_group) AS full_member,
       is_account_group_member(partial_group) AS partial_member,
       is_account_group_member(analyst_group) AS analyst_member,
       CASE WHEN is_account_group_member(full_group) AND is_account_group_member(partial_group) THEN 'BOTH_GROUPS'
            WHEN is_account_group_member(full_group) THEN 'FULL'
            WHEN is_account_group_member(partial_group) THEN 'PARTIAL' ELSE 'ORDINARY_OR_ANALYST' END AS actual_role
FROM abac_verify_settings;
SELECT current_timestamp() AS checked_at,* FROM abac_verify_identity;
SELECT * FROM abac_verify_settings;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Optional approved source contracts
-- MAGIC
-- MAGIC Leave the blank row unchanged for an initial observational run. To assert an enforcement failure, add a row for an exact real column **after** checking its effective policy, TO/EXCEPT, WHEN/MATCH and USING arguments in section 9. Record your exact reader identity and a real approved requirement/ticket reference; set `binding_checked=true`. Rerun sections 6–8.
-- MAGIC
-- MAGIC Use `ALL_NULL` only where that identity must receive NULL, or `MASK_PATTERN` with the approved regex anchored with `^` and `$` for permitted nonnull output. A shape match does not prove that confidential characters were removed. `OBSERVE` makes no pass/fail claim. Full access needs an independently approved baseline to prove original-value equality; it is not inferred from nonnull output. A wrong identity, missing/unaligned anchors, missing contract reference or unchecked binding prevents a contract verdict. Invalid regex syntax is checked before reading a source column and recorded as an error.

-- COMMAND ----------

-- VERIFY:contracts
CREATE OR REPLACE TEMPORARY VIEW abac_verify_source_contracts AS
SELECT * FROM VALUES
 ('ifbi_edw_dev_raw','','','','','OBSERVE','',false,'')
AS c(catalog_name,schema_name,table_name,column_name,approved_reader,expected_mode,approved_regex,binding_checked,contract_reference)
WHERE schema_name<>'';
-- One row per exact column. Do not assert an ALL_NULL requirement for an EXCEPT principal.
SELECT * FROM abac_verify_source_contracts;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Read live definitions, tags and bindings
-- MAGIC
-- MAGIC Visibility is permission-filtered. A missing/empty metadata result does not prove that a policy, function or binding is absent. `COLUMN_MASKS` describes direct masks; it does not replace ABAC effective-policy inspection. Catalog/table tags and metastore/schema policies can also matter. Each optional collector reports `NOT_OBSERVABLE` separately and continues.

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW abac_verify_routines AS SELECT cast(NULL AS STRING) AS routine_catalog,cast(NULL AS STRING) AS routine_schema,cast(NULL AS STRING) AS routine_name,cast(NULL AS STRING) AS specific_name,cast(NULL AS STRING) AS full_data_type,cast(NULL AS STRING) AS routine_body,cast(NULL AS STRING) AS routine_definition,cast(NULL AS STRING) AS definition_hash,cast(NULL AS TIMESTAMP) AS last_altered WHERE false;
CREATE OR REPLACE TEMPORARY VIEW abac_verify_routines_status AS SELECT 'NOT_OBSERVABLE' AS status;
BEGIN
 DECLARE v_sql STRING;
 DECLARE v_condition STRING;
 DECLARE v_state STRING;
 DECLARE v_count BIGINT;
 DECLARE EXIT HANDLER FOR SQLEXCEPTION
 BEGIN
  GET DIAGNOSTICS CONDITION 1 v_condition=CONDITION_IDENTIFIER,v_state=RETURNED_SQLSTATE;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_routines AS SELECT cast(NULL AS STRING) AS routine_catalog,cast(NULL AS STRING) AS routine_schema,cast(NULL AS STRING) AS routine_name,cast(NULL AS STRING) AS specific_name,cast(NULL AS STRING) AS full_data_type,cast(NULL AS STRING) AS routine_body,cast(NULL AS STRING) AS routine_definition,cast(NULL AS STRING) AS definition_hash,cast(NULL AS TIMESTAMP) AS last_altered WHERE false;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_routines_status AS SELECT 'NOT_OBSERVABLE' AS status;
  SELECT 'abac_verify_routines' AS check_name,'NOT_OBSERVABLE' AS status,v_condition AS condition_name,v_state AS sqlstate;
 END;
 SET v_sql='CREATE OR REPLACE TEMPORARY VIEW abac_verify_routines AS SELECT routine_catalog,routine_schema,routine_name,specific_name,full_data_type,routine_body,routine_definition,sha2(routine_definition,256) AS definition_hash,last_altered
FROM system.information_schema.routines r CROSS JOIN abac_verify_settings s
WHERE r.routine_catalog=s.udf_catalog AND r.routine_schema=s.udf_schema AND r.routine_type=\'FUNCTION\' AND r.routine_name LIKE \'mask_%\'';
 EXECUTE IMMEDIATE v_sql;
 SET v_sql='SELECT count(*) FROM abac_verify_routines';
 EXECUTE IMMEDIATE v_sql INTO v_count;
 CREATE OR REPLACE TEMPORARY VIEW abac_verify_routines_status AS SELECT 'AVAILABLE' AS status;
 SELECT 'abac_verify_routines' AS check_name,'AVAILABLE' AS status,v_count AS visible_rows;
END;

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW abac_verify_parameters AS SELECT cast(NULL AS STRING) AS specific_catalog,cast(NULL AS STRING) AS specific_schema,cast(NULL AS STRING) AS specific_name,cast(NULL AS INT) AS ordinal_position,cast(NULL AS STRING) AS parameter_name,cast(NULL AS STRING) AS parameter_mode,cast(NULL AS STRING) AS full_data_type WHERE false;
CREATE OR REPLACE TEMPORARY VIEW abac_verify_parameters_status AS SELECT 'NOT_OBSERVABLE' AS status;
BEGIN
 DECLARE v_sql STRING;
 DECLARE v_condition STRING;
 DECLARE v_state STRING;
 DECLARE v_count BIGINT;
 DECLARE EXIT HANDLER FOR SQLEXCEPTION
 BEGIN
  GET DIAGNOSTICS CONDITION 1 v_condition=CONDITION_IDENTIFIER,v_state=RETURNED_SQLSTATE;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_parameters AS SELECT cast(NULL AS STRING) AS specific_catalog,cast(NULL AS STRING) AS specific_schema,cast(NULL AS STRING) AS specific_name,cast(NULL AS INT) AS ordinal_position,cast(NULL AS STRING) AS parameter_name,cast(NULL AS STRING) AS parameter_mode,cast(NULL AS STRING) AS full_data_type WHERE false;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_parameters_status AS SELECT 'NOT_OBSERVABLE' AS status;
  SELECT 'abac_verify_parameters' AS check_name,'NOT_OBSERVABLE' AS status,v_condition AS condition_name,v_state AS sqlstate;
 END;
 SET v_sql='CREATE OR REPLACE TEMPORARY VIEW abac_verify_parameters AS SELECT specific_catalog,specific_schema,specific_name,ordinal_position,parameter_name,parameter_mode,full_data_type
FROM system.information_schema.parameters p CROSS JOIN abac_verify_settings s
WHERE p.specific_catalog=s.udf_catalog AND p.specific_schema=s.udf_schema';
 EXECUTE IMMEDIATE v_sql;
 SET v_sql='SELECT count(*) FROM abac_verify_parameters';
 EXECUTE IMMEDIATE v_sql INTO v_count;
 CREATE OR REPLACE TEMPORARY VIEW abac_verify_parameters_status AS SELECT 'AVAILABLE' AS status;
 SELECT 'abac_verify_parameters' AS check_name,'AVAILABLE' AS status,v_count AS visible_rows;
END;

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW abac_verify_columns AS SELECT cast(NULL AS STRING) AS catalog_name,cast(NULL AS STRING) AS schema_name,cast(NULL AS STRING) AS table_name,cast(NULL AS STRING) AS column_name,cast(NULL AS STRING) AS data_type,cast(NULL AS STRING) AS full_data_type WHERE false;
CREATE OR REPLACE TEMPORARY VIEW abac_verify_columns_status AS SELECT 'NOT_OBSERVABLE' AS status;
BEGIN
 DECLARE v_sql STRING;
 DECLARE v_condition STRING;
 DECLARE v_state STRING;
 DECLARE v_count BIGINT;
 DECLARE EXIT HANDLER FOR SQLEXCEPTION
 BEGIN
  GET DIAGNOSTICS CONDITION 1 v_condition=CONDITION_IDENTIFIER,v_state=RETURNED_SQLSTATE;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_columns AS SELECT cast(NULL AS STRING) AS catalog_name,cast(NULL AS STRING) AS schema_name,cast(NULL AS STRING) AS table_name,cast(NULL AS STRING) AS column_name,cast(NULL AS STRING) AS data_type,cast(NULL AS STRING) AS full_data_type WHERE false;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_columns_status AS SELECT 'NOT_OBSERVABLE' AS status;
  SELECT 'abac_verify_columns' AS check_name,'NOT_OBSERVABLE' AS status,v_condition AS condition_name,v_state AS sqlstate;
 END;
 SET v_sql='CREATE OR REPLACE TEMPORARY VIEW abac_verify_columns AS SELECT table_catalog AS catalog_name,table_schema AS schema_name,table_name,column_name,data_type,full_data_type
FROM system.information_schema.columns c CROSS JOIN abac_verify_settings s
WHERE c.table_catalog=s.source_catalog AND c.table_schema<>\'information_schema\'
AND (size(s.schema_allowlist)=0 OR array_contains(s.schema_allowlist,c.table_schema))
AND (size(s.table_allowlist)=0 OR array_contains(s.table_allowlist,concat(c.table_catalog,\'.\',c.table_schema,\'.\',c.table_name)))';
 EXECUTE IMMEDIATE v_sql;
 SET v_sql='SELECT count(*) FROM abac_verify_columns';
 EXECUTE IMMEDIATE v_sql INTO v_count;
 CREATE OR REPLACE TEMPORARY VIEW abac_verify_columns_status AS SELECT 'AVAILABLE' AS status;
 SELECT 'abac_verify_columns' AS check_name,'AVAILABLE' AS status,v_count AS visible_rows;
END;

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW abac_verify_column_tags AS SELECT cast(NULL AS STRING) AS catalog_name,cast(NULL AS STRING) AS schema_name,cast(NULL AS STRING) AS table_name,cast(NULL AS STRING) AS column_name,cast(NULL AS STRING) AS tag_name,cast(NULL AS STRING) AS tag_value WHERE false;
CREATE OR REPLACE TEMPORARY VIEW abac_verify_column_tags_status AS SELECT 'NOT_OBSERVABLE' AS status;
BEGIN
 DECLARE v_sql STRING;
 DECLARE v_condition STRING;
 DECLARE v_state STRING;
 DECLARE v_count BIGINT;
 DECLARE EXIT HANDLER FOR SQLEXCEPTION
 BEGIN
  GET DIAGNOSTICS CONDITION 1 v_condition=CONDITION_IDENTIFIER,v_state=RETURNED_SQLSTATE;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_column_tags AS SELECT cast(NULL AS STRING) AS catalog_name,cast(NULL AS STRING) AS schema_name,cast(NULL AS STRING) AS table_name,cast(NULL AS STRING) AS column_name,cast(NULL AS STRING) AS tag_name,cast(NULL AS STRING) AS tag_value WHERE false;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_column_tags_status AS SELECT 'NOT_OBSERVABLE' AS status;
  SELECT 'abac_verify_column_tags' AS check_name,'NOT_OBSERVABLE' AS status,v_condition AS condition_name,v_state AS sqlstate;
 END;
 SET v_sql='CREATE OR REPLACE TEMPORARY VIEW abac_verify_column_tags AS SELECT t.catalog_name,t.schema_name,t.table_name,t.column_name,t.tag_name,t.tag_value
FROM system.information_schema.column_tags t JOIN abac_verify_columns c USING(catalog_name,schema_name,table_name,column_name)';
 EXECUTE IMMEDIATE v_sql;
 SET v_sql='SELECT count(*) FROM abac_verify_column_tags';
 EXECUTE IMMEDIATE v_sql INTO v_count;
 CREATE OR REPLACE TEMPORARY VIEW abac_verify_column_tags_status AS SELECT 'AVAILABLE' AS status;
 SELECT 'abac_verify_column_tags' AS check_name,'AVAILABLE' AS status,v_count AS visible_rows;
END;

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW abac_verify_table_tags AS SELECT cast(NULL AS STRING) AS catalog_name,cast(NULL AS STRING) AS schema_name,cast(NULL AS STRING) AS table_name,cast(NULL AS STRING) AS tag_name,cast(NULL AS STRING) AS tag_value WHERE false;
CREATE OR REPLACE TEMPORARY VIEW abac_verify_table_tags_status AS SELECT 'NOT_OBSERVABLE' AS status;
BEGIN
 DECLARE v_sql STRING;
 DECLARE v_condition STRING;
 DECLARE v_state STRING;
 DECLARE v_count BIGINT;
 DECLARE EXIT HANDLER FOR SQLEXCEPTION
 BEGIN
  GET DIAGNOSTICS CONDITION 1 v_condition=CONDITION_IDENTIFIER,v_state=RETURNED_SQLSTATE;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_table_tags AS SELECT cast(NULL AS STRING) AS catalog_name,cast(NULL AS STRING) AS schema_name,cast(NULL AS STRING) AS table_name,cast(NULL AS STRING) AS tag_name,cast(NULL AS STRING) AS tag_value WHERE false;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_table_tags_status AS SELECT 'NOT_OBSERVABLE' AS status;
  SELECT 'abac_verify_table_tags' AS check_name,'NOT_OBSERVABLE' AS status,v_condition AS condition_name,v_state AS sqlstate;
 END;
 SET v_sql='CREATE OR REPLACE TEMPORARY VIEW abac_verify_table_tags AS SELECT t.catalog_name,t.schema_name,t.table_name,t.tag_name,t.tag_value
FROM system.information_schema.table_tags t JOIN (SELECT DISTINCT catalog_name,schema_name,table_name FROM abac_verify_columns) c USING(catalog_name,schema_name,table_name)';
 EXECUTE IMMEDIATE v_sql;
 SET v_sql='SELECT count(*) FROM abac_verify_table_tags';
 EXECUTE IMMEDIATE v_sql INTO v_count;
 CREATE OR REPLACE TEMPORARY VIEW abac_verify_table_tags_status AS SELECT 'AVAILABLE' AS status;
 SELECT 'abac_verify_table_tags' AS check_name,'AVAILABLE' AS status,v_count AS visible_rows;
END;

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW abac_verify_direct_masks AS SELECT cast(NULL AS STRING) AS catalog_name,cast(NULL AS STRING) AS schema_name,cast(NULL AS STRING) AS table_name,cast(NULL AS STRING) AS column_name,cast(NULL AS STRING) AS mask_catalog,cast(NULL AS STRING) AS mask_schema,cast(NULL AS STRING) AS mask_name,cast(NULL AS STRING) AS mask_col_usage WHERE false;
CREATE OR REPLACE TEMPORARY VIEW abac_verify_direct_masks_status AS SELECT 'NOT_OBSERVABLE' AS status;
BEGIN
 DECLARE v_sql STRING;
 DECLARE v_condition STRING;
 DECLARE v_state STRING;
 DECLARE v_count BIGINT;
 DECLARE EXIT HANDLER FOR SQLEXCEPTION
 BEGIN
  GET DIAGNOSTICS CONDITION 1 v_condition=CONDITION_IDENTIFIER,v_state=RETURNED_SQLSTATE;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_direct_masks AS SELECT cast(NULL AS STRING) AS catalog_name,cast(NULL AS STRING) AS schema_name,cast(NULL AS STRING) AS table_name,cast(NULL AS STRING) AS column_name,cast(NULL AS STRING) AS mask_catalog,cast(NULL AS STRING) AS mask_schema,cast(NULL AS STRING) AS mask_name,cast(NULL AS STRING) AS mask_col_usage WHERE false;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_direct_masks_status AS SELECT 'NOT_OBSERVABLE' AS status;
  SELECT 'abac_verify_direct_masks' AS check_name,'NOT_OBSERVABLE' AS status,v_condition AS condition_name,v_state AS sqlstate;
 END;
 SET v_sql='CREATE OR REPLACE TEMPORARY VIEW abac_verify_direct_masks AS SELECT m.catalog_name,m.schema_name,m.table_name,m.column_name,m.mask_catalog,m.mask_schema,m.mask_name,m.mask_col_usage
FROM system.information_schema.column_masks m JOIN abac_verify_columns c USING(catalog_name,schema_name,table_name,column_name)';
 EXECUTE IMMEDIATE v_sql;
 SET v_sql='SELECT count(*) FROM abac_verify_direct_masks';
 EXECUTE IMMEDIATE v_sql INTO v_count;
 CREATE OR REPLACE TEMPORARY VIEW abac_verify_direct_masks_status AS SELECT 'AVAILABLE' AS status;
 SELECT 'abac_verify_direct_masks' AS check_name,'AVAILABLE' AS status,v_count AS visible_rows;
END;

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW abac_verify_policies AS SELECT cast(NULL AS STRING) AS policy_id,cast(NULL AS STRING) AS policy_name,cast(NULL AS STRING) AS policy_type,cast(NULL AS STRING) AS catalog_name,cast(NULL AS STRING) AS schema_name,cast(NULL AS STRING) AS securable_name,cast(NULL AS STRING) AS on_securable_type,cast(NULL AS ARRAY<STRING>) AS to_principals,cast(NULL AS ARRAY<STRING>) AS except_principals,cast(NULL AS STRING) AS when_condition,cast(NULL AS ARRAY<STRING>) AS match_columns,cast(NULL AS ARRAY<STRUCT<tag_key:STRING,tag_value:STRING>>) AS governed_tags WHERE false;
CREATE OR REPLACE TEMPORARY VIEW abac_verify_policies_status AS SELECT 'NOT_OBSERVABLE' AS status;
BEGIN
 DECLARE v_sql STRING;
 DECLARE v_condition STRING;
 DECLARE v_state STRING;
 DECLARE v_count BIGINT;
 DECLARE EXIT HANDLER FOR SQLEXCEPTION
 BEGIN
  GET DIAGNOSTICS CONDITION 1 v_condition=CONDITION_IDENTIFIER,v_state=RETURNED_SQLSTATE;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_policies AS SELECT cast(NULL AS STRING) AS policy_id,cast(NULL AS STRING) AS policy_name,cast(NULL AS STRING) AS policy_type,cast(NULL AS STRING) AS catalog_name,cast(NULL AS STRING) AS schema_name,cast(NULL AS STRING) AS securable_name,cast(NULL AS STRING) AS on_securable_type,cast(NULL AS ARRAY<STRING>) AS to_principals,cast(NULL AS ARRAY<STRING>) AS except_principals,cast(NULL AS STRING) AS when_condition,cast(NULL AS ARRAY<STRING>) AS match_columns,cast(NULL AS ARRAY<STRUCT<tag_key:STRING,tag_value:STRING>>) AS governed_tags WHERE false;
  CREATE OR REPLACE TEMPORARY VIEW abac_verify_policies_status AS SELECT 'NOT_OBSERVABLE' AS status;
  SELECT 'abac_verify_policies' AS check_name,'NOT_OBSERVABLE' AS status,v_condition AS condition_name,v_state AS sqlstate;
 END;
 SET v_sql='CREATE OR REPLACE TEMPORARY VIEW abac_verify_policies AS SELECT policy_id,policy_name,policy_type,catalog_name,schema_name,securable_name,on_securable_type,to_principals,except_principals,when_condition,match_columns,governed_tags
FROM system.information_schema.abac_policy_definitions p CROSS JOIN abac_verify_settings s
WHERE p.catalog_name=s.source_catalog OR p.on_securable_type=\'METASTORE\'';
 EXECUTE IMMEDIATE v_sql;
 SET v_sql='SELECT count(*) FROM abac_verify_policies';
 EXECUTE IMMEDIATE v_sql INTO v_count;
 CREATE OR REPLACE TEMPORARY VIEW abac_verify_policies_status AS SELECT 'AVAILABLE' AS status;
 SELECT 'abac_verify_policies' AS check_name,'AVAILABLE' AS status,v_count AS visible_rows;
END;

-- COMMAND ----------

-- VERIFY:reference
CREATE OR REPLACE TEMPORARY VIEW abac_verify_reference AS SELECT * FROM VALUES
('mask_amount','dbd932d500e25d8c495b7fdacf5001b93eca92f3c753d27caf125a84ed6fe9c3'),
('mask_critical','2ca8a5323f722f72d31c46d78595360d2e3207166ab48b974d5bbc7002d80f2d'),
('mask_dl','2528b87027c205cd53573ddbe2e0f93654a9c32f23980839225c49f444ab474d'),
('mask_dob','60036a841fb15bd24171a794e355858f5e9ce3d742ea8338913a27d1b8fe6dad'),
('mask_email','0096de6b4207ea54b82eb14be5a801a2e3bf69dd56a81b5a40b5f7e9428473fa'),
('mask_freetext','c77816f6ddb108478020ead36f1c99a88d66595e4ce619704d6b10b61c996227'),
('mask_location','b101a1345f404d9af96c150981f64d068983466c4341948299d23f8f8fe049b5'),
('mask_name','5225aa5ae795c095ce718c3a3d1abb863433ee52808b4d472b95fff76213cb25'),
('mask_phone','e151c3f1714c573292d19e7edd8c53704dbf6032e70e9c0c324a1f01643e4de4'),
('mask_restricted','5fca2f7b3d6ed97f06395109e9db95d5184c610a95274b9611f1c15a8fe113f7'),
('mask_sensitive','447751c7622db4e217c2ef87e5aacaf933967dd05ab6c0e1fb55d3f7d7bf93b7'),
('mask_ssn','98a18a12e3482a8cd961ea33fa7b210534d48b6e8271d2f2b7d581f4f6de7cf9')
AS x(function_name,reference_hash);
CREATE OR REPLACE TEMPORARY VIEW abac_verify_definition_status AS
SELECT f.function_name,f.reference_hash,count(r.routine_name) AS visible_definitions,
       max(r.definition_hash) AS live_hash,max(r.full_data_type) AS live_return_type,
       CASE WHEN count(r.routine_name)=0 THEN 'NOT_VISIBLE_OR_NOT_PRESENT'
            WHEN count(r.routine_name)>1 THEN 'MULTIPLE_DEFINITIONS_REVIEW_SIGNATURE'
            WHEN max(r.definition_hash) IS NULL THEN 'BODY_NOT_VISIBLE'
            WHEN max(r.definition_hash)=f.reference_hash THEN 'EXACT_REFERENCE_BODY'
            ELSE 'BODY_CHANGED_REVIEW_CURRENT_DEFINITION' END AS definition_status
FROM abac_verify_reference f LEFT JOIN abac_verify_routines r ON r.routine_name=f.function_name
GROUP BY f.function_name,f.reference_hash;
SELECT * FROM abac_verify_definition_status ORDER BY function_name;
SELECT r.routine_name,r.full_data_type AS return_type,p.ordinal_position,p.parameter_name,p.parameter_mode,p.full_data_type AS parameter_type,
       r.definition_hash,r.last_altered,r.routine_definition
FROM abac_verify_routines r LEFT JOIN abac_verify_parameters p
ON p.specific_catalog=r.routine_catalog AND p.specific_schema=r.routine_schema AND p.specific_name=r.specific_name
ORDER BY r.routine_name,p.ordinal_position;
SELECT policy_name,policy_type,on_securable_type,catalog_name,schema_name,securable_name,to_principals,except_principals,when_condition,match_columns,governed_tags
FROM abac_verify_policies ORDER BY on_securable_type,policy_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Call all 12 deployed UDFs for this identity
-- MAGIC
-- MAGIC The inputs below are controlled technical tokens, not customer samples or new tables. NULL, empty, short, normal and format cases expose boundary behaviour safely. No group impersonation occurs. A reference match means **the code behaves as previously written for this identity**; it is not approval of that design. If the definition changed or is hidden, outputs remain observations and are not compared to a stale reference contract. Each failed call records only condition identifier/SQLSTATE and continues.
-- MAGIC
-- MAGIC For a genuine role matrix, rerun this same notebook under separate approved Ordinary, Partial, Full, overlapping and exception identities, and export each result. One identity never proves another identity's access. An exemption is evaluated by the policy; it may bypass calling the UDF entirely.

-- COMMAND ----------

-- VERIFY:udf_calls
CREATE OR REPLACE TEMPORARY VIEW abac_verify_udf_results AS SELECT cast(NULL AS STRING) AS function_name,cast(NULL AS STRING) AS case_name,cast(NULL AS STRING) AS input_token,cast(NULL AS STRING) AS reference_output,cast(NULL AS STRING) AS actual_output,cast(NULL AS STRING) AS reference_check,cast(NULL AS STRING) AS observation,cast(NULL AS STRING) AS cast_target,cast(NULL AS BOOLEAN) AS cast_back_ok,cast(NULL AS STRING) AS condition_name,cast(NULL AS STRING) AS sqlstate WHERE false;
BEGIN
 DECLARE v_sql STRING;
 DECLARE v_prefix STRING;
 DECLARE v_full BOOLEAN;
 DECLARE v_partial BOOLEAN;
 DECLARE v_actual STRING;
 DECLARE v_expected STRING;
 DECLARE v_gate STRING;
 DECLARE v_check STRING;
 DECLARE v_observation STRING;
 DECLARE v_cast_ok BOOLEAN;
 DECLARE v_condition STRING;
 DECLARE v_state STRING;
 DECLARE v_results ARRAY<STRUCT<function_name:STRING,case_name:STRING,input_token:STRING,reference_output:STRING,actual_output:STRING,reference_check:STRING,observation:STRING,cast_target:STRING,cast_back_ok:BOOLEAN,condition_name:STRING,sqlstate:STRING>> DEFAULT cast(array() AS ARRAY<STRUCT<function_name:STRING,case_name:STRING,input_token:STRING,reference_output:STRING,actual_output:STRING,reference_check:STRING,observation:STRING,cast_target:STRING,cast_back_ok:BOOLEAN,condition_name:STRING,sqlstate:STRING>>);
 SET (v_full,v_partial)=(SELECT full_member,partial_member FROM abac_verify_identity);
 SET v_prefix=(SELECT concat('`',replace(udf_catalog,'`','``'),'`.`',replace(udf_schema,'`','``'),'`.') FROM abac_verify_settings);
 FOR item AS SELECT * FROM VALUES
('mask_critical','NULL',cast(NULL AS STRING),'STRING',cast(NULL AS STRING)),
('mask_critical','EMPTY','','STRING',cast(NULL AS STRING)),
('mask_critical','SHORT_2','AB','STRING',cast(NULL AS STRING)),
('mask_critical','SHORT_4','ABCD','STRING',cast(NULL AS STRING)),
('mask_critical','NORMAL','BOUNDARY-123456','STRING',cast(NULL AS STRING)),
('mask_dl','NULL',cast(NULL AS STRING),'STRING',cast(NULL AS STRING)),
('mask_dl','EMPTY','','STRING',cast(NULL AS STRING)),
('mask_dl','SHORT_2','AB','STRING',cast(NULL AS STRING)),
('mask_dl','SHORT_4','ABCD','STRING',cast(NULL AS STRING)),
('mask_dl','NORMAL','DL-TEST-1234','STRING',cast(NULL AS STRING)),
('mask_dob','NULL',cast(NULL AS STRING),'STRING',cast(NULL AS STRING)),
('mask_dob','EMPTY','','STRING',cast(NULL AS STRING)),
('mask_dob','SHORT_2','AB','STRING',cast(NULL AS STRING)),
('mask_dob','SHORT_4','ABCD','STRING',cast(NULL AS STRING)),
('mask_dob','NORMAL','1984-02-29','STRING',cast(NULL AS STRING)),
('mask_email','NULL',cast(NULL AS STRING),'STRING',cast(NULL AS STRING)),
('mask_email','EMPTY','','STRING',cast(NULL AS STRING)),
('mask_email','SHORT_2','AB','STRING',cast(NULL AS STRING)),
('mask_email','SHORT_4','ABCD','STRING',cast(NULL AS STRING)),
('mask_email','NORMAL','boundary@example.invalid','STRING',cast(NULL AS STRING)),
('mask_freetext','NULL',cast(NULL AS STRING),'STRING',cast(NULL AS STRING)),
('mask_freetext','EMPTY','','STRING',cast(NULL AS STRING)),
('mask_freetext','SHORT_2','AB','STRING',cast(NULL AS STRING)),
('mask_freetext','SHORT_4','ABCD','STRING',cast(NULL AS STRING)),
('mask_freetext','NORMAL','Controlled boundary note only.','STRING',cast(NULL AS STRING)),
('mask_location','NULL',cast(NULL AS STRING),'STRING',cast(NULL AS STRING)),
('mask_location','EMPTY','','STRING',cast(NULL AS STRING)),
('mask_location','SHORT_2','AB','STRING',cast(NULL AS STRING)),
('mask_location','SHORT_4','ABCD','STRING',cast(NULL AS STRING)),
('mask_location','NORMAL','Boundary City','STRING',cast(NULL AS STRING)),
('mask_name','NULL',cast(NULL AS STRING),'STRING',cast(NULL AS STRING)),
('mask_name','EMPTY','','STRING',cast(NULL AS STRING)),
('mask_name','SHORT_2','AB','STRING',cast(NULL AS STRING)),
('mask_name','SHORT_4','ABCD','STRING',cast(NULL AS STRING)),
('mask_name','NORMAL','Example Person','STRING',cast(NULL AS STRING)),
('mask_phone','NULL',cast(NULL AS STRING),'STRING',cast(NULL AS STRING)),
('mask_phone','EMPTY','','STRING',cast(NULL AS STRING)),
('mask_phone','SHORT_2','AB','STRING',cast(NULL AS STRING)),
('mask_phone','SHORT_4','ABCD','STRING',cast(NULL AS STRING)),
('mask_phone','NORMAL','202-555-0147','STRING',cast(NULL AS STRING)),
('mask_restricted','NULL',cast(NULL AS STRING),'STRING',cast(NULL AS STRING)),
('mask_restricted','EMPTY','','STRING',cast(NULL AS STRING)),
('mask_restricted','SHORT_2','AB','STRING',cast(NULL AS STRING)),
('mask_restricted','SHORT_4','ABCD','STRING',cast(NULL AS STRING)),
('mask_restricted','NORMAL','BOUNDARY-123456','STRING',cast(NULL AS STRING)),
('mask_sensitive','NULL',cast(NULL AS STRING),'STRING',cast(NULL AS STRING)),
('mask_sensitive','EMPTY','','STRING',cast(NULL AS STRING)),
('mask_sensitive','SHORT_2','AB','STRING',cast(NULL AS STRING)),
('mask_sensitive','SHORT_4','ABCD','STRING',cast(NULL AS STRING)),
('mask_sensitive','NORMAL','Controlled sensitive token','STRING',cast(NULL AS STRING)),
('mask_ssn','NULL',cast(NULL AS STRING),'STRING',cast(NULL AS STRING)),
('mask_ssn','EMPTY','','STRING',cast(NULL AS STRING)),
('mask_ssn','SHORT_2','AB','STRING',cast(NULL AS STRING)),
('mask_ssn','SHORT_4','ABCD','STRING',cast(NULL AS STRING)),
('mask_ssn','NORMAL','000-00-1234','STRING',cast(NULL AS STRING)),
('mask_ssn','SHORT_DIGITS','123','STRING',cast(NULL AS STRING)),
('mask_phone','SHORT_DIGITS','123','STRING',cast(NULL AS STRING)),
('mask_dob','NON_ISO','02/29/1984','STRING','DATE'),
('mask_dob','ISO_DATE','1984-02-29','STRING','DATE'),
('mask_restricted','ISO_DATE','1984-02-29','STRING','DATE'),
('mask_critical','ISO_TIMESTAMP','1984-02-29 12:34:56','STRING','TIMESTAMP'),
('mask_amount','NULL',cast(NULL AS STRING),'DOUBLE',cast(NULL AS STRING)),
('mask_amount','ZERO','0','DOUBLE',cast(NULL AS STRING)),
('mask_amount','NORMAL','12345.67','DOUBLE',cast(NULL AS STRING)),
('mask_amount','BELOW_BOUNDARY','149.99','DOUBLE',cast(NULL AS STRING)),
('mask_amount','BOUNDARY','150','DOUBLE',cast(NULL AS STRING)),
('mask_amount','NEGATIVE','-149.99','DOUBLE',cast(NULL AS STRING)),
('mask_amount','SMALL','0.01','DOUBLE',cast(NULL AS STRING))
 AS x(function_name,case_name,input_value,input_type,cast_target) DO
  SET v_actual=NULL; SET v_expected=NULL; SET v_condition=NULL; SET v_state=NULL; SET v_cast_ok=NULL;
  SET v_check='OBSERVATION_ONLY'; SET v_observation='NO_BOUNDARY_FLAG_FOR_THIS_CASE';
  SET v_gate=(SELECT definition_status FROM abac_verify_definition_status WHERE function_name=item.function_name);
  IF v_full THEN
   SET v_expected=CASE WHEN item.input_type='DOUBLE' THEN cast(cast(item.input_value AS DOUBLE) AS STRING) ELSE item.input_value END;
  ELSEIF v_partial THEN
   SET v_expected=CASE item.function_name
WHEN 'mask_critical' THEN CASE WHEN length(item.input_value)>4 THEN concat(repeat('*',length(item.input_value)-4),right(item.input_value,4)) ELSE repeat('*',length(item.input_value)) END
WHEN 'mask_restricted' THEN concat(left(item.input_value,1),'***')
WHEN 'mask_sensitive' THEN item.input_value
WHEN 'mask_location' THEN item.input_value
WHEN 'mask_dl' THEN concat(left(item.input_value,2),'***',right(item.input_value,2))
WHEN 'mask_dob' THEN concat('****-',right(item.input_value,5))
WHEN 'mask_email' THEN concat(left(item.input_value,1),'***@***.***')
WHEN 'mask_freetext' THEN '[REDACTED - Authorized Access Required]'
WHEN 'mask_name' THEN concat(left(item.input_value,1),'***')
WHEN 'mask_phone' THEN concat('***-***-',right(regexp_replace(item.input_value,'[^0-9]',''),4))
WHEN 'mask_ssn' THEN concat('***-**-',right(item.input_value,4))
WHEN 'mask_amount' THEN cast(round(cast(item.input_value AS DOUBLE),-2) AS STRING) END;
  END IF;
  one_call: BEGIN
   DECLARE EXIT HANDLER FOR SQLEXCEPTION
   BEGIN
    GET DIAGNOSTICS CONDITION 1 v_condition=CONDITION_IDENTIFIER,v_state=RETURNED_SQLSTATE;
    SET v_check='UDF_CALL_ERROR_OR_ACCESS_DENIED'; SET v_observation='INSPECT_CONDITION_AND_SIGNATURE';
   END;
   SET v_sql=concat('SELECT cast(',v_prefix,'`',item.function_name,'`(cast(:token AS ',item.input_type,')) AS STRING)');
   EXECUTE IMMEDIATE v_sql INTO v_actual USING item.input_value AS token;
   IF v_gate='EXACT_REFERENCE_BODY' THEN
    SET v_check=CASE WHEN v_actual<=>v_expected THEN 'MATCHES_REFERENCE_FOR_THIS_IDENTITY' ELSE 'REFERENCE_BEHAVIOUR_MISMATCH' END;
   END IF;
   IF item.cast_target='DATE' AND v_actual IS NOT NULL THEN SET v_cast_ok=try_cast(v_actual AS DATE) IS NOT NULL;
   ELSEIF item.cast_target='TIMESTAMP' AND v_actual IS NOT NULL THEN SET v_cast_ok=try_cast(v_actual AS TIMESTAMP) IS NOT NULL;
   END IF;
   IF v_partial AND NOT v_full THEN
    SET v_observation=CASE
     WHEN item.function_name IN ('mask_sensitive','mask_location') AND item.case_name='NORMAL' AND v_actual=item.input_value THEN 'PARTIAL_PASSTHROUGH_OBSERVED_REQUIRES_APPROVAL'
     WHEN item.function_name='mask_freetext' AND item.input_value IS NULL AND v_actual IS NOT NULL THEN 'NULL_CHANGED_TO_MESSAGE_OBSERVED'
     WHEN item.function_name='mask_dl' AND item.case_name IN ('SHORT_2','SHORT_4') AND v_actual IS NOT NULL AND replace(v_actual,'*','') LIKE concat('%',item.input_value,'%') THEN 'ALL_SHORT_INPUT_CHARACTERS_DISCLOSED'
     WHEN item.function_name IN ('mask_ssn','mask_phone') AND item.case_name='SHORT_DIGITS' AND instr(v_actual,item.input_value)>0 THEN 'ALL_SHORT_INPUT_DIGITS_DISCLOSED'
     WHEN v_cast_ok=false THEN 'MASK_OUTPUT_NOT_CASTABLE_TO_TARGET_TYPE'
     WHEN item.function_name='mask_dob' AND item.case_name='NORMAL' AND instr(v_actual,'02-29')>0 THEN 'EXACT_MONTH_DAY_RETAINED_REQUIRES_APPROVAL'
     WHEN item.function_name='mask_amount' AND item.input_value IS NOT NULL THEN 'ROUNDED_AMOUNT_OBSERVED_REQUIRES_APPROVAL'
     ELSE 'NO_BOUNDARY_FLAG_FOR_THIS_CASE' END;
   END IF;
  END one_call;
  SET v_results=array_append(v_results,named_struct('function_name',item.function_name,'case_name',item.case_name,'input_token',item.input_value,
   'reference_output',CASE WHEN v_gate='EXACT_REFERENCE_BODY' THEN v_expected ELSE NULL END,'actual_output',v_actual,'reference_check',v_check,
   'observation',v_observation,'cast_target',item.cast_target,'cast_back_ok',v_cast_ok,'condition_name',v_condition,'sqlstate',v_state));
 END FOR;
 SET v_sql=concat('CREATE OR REPLACE TEMPORARY VIEW abac_verify_udf_results AS SELECT r.* FROM (SELECT explode(from_json(CAST(unbase64(\'',base64(encode(to_json(v_results),'UTF-8')),'\') AS STRING),\'ARRAY<STRUCT<function_name:STRING,case_name:STRING,input_token:STRING,reference_output:STRING,actual_output:STRING,reference_check:STRING,observation:STRING,cast_target:STRING,cast_back_ok:BOOLEAN,condition_name:STRING,sqlstate:STRING>>\')) AS r)');
 EXECUTE IMMEDIATE v_sql;
 SELECT current_timestamp() AS checked_at,i.*,r.* FROM abac_verify_udf_results r CROSS JOIN abac_verify_identity i
 ORDER BY CASE WHEN reference_check='UDF_CALL_ERROR_OR_ACCESS_DENIED' THEN 0 WHEN observation<>'NO_BOUNDARY_FLAG_FOR_THIS_CASE' THEN 1 ELSE 2 END,function_name,case_name;
END;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Reproduce earlier design risks without impersonating Partial View
-- MAGIC
-- MAGIC These are **fixed, whitelisted expression tests**, never SQL execution of an arbitrary metadata body. They display only controlled tokens. `CURRENT_BODY_DESIGN_RISK` requires an exact live hash match with the reviewed function. A changed or hidden body is `REFERENCE_ONLY_RECHECK_CURRENT_BODY`, not a current finding. No automated severity assumes a business rule: passthrough, retained DOB and rounding require an owner decision; short-value disclosure and conversion/NULL effects are concrete expression outcomes.
-- MAGIC
-- MAGIC Partial DATE/TIMESTAMP conversion failure is an availability/type risk. It is not evidence of raw-data fallback. Ordinary NULL output being castable is not proof that the Partial branch is safe.

-- COMMAND ----------

-- VERIFY:design_cases
CREATE OR REPLACE TEMPORARY VIEW abac_verify_design_cases AS
SELECT * FROM VALUES
 ('R03','mask_sensitive','Partial passthrough','Controlled sensitive token','PASSTHROUGH','Approve allowed detail for Partial; analyst+Partial reaches this branch before analyst NULL.'),
 ('R03','mask_location','Partial passthrough','Boundary City','PASSTHROUGH','Separate coarse geography from personal/precise location requirements.'),
 ('R06','mask_dl','Two characters','AB','SHORT_DL','Do not retain both ends when they cover the complete input.'),
 ('R06','mask_dl','Four characters','ABCD','SHORT_DL','Use a short-input guard and validate expected identifier format.'),
 ('R06','mask_ssn','Three digits','123','SHORT_SSN','Reject/fully suppress malformed or short identifiers before retaining a suffix.'),
 ('R06','mask_phone','Three digits','123','SHORT_PHONE','Guard short or invalid normalized phone strings.'),
 ('R07','mask_dob','ISO date','1984-02-29','DOB','Agree permitted age/year detail; preserve DATE type when required.'),
 ('R07','mask_dob','Non-ISO date','02/29/1984','DOB','Parse approved formats explicitly rather than slicing string suffixes.'),
 ('R08','mask_freetext','NULL note',cast(NULL AS STRING),'TEXT_NULL','Preserve NULL if required by the contract; verify note-column bindings.'),
 ('R04','mask_critical','Timestamp','1984-02-29 12:34:56','TIMESTAMP_CAST','Use a typed temporal mask; test an actual Partial reader on bound columns.'),
 ('R04','mask_restricted','Date','1984-02-29','DATE_CAST','Use a DATE-returning mask or approved typed generalization.'),
 ('R09','mask_amount','Positive rounding','149.99','AMOUNT','Approve financial granularity; validate DOUBLE precision versus required DECIMAL semantics.'),
 ('R09','mask_amount','Negative rounding','-149.99','AMOUNT','Test signed values, thresholds and downstream aggregates.')
AS d(risk_id,function_name,test_case,input_token,expression_kind,recommendation);
CREATE OR REPLACE TEMPORARY VIEW abac_verify_design_results AS
WITH outputs AS (
 SELECT d.*,CASE expression_kind
 WHEN 'PASSTHROUGH' THEN input_token
 WHEN 'SHORT_DL' THEN concat(left(input_token,2),'***',right(input_token,2))
 WHEN 'SHORT_SSN' THEN concat('***-**-',right(input_token,4))
 WHEN 'SHORT_PHONE' THEN concat('***-***-',right(regexp_replace(input_token,'[^0-9]',''),4))
 WHEN 'DOB' THEN concat('****-',right(input_token,5))
 WHEN 'TEXT_NULL' THEN '[REDACTED - Authorized Access Required]'
 WHEN 'TIMESTAMP_CAST' THEN concat(repeat('*',length(input_token)-4),right(input_token,4))
 WHEN 'DATE_CAST' THEN concat(left(input_token,1),'***')
 WHEN 'AMOUNT' THEN cast(round(cast(input_token AS DOUBLE),-2) AS STRING) END AS partial_expression_output
 FROM abac_verify_design_cases d
)
SELECT o.*,f.definition_status,
 CASE WHEN f.definition_status='EXACT_REFERENCE_BODY' THEN 'CURRENT_BODY_DESIGN_RISK' ELSE 'REFERENCE_ONLY_RECHECK_CURRENT_BODY' END AS applicability,
 CASE WHEN expression_kind='DATE_CAST' THEN cast(try_cast(partial_expression_output AS DATE) AS STRING)
      WHEN expression_kind='TIMESTAMP_CAST' THEN cast(try_cast(partial_expression_output AS TIMESTAMP) AS STRING) END AS cast_back_output,
 'EXPRESSION_REPRODUCTION_NOT_ACTUAL_PARTIAL_ROLE_TEST' AS evidence_kind
FROM outputs o LEFT JOIN abac_verify_definition_status f USING(function_name);
SELECT risk_id,function_name,test_case,input_token,partial_expression_output,cast_back_output,applicability,evidence_kind,recommendation
FROM abac_verify_design_results ORDER BY risk_id,function_name,test_case;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Current tagged columns, direct bindings and type-risk candidates
-- MAGIC
-- MAGIC The values below are metadata only. No ML/Collate classification inference is involved. An untagged column is not automatically sensitive. Tag spelling/value variants are review candidates because policy predicates may require exact values. The four historic policy target values below are **review assumptions to compare with current DESCRIBE POLICY output**, not an inferred current policy map.
-- MAGIC
-- MAGIC The type list narrows the earlier date concern to live DATE/TIMESTAMP columns with these tier tags or a visible STRING-returning direct mask. A tag-to-function relationship remains unconfirmed until the effective policy and arguments are inspected. It is not correct to call every non-string column broken.

-- COMMAND ----------

-- VERIFY:column_matrix
CREATE OR REPLACE TEMPORARY VIEW abac_verify_column_matrix AS
WITH tags AS (
 SELECT catalog_name,schema_name,table_name,column_name,
 sort_array(collect_set(tag_value)) AS sensitivity_values
 FROM abac_verify_column_tags t CROSS JOIN abac_verify_settings s
 WHERE t.tag_name=s.sensitivity_key GROUP BY catalog_name,schema_name,table_name,column_name
), masks AS (
 SELECT catalog_name,schema_name,table_name,column_name,
 sort_array(collect_set(concat(mask_catalog,'.',mask_schema,'.',mask_name))) AS direct_mask_functions
 FROM abac_verify_direct_masks GROUP BY catalog_name,schema_name,table_name,column_name
)
SELECT c.*,coalesce(t.sensitivity_values,cast(array() AS ARRAY<STRING>)) AS sensitivity_values,
 coalesce(m.direct_mask_functions,cast(array() AS ARRAY<STRING>)) AS direct_mask_functions,
 concat('`',replace(c.catalog_name,'`','``'),'`.`',replace(c.schema_name,'`','``'),'`.`',replace(c.table_name,'`','``'),'`') AS quoted_table,
 concat('`',replace(c.column_name,'`','``'),'`') AS quoted_column
FROM abac_verify_columns c LEFT JOIN tags t USING(catalog_name,schema_name,table_name,column_name)
LEFT JOIN masks m USING(catalog_name,schema_name,table_name,column_name);
SELECT tag_value,count(*) AS visible_tagged_columns
FROM abac_verify_column_tags t CROSS JOIN abac_verify_settings s WHERE tag_name=sensitivity_key
GROUP BY tag_value ORDER BY visible_tagged_columns DESC;
SELECT t.*,'REVIEW_EXACT_POLICY_PREDICATE_NOT_A_CONFIRMED_GAP' AS finding
FROM abac_verify_column_tags t CROSS JOIN abac_verify_settings s
WHERE lower(trim(tag_name))=lower(sensitivity_key) AND
 (tag_name<>sensitivity_key OR tag_value NOT IN ('Confidential Critical','Confidential Restricted','Confidential Sensitive','Unclassified','Internal Only','Internal Use Only','Public'));
CREATE OR REPLACE TEMPORARY VIEW abac_verify_typed_candidates AS
SELECT c.*,'VERIFY_EFFECTIVE_UDF_AND_PARTIAL_CAST_BEHAVIOUR' AS next_check
FROM abac_verify_column_matrix c
WHERE c.data_type IN ('DATE','TIMESTAMP','TIMESTAMP_NTZ')
AND (exists(c.sensitivity_values,x->x IN ('Confidential Critical','Confidential Restricted','Confidential Sensitive','Unclassified'))
 OR EXISTS (SELECT 1 FROM abac_verify_direct_masks m JOIN abac_verify_routines r
 ON r.routine_catalog=m.mask_catalog AND r.routine_schema=m.mask_schema AND r.routine_name=m.mask_name
 WHERE m.catalog_name=c.catalog_name AND m.schema_name=c.schema_name AND m.table_name=c.table_name AND m.column_name=c.column_name AND r.full_data_type='STRING'));
SELECT * FROM abac_verify_typed_candidates ORDER BY schema_name,table_name,column_name;
SELECT * FROM abac_verify_direct_masks ORDER BY schema_name,table_name,column_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Aggregate probes on actual source columns
-- MAGIC
-- MAGIC Targets include visible exact-tier-tagged columns, direct-mask columns, and explicitly configured contracts. Configured contracts are prioritized; the column limit can defer others. No raw values, value hashes or arbitrary error text are returned. The sample is what this reader can see after applicable masks/row filters; it is not an unmasked baseline.
-- MAGIC
-- MAGIC `CONTRACT_VIOLATION_IN_SAMPLE` means output violates the explicitly configured requirement for the exact reader and manually verified binding. Without that contract, nonnull output is `OBSERVATION_REQUIRES_EFFECTIVE_POLICY_REVIEW`, not a claimed exposure. All-null and empty samples remain inconclusive for enforcement. A source error is an availability/access observation, never a masking pass. Exported condition identifiers help distinguish permissions, casts and mask conflicts.

-- COMMAND ----------

-- VERIFY:targets
CREATE OR REPLACE TEMPORARY VIEW abac_verify_probe_targets AS
WITH unique_contracts AS (
 SELECT catalog_name,schema_name,table_name,column_name,count(*) AS contract_rows,
 max(approved_reader) AS approved_reader,max(expected_mode) AS expected_mode,max(approved_regex) AS approved_regex,
 bool_and(binding_checked) AS binding_checked,max(contract_reference) AS contract_reference
 FROM abac_verify_source_contracts GROUP BY catalog_name,schema_name,table_name,column_name
), targets AS (
 SELECT c.*,coalesce(k.contract_rows,0) AS contract_rows,k.approved_reader,
 coalesce(k.expected_mode,'OBSERVE') AS expected_mode,k.approved_regex,k.binding_checked,k.contract_reference,
 row_number() OVER (ORDER BY CASE WHEN k.column_name IS NOT NULL THEN 0 ELSE 1 END,c.schema_name,c.table_name,c.column_name) AS target_number
 FROM abac_verify_column_matrix c LEFT JOIN unique_contracts k USING(catalog_name,schema_name,table_name,column_name)
 WHERE exists(c.sensitivity_values,x->x IN ('Confidential Critical','Confidential Restricted','Confidential Sensitive','Unclassified'))
 OR size(c.direct_mask_functions)>0 OR k.column_name IS NOT NULL
)
SELECT t.*,CASE WHEN NOT s.enable_source_probes THEN 'DISABLED'
 WHEN t.target_number>greatest(0,least(s.max_probe_columns,100)) THEN 'DEFERRED_BY_COLUMN_LIMIT'
 WHEN t.data_type IN ('ARRAY','MAP','STRUCT','BINARY','VARIANT') THEN 'TYPE_REQUIRES_MANUAL_PROBE'
 ELSE 'SELECTED' END AS selection_status
FROM targets t CROSS JOIN abac_verify_settings s;
SELECT selection_status,count(*) AS columns FROM abac_verify_probe_targets GROUP BY selection_status;
SELECT k.*,'CONTRACT_TARGET_NOT_VISIBLE_IN_SELECTED_SCOPE' AS status
FROM abac_verify_source_contracts k LEFT ANTI JOIN abac_verify_columns c USING(catalog_name,schema_name,table_name,column_name);
SELECT catalog_name,schema_name,table_name,column_name,selection_status,expected_mode,contract_rows
FROM abac_verify_probe_targets WHERE contract_rows>0 ORDER BY target_number;

-- COMMAND ----------

-- VERIFY:source_probes
CREATE OR REPLACE TEMPORARY VIEW abac_verify_source_results AS SELECT cast(NULL AS STRING) AS catalog_name,cast(NULL AS STRING) AS schema_name,cast(NULL AS STRING) AS table_name,cast(NULL AS STRING) AS column_name,cast(NULL AS BIGINT) AS sampled_rows,cast(NULL AS BIGINT) AS null_rows,cast(NULL AS BIGINT) AS nonnull_rows,cast(NULL AS BIGINT) AS contract_violations,cast(NULL AS STRING) AS expected_mode,cast(NULL AS BOOLEAN) AS contract_usable,cast(NULL AS STRING) AS verdict,cast(NULL AS STRING) AS contract_reference,cast(NULL AS STRING) AS condition_name,cast(NULL AS STRING) AS sqlstate WHERE false;
BEGIN
 DECLARE v_sql STRING;
 DECLARE v_n BIGINT;
 DECLARE v_null BIGINT;
 DECLARE v_nonnull BIGINT;
 DECLARE v_bad BIGINT;
 DECLARE v_limit INT;
 DECLARE v_ok BOOLEAN;
 DECLARE v_mode STRING;
 DECLARE v_pattern STRING;
 DECLARE v_pattern_check STRING;
 DECLARE v_status STRING;
 DECLARE v_condition STRING;
 DECLARE v_state STRING;
 DECLARE v_results ARRAY<STRUCT<catalog_name:STRING,schema_name:STRING,table_name:STRING,column_name:STRING,sampled_rows:BIGINT,null_rows:BIGINT,nonnull_rows:BIGINT,contract_violations:BIGINT,expected_mode:STRING,contract_usable:BOOLEAN,verdict:STRING,contract_reference:STRING,condition_name:STRING,sqlstate:STRING>> DEFAULT cast(array() AS ARRAY<STRUCT<catalog_name:STRING,schema_name:STRING,table_name:STRING,column_name:STRING,sampled_rows:BIGINT,null_rows:BIGINT,nonnull_rows:BIGINT,contract_violations:BIGINT,expected_mode:STRING,contract_usable:BOOLEAN,verdict:STRING,contract_reference:STRING,condition_name:STRING,sqlstate:STRING>>);
 SET v_limit=(SELECT greatest(1,least(sample_rows,1000)) FROM abac_verify_settings);
 FOR item AS SELECT * FROM abac_verify_probe_targets WHERE selection_status='SELECTED' ORDER BY target_number DO
  SET v_n=NULL; SET v_null=NULL; SET v_nonnull=NULL; SET v_bad=NULL; SET v_condition=NULL; SET v_state=NULL;
  SET v_ok=coalesce(item.contract_rows=1 AND item.binding_checked AND item.approved_reader=current_user()
   AND length(trim(item.contract_reference))>0 AND item.expected_mode IN ('ALL_NULL','MASK_PATTERN')
   AND (item.expected_mode<>'MASK_PATTERN' OR (left(item.approved_regex,1)='^' AND right(item.approved_regex,1)='$' AND length(item.approved_regex)>1)),false);
  SET v_mode=CASE WHEN v_ok THEN item.expected_mode ELSE 'OBSERVE' END;
  SET v_pattern=CASE WHEN v_mode='MASK_PATTERN' THEN item.approved_regex ELSE '(?!)' END;
  SET v_status='OBSERVATION_REQUIRES_EFFECTIVE_POLICY_REVIEW';
  one_source: BEGIN
   DECLARE EXIT HANDLER FOR SQLEXCEPTION
   BEGIN
    GET DIAGNOSTICS CONDITION 1 v_condition=CONDITION_IDENTIFIER,v_state=RETURNED_SQLSTATE;
    SET v_status='SOURCE_OR_PATTERN_ERROR_NOT_AN_ENFORCEMENT_PASS';
   END;
   IF v_mode='MASK_PATTERN' THEN SET v_pattern_check=regexp_replace('',v_pattern,''); END IF;
   SET v_sql=concat('SELECT count(*),coalesce(sum(CASE WHEN v IS NULL THEN 1 ELSE 0 END),0),coalesce(sum(CASE WHEN v IS NOT NULL THEN 1 ELSE 0 END),0),
coalesce(sum(CASE WHEN :mode=\'ALL_NULL\' AND v IS NOT NULL THEN 1 WHEN :mode=\'MASK_PATTERN\' AND v IS NOT NULL AND NOT (v RLIKE :pattern) THEN 1 ELSE 0 END),0)
FROM (SELECT cast(',item.quoted_column,' AS STRING) AS v FROM ',item.quoted_table,' LIMIT ',cast(v_limit AS STRING),') q');
   EXECUTE IMMEDIATE v_sql INTO v_n,v_null,v_nonnull,v_bad USING v_mode AS mode,v_pattern AS pattern;
   SET v_status=CASE WHEN v_ok AND v_bad>0 THEN 'CONTRACT_VIOLATION_IN_SAMPLE'
    WHEN v_n=0 THEN 'EMPTY_SAMPLE_INCONCLUSIVE'
    WHEN v_nonnull=0 THEN 'ALL_NULL_SAMPLE_INCONCLUSIVE_FOR_MASKING'
    WHEN v_ok THEN 'SAMPLE_CONSISTENT_WITH_CONFIGURED_SHAPE_ONLY'
    ELSE 'OBSERVATION_REQUIRES_EFFECTIVE_POLICY_REVIEW' END;
  END one_source;
  SET v_results=array_append(v_results,named_struct('catalog_name',item.catalog_name,'schema_name',item.schema_name,'table_name',item.table_name,'column_name',item.column_name,
   'sampled_rows',v_n,'null_rows',v_null,'nonnull_rows',v_nonnull,'contract_violations',CASE WHEN v_ok AND v_condition IS NULL THEN v_bad ELSE NULL END,
   'expected_mode',item.expected_mode,'contract_usable',v_ok,'verdict',v_status,'contract_reference',item.contract_reference,'condition_name',v_condition,'sqlstate',v_state));
 END FOR;
 SET v_sql=concat('CREATE OR REPLACE TEMPORARY VIEW abac_verify_source_results AS SELECT r.* FROM (SELECT explode(from_json(CAST(unbase64(\'',base64(encode(to_json(v_results),'UTF-8')),'\') AS STRING),\'ARRAY<STRUCT<catalog_name:STRING,schema_name:STRING,table_name:STRING,column_name:STRING,sampled_rows:BIGINT,null_rows:BIGINT,nonnull_rows:BIGINT,contract_violations:BIGINT,expected_mode:STRING,contract_usable:BOOLEAN,verdict:STRING,contract_reference:STRING,condition_name:STRING,sqlstate:STRING>>\')) AS r)');
 EXECUTE IMMEDIATE v_sql;
 SELECT current_timestamp() AS checked_at,current_user() AS reader,* FROM abac_verify_source_results
 ORDER BY CASE WHEN verdict='CONTRACT_VIOLATION_IN_SAMPLE' THEN 0 WHEN condition_name IS NOT NULL THEN 1 ELSE 2 END,schema_name,table_name,column_name;
END;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. Evidence summary and presentation table
-- MAGIC
-- MAGIC Start with the identity, current UDF observations and exact risks, then show policy capture and source probes. A current-body risk is a code-review finding. A failed source contract is a sampled behaviour finding. Neither says that all IFBI controls fail. Metadata unavailable/changed, unsampled columns, other roles and exception service principals are explicitly unresolved.

-- COMMAND ----------

-- VERIFY:summary
SELECT 'routines' AS metadata_source,status FROM abac_verify_routines_status
UNION ALL SELECT 'parameters' AS metadata_source,status FROM abac_verify_parameters_status
UNION ALL SELECT 'columns' AS metadata_source,status FROM abac_verify_columns_status
UNION ALL SELECT 'column_tags' AS metadata_source,status FROM abac_verify_column_tags_status
UNION ALL SELECT 'table_tags' AS metadata_source,status FROM abac_verify_table_tags_status
UNION ALL SELECT 'direct_masks' AS metadata_source,status FROM abac_verify_direct_masks_status
UNION ALL SELECT 'policies' AS metadata_source,status FROM abac_verify_policies_status;
SELECT current_timestamp() AS report_at,i.* FROM abac_verify_identity i;
SELECT 'Direct UDF cases executed' AS metric,count(*) AS cases FROM abac_verify_udf_results
UNION ALL SELECT 'UDF call/access errors',count_if(reference_check='UDF_CALL_ERROR_OR_ACCESS_DENIED') FROM abac_verify_udf_results
UNION ALL SELECT 'Reference behaviour mismatches',count_if(reference_check='REFERENCE_BEHAVIOUR_MISMATCH') FROM abac_verify_udf_results
UNION ALL SELECT 'Actual Partial boundary flags',count_if(observation NOT IN ('NO_BOUNDARY_FLAG_FOR_THIS_CASE','INSPECT_CONDITION_AND_SIGNATURE')) FROM abac_verify_udf_results
UNION ALL SELECT 'Current-body design risk cases (not role tests)',count_if(applicability='CURRENT_BODY_DESIGN_RISK') FROM abac_verify_design_results
UNION ALL SELECT 'Typed candidate columns (binding not inferred)',count(*) FROM abac_verify_typed_candidates
UNION ALL SELECT 'Actual source columns probed',count(*) FROM abac_verify_source_results
UNION ALL SELECT 'Sampled source contract violations',count_if(verdict='CONTRACT_VIOLATION_IN_SAMPLE') FROM abac_verify_source_results
UNION ALL SELECT 'Source/pattern errors',count_if(condition_name IS NOT NULL) FROM abac_verify_source_results
UNION ALL SELECT 'Deferred source columns',count_if(selection_status='DEFERRED_BY_COLUMN_LIMIT') FROM abac_verify_probe_targets;
SELECT function_name,case_name,input_token,actual_output,reference_check,observation,cast_target,cast_back_ok,condition_name,sqlstate
FROM abac_verify_udf_results
WHERE observation<>'NO_BOUNDARY_FLAG_FOR_THIS_CASE' OR reference_check IN ('REFERENCE_BEHAVIOUR_MISMATCH','UDF_CALL_ERROR_OR_ACCESS_DENIED')
ORDER BY function_name,case_name;
SELECT risk_id,sort_array(collect_set(function_name)) AS functions,applicability,
 sort_array(collect_set(recommendation)) AS recommended_changes
FROM abac_verify_design_results GROUP BY risk_id,applicability ORDER BY risk_id;
SELECT catalog_name,schema_name,table_name,column_name,verdict,expected_mode,contract_usable,contract_violations,condition_name,sqlstate
FROM abac_verify_source_results ORDER BY schema_name,table_name,column_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 8. What to tell IFBI, and acceptance criteria
-- MAGIC
-- MAGIC Use the fresh outputs to fill the evidence statement. Do not state that a risk persists if its live definition changed.
-- MAGIC
-- MAGIC > “We verified the deployed masking functions under **[reader/role]** and inspected current policy metadata. **[N]** live UDF cases executed; **[N]** call errors and **[N]** reference mismatches were observed. The following current definitions reproduce the documented boundary risks: **[risk IDs]**. We probed **[N]** existing columns using aggregate output only; **[N]** explicitly approved source contracts were violated. Other-role and exception testing remains **[status]**.”
-- MAGIC
-- MAGIC | Finding to demonstrate | Security/business consequence | Recommended action / acceptance criterion |
-- MAGIC |---|---|---|
-- MAGIC | R03: Partial Sensitive/location passthrough; analyst denial after Partial | Partial or overlapping analyst membership can receive original values if this is the effective UDF | Owner approves precise permitted detail; correct precedence where denial is intended; prove outcomes as real users |
-- MAGIC | R06: complete short identifier retained | A mask may decorate the entire short input instead of concealing it | Validate formats and suppress malformed/short input; prove boundary cases without raw-value fallback |
-- MAGIC | R04: STRING mask on DATE/TIMESTAMP path | Partial output can fail conversion/query execution | Deploy a typed temporal function/approved generalization; test real bound columns under each role |
-- MAGIC | R07: DOB suffix slicing | Retains exact month/day; other input formats give unintended detail | Define required DOB disclosure and typed/format-aware implementation |
-- MAGIC | R08: NULL note becomes a message | NULL counts and downstream logic change | Approve semantics or preserve NULL; bind the text mask to intended columns |
-- MAGIC | R09: DOUBLE rounding | Residual financial information, binary precision and aggregation changes | Approve granularity and numerical type; test thresholds, negatives and DECIMAL requirements |
-- MAGIC | R02/R05/R10: untested roles, bindings, exemptions or literal DEV groups | Direct UDF success can coexist with ineffective/unintended policy coverage | Capture actual TO/EXCEPT/WHEN/MATCH/USING; test real Ordinary/Partial/Full/Both/exempt identities in each environment |
-- MAGIC | R12: overlapping distinct masks | Conflicting masks can deny a query; unused UDFs protect nothing | Review effective policies and direct bindings together; make rules unambiguous; recheck conflict errors |
-- MAGIC
-- MAGIC **Release evidence:** an approved expected-output contract per role; live policy/binding capture; no unexplained boundary violations; typed-column tests; real multi-role and exception tests; no unexplained access/cast/conflict errors. Defining an exception is an access decision that needs review, not automatically a vulnerability. Row filters and aggregate-only visibility can make a sample empty. All-null samples cannot independently prove masking.
-- MAGIC
-- MAGIC **No changes are applied by this notebook.** After owners approve changes, deploy them through the existing controlled process and rerun the same tests. Export before changing readers/warehouse sessions. No classifier setup, full catalog classification run, model redeployment or repair notebook is needed.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 9. Capture effective policies and exact function bindings — separate cells
-- MAGIC
-- MAGIC Run these commands as top-level statements. `SHOW EFFECTIVE ... ON CATALOG` does not list all child table/schema policies. Run the generated **table** commands below for each source target, and describe any additional effective policies using the actual attachment scope. Match function name/signature, arguments, principals, exceptions, tag predicates and table conditions. Visible policy definitions alone do not prove the reader is included or that its column matches.
-- MAGIC
-- MAGIC The four DESCRIBE commands use historical IFBI DEV policy names. If a name/scope changed, retain the error and use the current policy inventory to describe the correct object. A missing privilege is a test-coverage limitation. Do not turn it into an absent-policy claim. Policy metadata may require READ METADATA, MANAGE or ownership.

-- COMMAND ----------

-- VERIFY:effective_table_commands
SELECT DISTINCT quoted_table,
 concat('SHOW EFFECTIVE POLICIES ON TABLE ',quoted_table,';') AS run_as_separate_statement
FROM abac_verify_probe_targets WHERE selection_status='SELECTED' ORDER BY quoted_table;
SELECT policy_name,on_securable_type,catalog_name,schema_name,securable_name,to_principals,except_principals,when_condition,match_columns,governed_tags
FROM abac_verify_policies ORDER BY on_securable_type,policy_name;
SELECT * FROM abac_verify_table_tags ORDER BY schema_name,table_name,tag_name;

-- COMMAND ----------

-- VERIFY:show_effective
SHOW EFFECTIVE POLICIES ON CATALOG ifbi_edw_dev_raw;

-- COMMAND ----------

-- VERIFY:describe_policy
DESCRIBE POLICY mask_ifbi_critical ON CATALOG ifbi_edw_dev_raw;

-- COMMAND ----------

-- VERIFY:describe_policy
DESCRIBE POLICY mask_ifbi_restricted ON CATALOG ifbi_edw_dev_raw;

-- COMMAND ----------

-- VERIFY:describe_policy
DESCRIBE POLICY mask_ifbi_sensitive ON CATALOG ifbi_edw_dev_raw;

-- COMMAND ----------

-- VERIFY:describe_policy
DESCRIBE POLICY mask_ifbi_unclassified ON CATALOG ifbi_edw_dev_raw;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Official reference / report limitations
-- MAGIC
-- MAGIC - [SHOW / SHOW EFFECTIVE POLICIES](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-aux-show-policies): inspect inherited and direct policies at the actual table scope.
-- MAGIC - [DESCRIBE POLICY](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-aux-describe-policy): inspect function, arguments and full policy specification.
-- MAGIC - [ABAC policy evaluation](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/policy-evaluation): identity, predicates, exemptions, casts and conflicting masks affect runtime behaviour.
-- MAGIC - [ABAC policy metadata](https://docs.databricks.com/aws/en/sql/language-manual/information-schema/abac_policy_definitions), [direct column masks](https://docs.databricks.com/aws/en/sql/language-manual/information-schema/column_masks), [routine metadata](https://docs.databricks.com/aws/en/sql/language-manual/information-schema/routines), [account-group membership](https://docs.databricks.com/aws/en/sql/language-manual/functions/is_account_group_member).
-- MAGIC
-- MAGIC Prepared 11 December 2026. The author has not executed these checks inside IFBI. Only results produced by running this notebook in the tenant establish its current behaviour. The exact reference hashes come from the earlier exported UDF definitions; any current relevance is gated on a fresh exact-body match. The notebook does not reconcile Collate, infer sensitivity, measure classifier accuracy or assert a universal security pass.
