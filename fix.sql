SELECT
  COALESCE(f.severity, 'INFO') AS priority,

  COALESCE(
    f.title,
    'No candidate anomalies in the evaluated observations'
  ) AS finding,

  COALESCE(
    f.summary,
    'Review source coverage and baseline readiness before treating this as normal operation.'
  ) AS explanation,

  COALESCE(
    f.recommendation,
    'Check the workspace, cutoff dates and recorded run counts.'
  ) AS recommended_action,

  f.entity_key AS affected_entity,
  get_json_object(f.evidence_json, '$.principal') AS principal,
  f.detector_id,
  c.workspace_id,
  c.analysis_end AS billing_end_exclusive,
  c.operational_end,

  (SELECT COUNT(*) FROM m_runs) AS recorded_parent_runs,
  (SELECT COUNT(*) FROM m_tasks) AS recorded_task_runs,

  CASE
    WHEN NOT(c.workspace_id RLIKE '^[0-9]+$')
      OR c.window_days NOT BETWEEN 1 AND 7
      THEN raise_error('Set a numeric workspace ID and a window of 1..7 days')

    WHEN v.billing_records = 0
      THEN raise_error('No scoped billing records: check workspace, dates and source access')

    WHEN v.duplicate_record_ids <> 0 OR v.invalid_billing_records <> 0
      THEN raise_error('Invalid or duplicate billing records')

    WHEN v.invalid_price_intervals <> 0 OR v.invalid_price_coverage <> 0
      THEN raise_error('Missing, invalid or overlapping paid prices')

    WHEN v.latest_ingestion_date < date_sub(c.analysis_end, 1)
      THEN raise_error('Billing ingestion watermark is old: check source delivery')

    WHEN v.invalid_reconciliation <> 0
      THEN raise_error('Contributor amounts do not reconcile')

    ELSE 'SOURCE_CHECKS_PASSED_READ_ONLY'
  END AS assessment_status

FROM m_context c
CROSS JOIN m_validation v
LEFT JOIN m_findings f ON TRUE

ORDER BY
  CASE f.severity
    WHEN 'P1' THEN 1
    WHEN 'P2' THEN 2
    WHEN 'P3' THEN 3
    ELSE 4
  END,
  f.detector_id,
  f.entity_key;
