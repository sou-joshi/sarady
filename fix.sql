UPDATE ifbi_edw_dev_raw.governance_classification_notebooks.icf8_config
SET specialist_endpoint = 'ifbi-ml-classifier-v4'
WHERE id = 1;

SELECT ai_query(
  'ifbi-ml-classifier-v4',
  named_struct('packet_json', '{"operation":"healthcheck"}'),
  returnType => 'STRING',
  failOnError => false
) AS endpoint_test;





SELECT
    c.k AS comparison_week,
    u.workspace_id,
    u.workspace_id = '7474655912092569' AS is_prd,
    u.billing_origin_product,
    u.sku_name,
    u.cloud,
    u.usage_unit,
    CASE
        WHEN c.priced_fraction = 0 THEN 'NO_PRICED_COVERAGE'
        WHEN c.priced_fraction < c.expected_fraction
            THEN 'PARTIAL_PRICE_COVERAGE'
        ELSE 'EXCESS_PRICE_COVERAGE'
    END AS issue,
    COUNT(*) AS affected_records,
    MIN(u.usage_start_time) AS first_usage,
    MAX(u.usage_end_time) AS last_usage,
    MIN(c.expected_fraction) AS min_expected_fraction,
    MIN(c.priced_fraction) AS min_priced_fraction,
    MAX(c.priced_fraction) AS max_priced_fraction
FROM ifbi_price_coverage c
JOIN system.billing.usage u
  ON c.account_id = u.account_id
 AND c.record_id = u.record_id
WHERE ABS(c.expected_fraction - c.priced_fraction) > 0.000001
GROUP BY ALL
ORDER BY is_prd DESC, affected_records DESC;



CASE
    WHEN r.sku_name = 'GENIE_FREE_USAGE' THEN CAST(0 AS DOUBLE)
    ELSE CAST(p.pricing.effective_list.default AS DOUBLE)
END AS usd_rate,
