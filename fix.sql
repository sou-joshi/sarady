UPDATE ifbi_edw_dev_raw.governance_classification_notebooks.icf8_config
SET specialist_endpoint = 'ifbi-ml-classifier-v4'
WHERE id = 1;

SELECT ai_query(
  'ifbi-ml-classifier-v4',
  named_struct('packet_json', '{"operation":"healthcheck"}'),
  returnType => 'STRING',
  failOnError => false
) AS endpoint_test;
