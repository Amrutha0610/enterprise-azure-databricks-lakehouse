-- Outcome of every pipeline step
SELECT run_id, stage, entity, status, duration_s, metrics
FROM ops_pipeline_runs
ORDER BY started_at DESC;

-- Rows failing each quality rule
SELECT entity, rule, SUM(failed_rows) AS failed_rows
FROM ops_rule_failures
GROUP BY entity, rule
ORDER BY entity, failed_rows DESC, rule;

-- Files rejected because they break the contract
SELECT entity, source_file, reason
FROM ops_rejected_files
ORDER BY source_file;

-- Customers with the longest change history
SELECT customer_id,
       COUNT(*) AS versions,
       CONCAT_WS(' > ', TRANSFORM(ARRAY_SORT(COLLECT_LIST(STRUCT(change_seq, country))),
                                  v -> COALESCE(v.country, 'deleted'))) AS countries
FROM silver_customers
GROUP BY customer_id
ORDER BY versions DESC, customer_id
LIMIT 5;
