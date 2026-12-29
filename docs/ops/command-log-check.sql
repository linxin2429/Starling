-- 单租户、单产品、单设备的一页。只读两份投影参数，不连接业务表，使用方法见 command-log-recovery.md。
WITH input AS (
    SELECT $1::uuid AS tenant_id, $2::uuid AS product_id, $3::uuid AS device_id,
           $4::bigint AS start_ms, $5::bigint AS end_ms, $6::jsonb AS pg_rows, $7::jsonb AS td_rows
), page AS (
    SELECT tenant_id, product_id, device_id, start_ms, end_ms, pg_rows, td_rows
    FROM input
    WHERE start_ms < end_ms AND jsonb_array_length(pg_rows) BETWEEN 1 AND 200
      AND jsonb_array_length(td_rows) BETWEEN 0 AND 200
      AND tenant_id <> '00000000-0000-0000-0000-000000000000'
      AND product_id <> '00000000-0000-0000-0000-000000000000'
      AND device_id <> '00000000-0000-0000-0000-000000000000'
), snapshots AS (
    SELECT p.is_pg, r.mid, r.ts_ms, r.revision, r.state,
           (r.tenant_id = s.tenant_id AND r.product_id = s.product_id AND r.device_id = s.device_id
            AND r.ts_ms >= s.start_ms AND r.ts_ms < s.end_ms AND r.mid <> '00000000-0000-0000-0000-000000000000'
            AND r.revision > 0 AND r.state IN ('created', 'queued', 'sent', 'delivered', 'succeeded',
                'failed', 'timeout', 'expired', 'canceled')) IS TRUE AS valid
    FROM page s
    CROSS JOIN LATERAL (VALUES (true, s.pg_rows), (false, s.td_rows)) p(is_pg, records)
    CROSS JOIN LATERAL jsonb_to_recordset(p.records) AS r(
        tenant_id uuid, product_id uuid, device_id uuid, mid uuid, ts_ms bigint, revision bigint, state text
    )
), invalid AS (
    SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM page)
    UNION ALL
    SELECT 1 FROM snapshots WHERE NOT valid
), compared AS (
    SELECT mid, count(*) FILTER (WHERE is_pg) AS pg_count, count(*) FILTER (WHERE NOT is_pg) AS td_count,
           min(revision) FILTER (WHERE is_pg) AS pg_revision, min(revision) FILTER (WHERE NOT is_pg) AS td_revision,
           min(ts_ms) <> max(ts_ms) AS key_diff, min(state) <> max(state) AS state_diff
    FROM snapshots GROUP BY mid
)
SELECT NULL::uuid AS mid, NULL::bigint AS pg_revision, NULL::bigint AS td_revision, 'invalid' AS result
WHERE EXISTS (SELECT 1 FROM invalid)
UNION ALL
SELECT mid, CASE WHEN pg_count = 1 THEN pg_revision END, CASE WHEN td_count = 1 THEN td_revision END,
       CASE WHEN pg_count > 1 OR td_count > 1 THEN 'duplicate'
            WHEN pg_count = 0 THEN 'unknown'
            WHEN td_count = 0 THEN 'missing'
            WHEN key_diff THEN 'wrong_key'
            WHEN td_revision < pg_revision THEN 'behind'
            WHEN td_revision > pg_revision THEN 'ahead'
            WHEN state_diff THEN 'conflict'
            ELSE 'match' END
FROM compared WHERE NOT EXISTS (SELECT 1 FROM invalid)
ORDER BY mid;
