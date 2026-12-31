package pg

// checkpointProof 使用同一主库快照检查别名 c 的阶段和向量。旧备份可能缺列，不能单独信任 state。
// 截点有 P 个来源，登记遥测日志后有 2P 个，后一半对应原始日志与标准化日志。
// 在等待下个目标的阶段复核已完成部分。只要 U、R 已连续且 E 目标完整就可退役，ready 还需 E 连续。
const checkpointProof = `COALESCE((
    c.state IN ('uplink','retry','events','ready')
    AND array_ndims(c.uplink)=1 AND array_lower(c.uplink,1)=1
    AND (c.state='uplink' OR c.retry_seq>=c.max_retry_seq)
    AND (c.state NOT IN ('events','ready') OR (
        cardinality(c.events)=cardinality(c.uplink) AND array_ndims(c.events)=1 AND array_lower(c.events,1)=1
        AND cardinality(c.max_event_seq)=cardinality(c.uplink) AND array_ndims(c.max_event_seq)=1
        AND array_lower(c.max_event_seq,1)=1))
    AND (c.state<>'ready' OR c.settled_at IS NOT NULL)
    AND EXISTS (SELECT 1 FROM ingest_progress s
        WHERE s.source_epoch=c.source_epoch AND s.stream='SCRIPT_RETRY' AND s.frozen_reason IS NULL
        AND (c.state='uplink' OR s.base_seq<=c.retry_seq)
        AND (c.state NOT IN ('events','ready') OR s.contiguous_seq>=c.retry_seq))
    AND cardinality(c.uplink)=(SELECT count(*) FROM ingest_health h
        CROSS JOIN LATERAL (VALUES (h.source_partition+1,'UPLINK_','EVENTS_'),
            (h.partition_count+h.source_partition+1,'TELEMETRY_RAW_','TELEMETRY_')) x(n,source,target)
        JOIN ingest_progress u ON u.source_epoch=h.source_epoch AND u.stream=x.source||h.source_partition
        JOIN ingest_progress e ON e.source_epoch=h.source_epoch AND e.stream=x.target||h.source_partition
        WHERE h.source_epoch=c.source_epoch AND x.n<=cardinality(c.uplink)
        AND cardinality(c.uplink) IN (h.partition_count,2*h.partition_count)
        AND NOT h.frozen AND u.frozen_reason IS NULL AND e.frozen_reason IS NULL
        AND c.uplink[x.n]>=u.base_seq
        AND (c.state='uplink' OR c.uplink[x.n]<=u.contiguous_seq)
        AND (c.state NOT IN ('events','ready') OR (
            c.events[x.n]>=e.base_seq AND c.events[x.n]>=c.max_event_seq[x.n] AND c.max_event_seq[x.n]>=0))
        AND (c.state<>'ready' OR c.events[x.n]<=e.contiguous_seq))
),false)`
