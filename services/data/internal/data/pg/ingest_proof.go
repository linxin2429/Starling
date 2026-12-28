package pg

// checkpointProof 使用同一主库快照检查别名 c 的阶段和向量。旧备份可能缺列，不能单独信任 state。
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
        JOIN ingest_progress u ON u.source_epoch=h.source_epoch AND u.stream='UPLINK_'||h.source_partition
        JOIN ingest_progress e ON e.source_epoch=h.source_epoch AND e.stream='EVENTS_'||h.source_partition
        WHERE h.source_epoch=c.source_epoch AND h.partition_count=cardinality(c.uplink)
        AND NOT h.frozen AND u.frozen_reason IS NULL AND e.frozen_reason IS NULL
        AND c.uplink[h.source_partition+1]>=u.base_seq
        AND (c.state='uplink' OR c.uplink[h.source_partition+1]<=u.contiguous_seq)
        AND (c.state NOT IN ('events','ready') OR (
            c.events[h.source_partition+1]>=e.base_seq
            AND c.events[h.source_partition+1]>=c.max_event_seq[h.source_partition+1]
            AND c.max_event_seq[h.source_partition+1]>=0))
        AND (c.state<>'ready' OR c.events[h.source_partition+1]<=e.contiguous_seq))
),false)`
