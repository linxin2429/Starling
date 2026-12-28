-- +goose Up
-- 不追认恢复库里来源不明的旧记录，查询与退役时仍逐项复核实际前缀。
ALTER TABLE ingest_checkpoint ADD CONSTRAINT ck_ingest_checkpoint_proof CHECK (
    state='gap' OR (
        array_ndims(uplink)=1 AND array_lower(uplink,1)=1
        AND array_position(uplink,NULL) IS NULL AND 0<=ALL(uplink)
        AND (state='uplink' OR (
            max_retry_seq IS NOT NULL AND retry_seq IS NOT NULL AND max_retry_seq<=retry_seq
        ))
        AND (state NOT IN ('events','ready') OR (
            max_event_seq IS NOT NULL AND array_ndims(max_event_seq)=1 AND array_lower(max_event_seq,1)=1
            AND array_position(max_event_seq,NULL) IS NULL AND 0<=ALL(max_event_seq)
            AND events IS NOT NULL AND array_ndims(events)=1 AND array_lower(events,1)=1
            AND array_position(events,NULL) IS NULL AND 0<=ALL(events)
        ))
        AND (state<>'ready' OR settled_at IS NOT NULL)
    )
) NOT VALID;

-- +goose Down
ALTER TABLE ingest_checkpoint DROP CONSTRAINT ck_ingest_checkpoint_proof;
