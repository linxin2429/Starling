-- +goose Up
ALTER TABLE ingest_health ADD COLUMN writer_digest bytea;
COMMENT ON COLUMN ingest_health.writer_digest IS '分区零固定本代物理来源与预建写入订阅身份摘要，首次激活后不可替换';
ALTER TABLE ingest_health ADD CONSTRAINT ck_ingest_health_writer_digest
    CHECK (writer_digest IS NULL OR (source_partition=0 AND octet_length(writer_digest)=32)) NOT VALID;

-- +goose Down
ALTER TABLE ingest_health DROP COLUMN writer_digest;
