package pg

import (
	"context"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// Block 在确定丢失时冻结该代，或在探测不可用时暂时关闭可算标记。
// 临时阻断不会伪造位图，下一次完整复核才可恢复健康。
func (j *Journal) Block(ctx context.Context, permanent bool) error {
	return j.transaction(ctx, func(tx *gorm.DB) error {
		const update = `UPDATE ingest_health SET blocked=true,frozen=frozen OR ?,
 revision=revision+CASE WHEN NOT blocked OR frozen<>? THEN 1 ELSE 0 END,updated_at=now()
 WHERE source_epoch=? AND NOT frozen`
		if err := tx.Exec(update, permanent, permanent, j.Epoch).Error; err != nil {
			return err
		}
		if !permanent {
			return nil
		}
		if err := tx.Exec(`UPDATE ingest_progress SET frozen_reason='epoch',updated_at=now()
 WHERE source_epoch=? AND frozen_reason IS NULL`, j.Epoch).Error; err != nil {
			return err
		}
		return tx.Exec(`UPDATE ingest_checkpoint SET state='gap',updated_at=now()
 WHERE source_epoch=? AND state IN ('uplink','retry','events')`, j.Epoch).Error
	})
}

// Reject 在无法证明所属租户的损失发生时封闭相应分区，不能把非法投递跳过后恢复严格分析。
func (j *Journal) Reject(ctx context.Context, partition int) error {
	return j.transaction(ctx, func(tx *gorm.DB) error {
		const update = `UPDATE ingest_health SET blocked=true,hard_loss=true,
 incident_id=COALESCE(incident_id,?),unavailable_since=COALESCE(unavailable_since,clock_timestamp()),
 revision=revision+CASE WHEN incident_id IS NULL THEN 1 ELSE 0 END,updated_at=now()
 WHERE source_epoch=? AND (source_partition=? OR ?<0)`
		res := tx.Exec(update, idgen.New(), j.Epoch, partition, partition)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return coverage.ErrIdentity
		}
		return nil
	})
}

// 所有副本按同一个已提交截点上报年龄。备用副本不再续报上次断连时的旧值。
func (j *Journal) readCheckpoint(tx *gorm.DB, r *coverage.Round) error {
	const latest = `SELECT cut_at FROM ingest_checkpoint c WHERE source_epoch=? AND state='ready'
 AND ` + checkpointProof + ` ORDER BY cut_at DESC LIMIT 1`
	if err := tx.Raw(latest, j.Epoch).Scan(&r.Latest).Error; err != nil {
		return err
	}
	h, err := activeEpoch(tx)
	if err != nil {
		return err
	}
	if h.SourceEpoch != j.Epoch || h.Partitions != j.Partitions {
		return coverage.ErrIdentity
	}
	r.First = h.SourceFrom
	r.Blocked = h.usable(j.Clock.Now()) != nil
	return nil
}

func (j *Journal) report(ctx context.Context, r *coverage.Round) error {
	return j.leased(ctx, r.Lease, func(tx *gorm.DB) error {
		if err := j.readCheckpoint(tx, r); err != nil {
			return err
		}
		if err := j.missing(tx, r); err != nil {
			return err
		}
		// 每轮只回收已决、超期且没有回收游标引用的检查点。未决阶段及缺口永久保留。
		const prune = `DELETE FROM ingest_checkpoint WHERE id IN
 (SELECT c.id FROM ingest_checkpoint c WHERE c.source_epoch=? AND c.state='ready' AND c.cut_at<?
 AND NOT EXISTS(SELECT 1 FROM ingest_plan_gc g WHERE g.checkpoint_id=c.id)
 AND NOT EXISTS(SELECT 1 FROM ingest_health h WHERE h.recovery_id=c.id)
 ORDER BY c.cut_at LIMIT 100)`
		return tx.Exec(prune, j.Epoch, j.Clock.Now().Add(-48*time.Hour)).Error
	})
}

type pendingBound struct {
	Stream string `json:"stream"`
	Target int64  `json:"target"`
}

func (j *Journal) missing(tx *gorm.DB, r *coverage.Round) error {
	var values struct {
		Uplink, Events seqs
		RetrySeq       int64
	}
	const query = `SELECT
        (SELECT uplink FROM ingest_checkpoint WHERE source_epoch=? AND state IN ('uplink','retry','events')
         ORDER BY cut_at DESC LIMIT 1) AS uplink,
        (SELECT events FROM ingest_checkpoint WHERE source_epoch=? AND state='events'
         ORDER BY cut_at DESC LIMIT 1) AS events,
        (SELECT retry_seq FROM ingest_checkpoint WHERE source_epoch=? AND state IN ('retry','events')
         ORDER BY cut_at DESC LIMIT 1) AS retry_seq`
	if err := tx.Raw(query, j.Epoch, j.Epoch, j.Epoch).Scan(&values).Error; err != nil {
		return err
	}
	u, e, retry := values.Uplink, values.Events, values.RetrySeq
	targets := make([]pendingBound, 0, 2*j.Partitions+1)
	for i, n := range u {
		source, _ := sourceStreams(i, j.Partitions)
		targets = append(targets, pendingBound{source, n})
	}
	for i, n := range e {
		_, target := sourceStreams(i, j.Partitions)
		targets = append(targets, pendingBound{target, n})
	}
	if retry != 0 {
		targets = append(targets, pendingBound{mq.StreamScriptRetry, retry})
	}
	if len(targets) == 0 {
		return nil
	}
	raw, err := json.Marshal(targets)
	if err != nil {
		return err
	}
	var rows []missingRow
	if err := tx.Raw(missingSQL, string(raw), j.Epoch).Scan(&rows).Error; err != nil {
		return err
	}
	for i := range rows {
		row := &rows[i]
		n, err := row.remaining()
		if err != nil {
			return err
		}
		switch {
		case row.Stream == mq.StreamScriptRetry:
			r.RetryMissing += n
		case strings.HasPrefix(row.Stream, mq.StreamUplink+"_"),
			strings.HasPrefix(row.Stream, mq.StreamTelemetryRaw+"_"):
			r.UplinkMissing += n
		default:
			r.EventsMissing += n
		}
	}
	return nil
}

type missingRow struct {
	Stream, FirstBlock, LastBlock   string
	ContiguousSeq, Target, Interior int64
}

// 库内按位计数完整中间块，只传回两个可能部分覆盖的边界页。
const missingSQL = `WITH targets AS (SELECT stream,target FROM jsonb_to_recordset(?::jsonb)
 AS d(stream text,target bigint))
 SELECT p.stream,p.contiguous_seq,t.target,
 COALESCE(sum(bit_count(b.bits)) FILTER(WHERE b.block_no>p.contiguous_seq/8192
 AND b.block_no<(t.target-1)/8192),0)::bigint AS interior,
 max(encode(b.bits,'hex')) FILTER(WHERE b.block_no=p.contiguous_seq/8192) AS first_block,
 max(encode(b.bits,'hex')) FILTER(WHERE b.block_no=(t.target-1)/8192) AS last_block
 FROM targets t JOIN ingest_progress p ON p.stream=t.stream
 LEFT JOIN ingest_bitmap b ON b.progress_id=p.id AND b.block_no BETWEEN p.contiguous_seq/8192 AND (t.target-1)/8192
 WHERE p.source_epoch=? AND t.target>p.contiguous_seq GROUP BY p.stream,p.contiguous_seq,t.target`

func (r *missingRow) remaining() (int64, error) {
	pages := make(coverage.Blocks)
	for k, v := range map[int64]string{
		r.ContiguousSeq / coverage.BlockBits: r.FirstBlock, (r.Target - 1) / coverage.BlockBits: r.LastBlock,
	} {
		if v == "" {
			continue
		}
		data, err := hex.DecodeString(v)
		if err != nil || len(data) != int(coverage.BlockBytes) {
			return 0, coverage.ErrEvidence
		}
		pages[k] = data
	}
	p := coverage.Progress{ContiguousSeq: r.ContiguousSeq}
	n := p.Missing(r.Target, pages) - r.Interior
	if n < 1 {
		return 0, errors.New("缺位与连续前缀尚不一致")
	}
	return n, nil
}

// Probe 在启动时核实主库与当前切换代，处理者可以在 writer 就绪后再启动。
// 未完成采样不允许严格读取，但不应阻止其他处理者上线。
func (j *Journal) Probe(ctx context.Context) error {
	return j.transaction(ctx, func(tx *gorm.DB) error {
		h, err := activeEpoch(tx)
		if err != nil {
			return err
		}
		if h.SourceEpoch != j.Epoch || h.Partitions != j.Partitions {
			return coverage.ErrIdentity
		}
		return nil
	})
}

// BindWriter 固定临时缺少处理者时仍须独立成立的物理来源及消费身份。不得覆盖同代已有摘要。
func (j *Journal) BindWriter(ctx context.Context, digest [32]byte) error {
	if digest == ([32]byte{}) {
		return coverage.ErrIdentity
	}
	return j.transaction(ctx, func(tx *gorm.DB) error {
		const save = `UPDATE ingest_health SET writer_digest=COALESCE(writer_digest,?),updated_at=now()
 WHERE source_epoch=? AND source_partition=0 AND NOT frozen AND (writer_digest IS NULL OR writer_digest=?)`
		res := tx.Exec(save, digest[:], j.Epoch, digest[:])
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return coverage.ErrIdentity
		}
		return nil
	})
}
