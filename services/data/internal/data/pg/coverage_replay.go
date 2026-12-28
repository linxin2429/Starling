package pg

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// 共用事务锁串行化“复核未关闭后登记重放”和“查询待证重放后提交关闭意图”。
// 事务内不访问总线，查询重新读取锁等待期间已提交的边界。
func lockReplay(tx *gorm.DB, epoch uuid.UUID, p int) error {
	const lock = `SELECT pg_advisory_xact_lock(hashtextextended('data.dlq-replay/'||?::text,?::bigint))`
	return tx.Exec(lock, epoch.String(), p).Error
}

func replayBoundary(tx *gorm.DB, o coverage.ReplayOrigin) (coverage.ReplayBoundary, error) {
	var b coverage.ReplayBoundary
	h, err := activeEpoch(tx)
	if err != nil {
		return b, err
	}
	if o.Epoch != h.SourceEpoch || o.Partition < 0 || o.Partition >= h.Partitions || o.Sequence < 1 || o.Isolated < 1 {
		return b, biz.ErrDLQMessageNotReplayable
	}
	uplink := mq.PartitionStreamName(mq.StreamUplink, o.Partition)
	if o.Stream != mq.StreamScriptRetry && (o.Stream != uplink || o.Isolated < o.Sequence) {
		return b, biz.ErrDLQMessageNotReplayable
	}
	const query = `SELECT g.guard_seq,g.retired_through,g.block_size,g.plan_created_at,t.stream_created_at
 FROM ingest_plan_gc g JOIN ingest_progress u ON u.source_epoch=g.source_epoch AND u.stream=?
 JOIN ingest_progress t ON t.source_epoch=g.source_epoch AND t.stream=?
 WHERE g.source_epoch=? AND g.source_partition=? AND g.plan_created_at IS NOT NULL
 AND u.frozen_reason IS NULL AND t.frozen_reason IS NULL AND u.base_seq<? AND t.base_seq<?
 AND greatest(g.retired_through,coalesce(g.intent,0))<?`
	res := tx.Raw(query, uplink, o.Stream, o.Epoch, o.Partition, o.Sequence, o.Isolated, o.Sequence).Scan(&b)
	if res.Error != nil {
		return b, res.Error
	}
	if res.RowsAffected != 1 {
		return b, biz.ErrDLQMessageNotReplayable
	}
	return b, nil
}

// ReplayBoundary 在死信受理和发送之前核实当前切换代及尚未关闭的原位置。
func (e Evidence) ReplayBoundary(ctx context.Context, o coverage.ReplayOrigin) (coverage.ReplayBoundary, error) {
	var b coverage.ReplayBoundary
	err := e.withTenant(ctx, uuid.MustParse(audit.PlatformTenantID), func(tx *gorm.DB) error {
		var err error
		b, err = replayBoundary(tx, o)
		return err
	})
	return b, err
}

// ReserveReplay 在发布前重新核对原位置，写入一条仅属于本次尝试的暂缓清理记录。
func (e Evidence) ReserveReplay(ctx context.Context, s coverage.ReplaySlot) (uuid.UUID, error) {
	o := s.Origin
	if s.Target <= o.Isolated {
		return uuid.Nil, biz.ErrDLQMessageNotReplayable
	}
	id := idgen.New()
	err := e.withTenant(ctx, uuid.MustParse(audit.PlatformTenantID), func(tx *gorm.DB) error {
		if err := lockReplay(tx, o.Epoch, o.Partition); err != nil {
			return err
		}
		if _, err := replayBoundary(tx, o); err != nil {
			return err
		}
		const put = `INSERT INTO data_dlq_replay_fence(id,tenant_id,source_epoch,source_partition,
 source_seq,stream,target_seq)
 VALUES (?,?,?,?,?,?,?)`
		return one(tx.Exec(put, id, audit.PlatformTenantID, o.Epoch, o.Partition, o.Sequence, o.Stream, s.Target))
	})
	if err != nil {
		return uuid.Nil, err
	}
	return id, nil
}

// WithdrawReplay 仅在明确未新增目标消息时撤销本次尝试，不能按原位置批量取消并行的重放。
func (e Evidence) WithdrawReplay(ctx context.Context, id uuid.UUID) error {
	return e.withTenant(ctx, uuid.MustParse(audit.PlatformTenantID), func(tx *gorm.DB) error {
		const remove = `DELETE FROM data_dlq_replay_fence WHERE tenant_id=? AND id=?`
		return tx.Exec(remove, audit.PlatformTenantID, id).Error
	})
}

// replayLimit 根据同一份已证 U/R 的检查点释放目标位置已经确定的保护。
// 更早的完整块仍可清理，其他分区不会因本次重放停顿。
func (j *Journal) replayLimit(tx *gorm.DB, p int, u, r int64) (int64, error) {
	const release = `DELETE FROM data_dlq_replay_fence WHERE tenant_id=? AND id IN
 (SELECT id FROM data_dlq_replay_fence WHERE tenant_id=? AND source_epoch=? AND source_partition=?
 AND target_seq<=CASE stream WHEN 'SCRIPT_RETRY' THEN ?::bigint ELSE ?::bigint END ORDER BY id LIMIT 100)`
	if err := tx.Exec(release, audit.PlatformTenantID, audit.PlatformTenantID, j.Epoch, p, r, u).Error; err != nil {
		return 0, err
	}
	const remaining = `SELECT coalesce(min(source_seq)-1,?::bigint) FROM data_dlq_replay_fence
 WHERE tenant_id=? AND source_epoch=? AND source_partition=?
 AND target_seq>CASE stream WHEN 'SCRIPT_RETRY' THEN ?::bigint ELSE ?::bigint END`
	var through int64
	err := tx.Raw(remaining, u, audit.PlatformTenantID, j.Epoch, p, r, u).Scan(&through).Error
	return min(u, through), err
}

// PositionCreated 校验已落盘设备事件的物理位置和原上行位置，不能把切换水位之前的旧数据发回现行流。
func (e Evidence) PositionCreated(ctx context.Context, epoch uuid.UUID, stream string, seq int64) (time.Time, error) {
	var created time.Time
	err := e.withTenant(ctx, uuid.MustParse(audit.PlatformTenantID), func(tx *gorm.DB) error {
		h, err := activeEpoch(tx)
		if err != nil {
			return err
		}
		if h.SourceEpoch != epoch {
			return biz.ErrDLQMessageNotReplayable
		}
		const query = `SELECT stream_created_at FROM ingest_progress WHERE source_epoch=? AND stream=?
 AND base_seq<? AND frozen_reason IS NULL`
		res := tx.Raw(query, epoch, stream, seq).Scan(&created)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return biz.ErrDLQMessageNotReplayable
		}
		return nil
	})
	return created, err
}
