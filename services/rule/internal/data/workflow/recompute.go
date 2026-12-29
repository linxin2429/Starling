package workflow

import (
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// RecomputeStep 只调用受控统计读取端口。整个更正任务不会调用正式执行或动作派发。
type RecomputeStep struct {
	Store  *Store
	Engine *wf.Engine
}

type part struct {
	o              wf.Occurrence
	page           wf.ReadPage
	total, pending int
	cause          error
	waitRuntime    bool
}

// Prepare 读取原始任务的一页，所有远程调用均在 LRO 业务事务外。
func (r RecomputeStep) Prepare(ctx context.Context, t *lro.Task) (any, error) {
	var p part
	tenant := t.TenantID.String()
	err := r.Store.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		p = part{}
		var row struct {
			ID, OccurrenceID string
			DeadlineAt       time.Time
			Initiator        []byte
			ExpectedRevision int64
		}
		err := one(tx.Raw(`SELECT id,occurrence_id,deadline_at,initiator,expected_revision FROM rule_aggregate_read
            WHERE tenant_id=? AND task_id=? AND status='READING' AND correction`, tenant, t.ID).Scan(&row))
		if err != nil {
			return err
		}
		var current occurrenceRow
		err = one(tx.Raw(occurrenceSelect+" WHERE o.tenant_id=? AND o.id=?", tenant, row.OccurrenceID).Scan(&current))
		if err != nil {
			return err
		}
		p.o, err = current.value()
		if err != nil {
			return err
		}
		p.o.Correction, p.o.TaskID, p.o.ReadID, p.o.Deadline = true, t.ID.String(), row.ID, row.DeadlineAt
		if json.Unmarshal(row.Initiator, &p.o.Initiator) != nil {
			return corrupt()
		}
		if p.o.Revision != row.ExpectedRevision || !r.Store.now().Before(p.o.Deadline) {
			p.cause = errorx.FailedPrecondition("RULE_CORRECTION_STALE", "原结果修订或更正期限已失效")
			return nil
		}
		return p.loadBatch(tx)
	})
	if err != nil || p.cause != nil {
		return p, err
	}
	if p.pending > 0 {
		p.page, err = r.Engine.PrepareRead(ctx, p.o)
	} else {
		err = r.Engine.RecheckOccurrence(ctx, p.o)
	}
	if errors.Is(err, catalog.ErrRuntimeUnavailable) {
		p.waitRuntime = true
		return p, nil
	}
	if errorx.IsCode(err, errorx.CodePermissionDenied) || errorx.IsCode(err, errorx.CodeFailedPrecondition) {
		p.cause = err
		return p, nil
	}
	return p, err
}

func (p *part) loadBatch(tx *gorm.DB) error {
	var counts struct{ Total, Pending int }
	err := tx.Raw(`SELECT count(*) AS total,count(*) FILTER (WHERE status='PENDING') AS pending
            FROM rule_aggregate_batch WHERE tenant_id=? AND read_id=?`, p.o.TenantID, p.o.ReadID).Scan(&counts).Error
	if err != nil {
		return err
	}
	p.total, p.pending = counts.Total, counts.Pending
	if p.total < 1 {
		return corrupt()
	}
	if p.pending > 0 {
		return nextBatch(tx, &p.o)
	}
	return nil
}

// Apply 只发布已完整读取且最后一次权限复核通过的修订。进度屏障待定时仅延后原页。
func (r RecomputeStep) Apply(_ context.Context, tx *gorm.DB, t *lro.Task, prepared any, sc lro.StepContext) error {
	p, ok := prepared.(part)
	if !ok || p.o.TaskID != t.ID.String() || p.o.TenantID != t.TenantID.String() {
		return lro.ErrInvalidTask
	}
	if p.cause != nil {
		return sc.Fail(p.cause)
	}
	now := r.Store.now()
	if !now.Before(p.o.Deadline) {
		return sc.Fail(errorx.FailedPrecondition("RULE_CORRECTION_EXPIRED", "更正期限已到"))
	}
	if p.waitRuntime {
		// 缺能力的副本只延后投递，保留原检查点和读取页，避免耗尽本条消息的重投次数。
		next := now.Add(time.Second)
		if p.o.Deadline.Before(next) {
			next = p.o.Deadline
		}
		return lro.AdvanceAt(sc, nil, nil, t.ProgressPercent, next)
	}
	if p.pending == 0 {
		return r.publish(tx, p.o, sc, now)
	}
	checkpoint, err := encode(map[string]any{"page": p.o.PageID, "pending": p.pending})
	if err != nil {
		return err
	}
	if next := p.page.DeferUntil; !next.IsZero() {
		if err := postpone(tx, p.o, next, now); err != nil {
			return err
		}
		return lro.AdvanceAt(sc, checkpoint, nil, t.ProgressPercent, next)
	}
	data, err := encode(p.page.Values)
	if err != nil {
		return err
	}
	if _, err = completeBatch(tx, p.o, data, now); err != nil {
		return err
	}
	return sc.Advance(checkpoint, nil, (p.total-p.pending+1)*99/p.total)
}

func (r RecomputeStep) publish(tx *gorm.DB, o wf.Occurrence, sc lro.StepContext, at time.Time) error {
	var current struct{ Revision int64 }
	err := one(tx.Raw(`SELECT revision FROM rule_occurrence WHERE tenant_id=? AND id=?
        AND status='SUCCEEDED' FOR UPDATE`, o.TenantID, o.ID).Scan(&current))
	if err != nil {
		return err
	}
	if current.Revision != o.Revision {
		return sc.Fail(wf.Conflict())
	}
	return r.publishCorrection(tx, o, sc, at)
}

func (r RecomputeStep) publishCorrection(tx *gorm.DB, o wf.Occurrence, sc lro.StepContext, at time.Time) error {
	before, err := previous(tx, o)
	if err != nil {
		return err
	}
	var pages []struct{ Stage []byte }
	err = tx.Raw(`SELECT stage FROM rule_aggregate_batch WHERE tenant_id=? AND read_id=? AND status='COMPLETE'
        ORDER BY batch_no`, o.TenantID, o.ReadID).Scan(&pages).Error
	if err != nil {
		return err
	}
	return r.compare(tx, o, sc, at, before, pages)
}

func (r RecomputeStep) compare(
	tx *gorm.DB, o wf.Occurrence, sc lro.StepContext, at time.Time,
	before map[string]wf.AggregateValue, pages []struct{ Stage []byte },
) error {
	changes, unproved := 0, 0
	for _, page := range pages {
		var values []wf.AggregateValue
		if json.Unmarshal(page.Stage, &values) != nil {
			return corrupt()
		}
		for idx := range values {
			v := values[idx]
			old, ok := before[v.DeviceID]
			if !ok || v.Position != old.Position {
				return corrupt()
			}
			delete(before, v.DeviceID)
			if v.Quality != "OK" {
				unproved++
			}
			if sameValue(old, v) {
				continue
			}
			if err := r.addChange(tx, o, old, v, at); err != nil {
				return err
			}
			changes++
		}
	}
	if len(before) != 0 {
		return corrupt()
	}
	return finishCorrection(tx, o, sc, at, changes, unproved)
}

func sameValue(old, v wf.AggregateValue) bool {
	return old.Quality == v.Quality && old.SampleCount == v.SampleCount && old.Value == v.Value
}

func previous(tx *gorm.DB, o wf.Occurrence) (map[string]wf.AggregateValue, error) {
	var rows []struct{ Result []byte }
	err := tx.Raw(`SELECT DISTINCT ON (object_id) result FROM rule_aggregate_result
        WHERE tenant_id=? AND occurrence_id=? AND result_revision<=? ORDER BY object_id,result_revision DESC`,
		o.TenantID, o.ID, o.Revision).Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	before := make(map[string]wf.AggregateValue, len(rows))
	for _, row := range rows {
		var v wf.AggregateValue
		if json.Unmarshal(row.Result, &v) != nil {
			return nil, corrupt()
		}
		before[v.DeviceID] = v
	}
	if len(before) != len(scheduledDevices(o.ScheduleSpec)) {
		return nil, corrupt()
	}
	return before, nil
}

func (r RecomputeStep) addChange(tx *gorm.DB, o wf.Occurrence, old, v wf.AggregateValue, at time.Time) error {
	diff, err := encode(wf.Difference{
		DeviceID: v.DeviceID, Previous: old.Value, Current: v.Value, PreviousCount: old.SampleCount,
		CurrentCount:    v.SampleCount,
		PreviousQuality: old.Quality, CurrentQuality: v.Quality, Revision: o.Revision + 1,
	})
	if err != nil {
		return err
	}
	return r.Store.saveValue(tx, o, v, o.Revision+1, diff, at)
}

func finishCorrection(tx *gorm.DB, o wf.Occurrence, sc lro.StepContext, at time.Time, changes, unknown int) error {
	if changes > 0 {
		err := one(tx.Exec(`UPDATE rule_occurrence SET revision=revision+1,updated_at=?
            WHERE tenant_id=? AND id=? AND revision=?`, at, o.TenantID, o.ID, o.Revision))
		if err != nil {
			return err
		}
		o.Revision++
	}
	err := one(tx.Exec(`UPDATE rule_aggregate_read SET status='COMPLETE',revision=?,updated_at=?
        WHERE tenant_id=? AND id=? AND task_id=? AND status='READING'`, o.Revision, at, o.TenantID, o.ReadID, o.TaskID))
	if err != nil {
		return err
	}
	result, err := encode(map[string]any{
		"compared": len(scheduledDevices(o.ScheduleSpec)), "difference_count": changes, "unknown": unknown,
		"result_revision": o.Revision, "occurrence_id": o.ID, "task_id": o.TaskID,
	})
	if err != nil {
		return err
	}
	return sc.Succeed(result)
}
