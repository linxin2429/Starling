package pg

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// PlanStore 只允许操作已获准的 guard 和精确回收范围，不接收原始管理命令或过滤器。
type PlanStore interface {
	AdvanceGuard(context.Context, proof.Guard, int64) (proof.Guard, error)
	MaintenanceCost(int) (int, int)
	HasClosed(context.Context, proof.Guard, int64, int64) (bool, error)
	Purge(context.Context, proof.Guard, int64, int64) (uint64, error)
}

// Retirement 描述一次已核实的维护操作，供边界记录不含载荷的结构化审计。
type Retirement struct {
	Action, Filter string
	Guard          proof.Guard
	First, Last    int64
	Count          uint64
	Lease          int64
}

// Retirer 由取样租约持有者单线程运行，按原分区轮转。每秒最多 32 次管理操作、每分区最多 10 次。
type Retirer struct {
	Journal  *Journal
	Store    PlanStore
	Recovery *proof.GuardRecovery
	Audit    func(context.Context, Retirement)
	next     int
	last     time.Time
}

type gcRow struct {
	GuardSeq, RetiredThrough, Intent, BlockSize, TargetSeq, PurgedThrough int64
	PurgeUntil, SweepThrough                                              int64
	CheckpointID                                                          uuid.UUID
	UplinkSeq, RetrySeq                                                   int64
	DBNow, PendingSince, UpdatedAt                                        time.Time
}

func (r *Retirer) advance(ctx context.Context, g proof.Guard, intent, lease int64) error {
	event := Retirement{Action: "intent", Guard: g, First: g.RetiredThrough + 1, Last: intent, Lease: lease}
	r.Audit(ctx, event)
	updated, err := r.Store.AdvanceGuard(ctx, g, intent)
	if err != nil {
		return err
	}
	if err := r.Journal.closed(ctx, lease, g, updated, intent); err != nil {
		return err
	}
	event.Action, event.Guard = "closed", updated
	r.Audit(ctx, event)
	return nil
}

func (j *Journal) closed(ctx context.Context, lease int64, g, next proof.Guard, intent int64) error {
	if next.Epoch != j.Epoch.String() || next.Epoch != g.Epoch || next.Partition != g.Partition ||
		next.GuardSeq <= g.GuardSeq || next.BlockSize != g.BlockSize || next.RetiredThrough != intent ||
		intent <= g.RetiredThrough {
		return coverage.ErrIdentity
	}
	return j.leased(ctx, lease, func(tx *gorm.DB) error {
		const update = `UPDATE ingest_plan_gc SET guard_seq=?,retired_through=?,intent=NULL,
 pending_since=CASE WHEN target_seq>? THEN clock_timestamp() END,
 checked_at=clock_timestamp(),updated_at=now()
 WHERE source_epoch=? AND source_partition=? AND guard_seq=? AND retired_through=?
 AND lease_version=? AND intent=? AND target_seq>=?`
		return one(tx.Exec(update, next.GuardSeq, intent, intent, j.Epoch, g.Partition, g.GuardSeq,
			g.RetiredThrough, lease, intent, intent))
	})
}

func (j *Journal) readGC(ctx context.Context, lease int64, p int, a *allowance) (gcRow, error) {
	var row gcRow
	err := j.leased(db.WithTenant(ctx, audit.PlatformTenantID), lease, func(tx *gorm.DB) error {
		if err := lockReplay(tx, j.Epoch, p); err != nil {
			return err
		}
		const query = `SELECT clock_timestamp() AS db_now,guard_seq,retired_through,intent,block_size,target_seq,
 purged_through,purge_until,sweep_through,checkpoint_id,uplink_seq,retry_seq,pending_since,updated_at
 FROM ingest_plan_gc
 WHERE source_epoch=? AND source_partition=? FOR UPDATE`
		if err := one(tx.Raw(query, j.Epoch, p).Scan(&row)); err != nil {
			return err
		}
		if row.Intent != 0 || row.PurgeUntil != 0 {
			if err := j.recheckGC(tx, &row, p); err != nil {
				return err
			}
		} else if err := j.propose(tx, &row, lease, p); err != nil {
			return err
		}
		return j.reserve(tx, p, a, &row)
	})
	return row, err
}

// 接管未决 guard 或精确清理之前，校验的仍是当初记录的那一个截点。
func (j *Journal) recheckGC(tx *gorm.DB, row *gcRow, p int) error {
	const query = `SELECT ` + checkpointProof + ` FROM ingest_checkpoint c WHERE c.source_epoch=?
 AND c.id=? AND c.state IN ('events','ready') AND c.uplink[?]=? AND c.retry_seq=?`
	var proven bool
	res := tx.Raw(query, j.Epoch, row.CheckpointID, p+1, row.UplinkSeq, row.RetrySeq).Scan(&proven)
	if res.Error != nil {
		return res.Error
	}
	if !proven || row.TargetSeq != row.UplinkSeq || row.Intent > row.UplinkSeq {
		return coverage.ErrIdentity
	}
	limit, err := j.replayLimit(tx, p, row.UplinkSeq, row.RetrySeq)
	if err == nil && max(row.Intent, row.RetiredThrough) > limit {
		return coverage.ErrIdentity
	}
	return err
}

func (j *Journal) propose(tx *gorm.DB, row *gcRow, lease int64, p int) error {
	var bound struct {
		ID                  uuid.UUID
		UplinkSeq, RetrySeq int64
		Proven              bool
	}
	const selectCut = `SELECT id,uplink[?] AS uplink_seq,retry_seq,` + checkpointProof + ` AS proven
 FROM ingest_checkpoint c WHERE source_epoch=? AND state IN ('events','ready') ORDER BY cut_at DESC LIMIT 1`
	res := tx.Raw(selectCut, p+1, j.Epoch).Scan(&bound)
	if res.Error != nil || res.RowsAffected == 0 {
		return res.Error
	}
	if !bound.Proven || bound.UplinkSeq < row.TargetSeq {
		return coverage.ErrIdentity
	}
	limit, err := j.replayLimit(tx, p, bound.UplinkSeq, bound.RetrySeq)
	if err != nil || limit <= row.RetiredThrough {
		return err
	}
	now := row.DBNow
	if row.PendingSince.IsZero() {
		row.PendingSince = now
	}
	through := limit / row.BlockSize * row.BlockSize
	if through <= row.RetiredThrough {
		through = 0
		if now.Sub(row.PendingSince) >= 10*time.Minute && row.PurgedThrough == row.RetiredThrough {
			through = limit
		}
		if through == 0 && row.TargetSeq == bound.UplinkSeq {
			return nil
		}
	}
	// 不覆盖仍未决的意图。后续只有当前调用在该事务成功后方可尝试条件写。
	const save = `UPDATE ingest_plan_gc SET target_seq=?,intent=NULLIF(?,0),pending_since=?,
 checkpoint_id=?,uplink_seq=?,retry_seq=?,lease_version=?,updated_at=now()
 WHERE source_epoch=? AND source_partition=? AND guard_seq=? AND intent IS NULL`
	if err := one(tx.Exec(save, bound.UplinkSeq, through, row.PendingSince, bound.ID, bound.UplinkSeq,
		bound.RetrySeq, lease, j.Epoch, p, row.GuardSeq)); err != nil {
		return err
	}
	row.TargetSeq, row.Intent = bound.UplinkSeq, through
	row.UpdatedAt = time.Time{}
	return nil
}

func (r *Retirer) recoverGuard(ctx context.Context, lease int64, g proof.Guard, row *gcRow) error {
	recovery := r.Recovery
	if recovery == nil || g.Partition >= len(recovery.Guards) || recovery.CapturedAt.Before(row.UpdatedAt) {
		return errors.New("保护写入未决，须核实原意图与控制流")
	}
	observed := recovery.Guards[g.Partition]
	if observed != g && (observed.GuardSeq <= g.GuardSeq || observed.RetiredThrough != row.Intent) {
		return coverage.ErrIdentity
	}
	j := r.Journal
	err := j.leased(ctx, lease, func(tx *gorm.DB) error {
		const rebind = `UPDATE ingest_plan_gc SET lease_version=?,updated_at=now()
 WHERE source_epoch=? AND source_partition=? AND intent=? AND guard_seq=? AND updated_at=?`
		return one(tx.Exec(rebind, lease, j.Epoch, g.Partition, row.Intent, g.GuardSeq, row.UpdatedAt))
	})
	if err != nil {
		return err
	}
	if observed == g {
		return r.advance(ctx, g, row.Intent, lease)
	}
	if err := j.closed(ctx, lease, g, observed, row.Intent); err != nil {
		return err
	}
	r.Audit(ctx, Retirement{
		Action: "reconciled", Guard: observed,
		First: g.RetiredThrough + 1, Last: row.Intent, Lease: lease,
	})
	return nil
}

func nextRange(after, through, block int64) (int64, int64) {
	end := through / block * block
	if end > after {
		first := after/block*block + 1
		return first, (first - 1) + block
	}
	return after + 1, after + 1
}

func (r *Retirer) purge(ctx context.Context, g proof.Guard, cursor, lease int64) error {
	first, last := nextRange(cursor, g.RetiredThrough, g.BlockSize)
	filter, err := proof.PurgeFilter(g, first, last)
	if err != nil {
		return err
	}
	if err := r.Journal.beginPurge(ctx, lease, g, cursor, last); err != nil {
		return err
	}
	event := Retirement{Action: "purge", Filter: filter, Guard: g, First: first, Last: last, Lease: lease}
	r.Audit(ctx, event)
	n, err := r.Store.Purge(ctx, g, first, last)
	if err != nil {
		return err
	}
	if n > math.MaxInt64 {
		return coverage.ErrEvidence
	}
	count := int64(n)
	j := r.Journal
	err = j.leased(ctx, lease, func(tx *gorm.DB) error {
		const update = `UPDATE ingest_plan_gc SET purged_through=?,purge_until=NULL,purged_count=purged_count+?,
 checked_at=clock_timestamp(),updated_at=now(),lease_version=?
 WHERE source_epoch=? AND source_partition=? AND guard_seq=? AND purged_through=?
 AND purge_until=? AND intent IS NULL`
		return one(tx.Exec(update, last, count, lease, j.Epoch, g.Partition, g.GuardSeq, cursor, last))
	})
	if err != nil {
		return err
	}
	event.Action, event.Count = "purged", n
	r.Audit(ctx, event)
	return nil
}

// 固定本次过滤范围。条件清理已送出但结果不明时，禁止用更高的关闭意图覆盖这次操作。
func (j *Journal) beginPurge(ctx context.Context, lease int64, g proof.Guard, cursor, last int64) error {
	return j.leased(ctx, lease, func(tx *gorm.DB) error {
		const update = `UPDATE ingest_plan_gc SET purge_until=?,lease_version=?,updated_at=now()
        WHERE source_epoch=? AND source_partition=? AND guard_seq=? AND purged_through=?
        AND retired_through>=? AND intent IS NULL AND (purge_until IS NULL OR purge_until=?)`
		return one(tx.Exec(update, last, lease, j.Epoch, g.Partition, g.GuardSeq, cursor, last, last))
	})
}

func (r *Retirer) sweep(ctx context.Context, g proof.Guard, cursor, lease int64) (int, error) {
	if g.RetiredThrough == 0 {
		return 0, nil
	}
	from := cursor
	if from >= g.RetiredThrough {
		from = 0
	}
	first, last := nextRange(from, g.RetiredThrough, g.BlockSize)
	found, err := r.Store.HasClosed(ctx, g, first, last)
	if err != nil {
		return 1, err
	}
	j := r.Journal
	if !found {
		return 1, j.advanceSweep(ctx, lease, g, cursor, last, 0)
	}
	filter, err := proof.PurgeFilter(g, first, last)
	if err != nil {
		return 1, err
	}
	// 此处已经清至当前关闭边界。和常规清理共用未决上界，结果不明时禁止新增关闭意图。
	if err := j.beginPurge(ctx, lease, g, g.RetiredThrough, last); err != nil {
		return 1, err
	}
	event := Retirement{Action: "orphan_intent", Filter: filter, Guard: g, First: first, Last: last, Lease: lease}
	r.Audit(ctx, event)
	purged, err := r.Store.Purge(ctx, g, first, last)
	if err != nil {
		return 2, err
	}
	event.Action, event.Count = "orphan", purged
	r.Audit(ctx, event)
	if purged > math.MaxInt64 {
		return 2, coverage.ErrEvidence
	}
	return 2, j.advanceSweep(ctx, lease, g, cursor, last, int64(purged))
}

func (j *Journal) advanceSweep(ctx context.Context, lease int64, g proof.Guard, cursor, last, count int64) error {
	return j.leased(ctx, lease, func(tx *gorm.DB) error {
		const update = `UPDATE ingest_plan_gc SET sweep_through=?,lease_version=?,purge_until=NULL,
        purged_count=purged_count+?,checked_at=clock_timestamp(),updated_at=now()
        WHERE source_epoch=? AND source_partition=? AND guard_seq=? AND sweep_through=?
        AND purged_through=? AND intent IS NULL AND (purge_until IS NULL OR purge_until=?)`
		return one(tx.Exec(update, last, lease, count, j.Epoch, g.Partition,
			g.GuardSeq, cursor, g.RetiredThrough, last))
	})
}

func (r *Retirer) step(ctx context.Context, lease int64, p, budget int) (int, bool, error) {
	j := r.Journal
	guard, plan := r.Store.MaintenanceCost(p)
	a := allowance{guard: guard, plan: plan, remaining: budget}
	row, err := j.readGC(ctx, lease, p, &a)
	if errors.Is(err, errBudget) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	g := proof.Guard{
		Epoch: j.Epoch.String(), Partition: p, BlockSize: row.BlockSize,
		GuardSeq: row.GuardSeq, RetiredThrough: row.RetiredThrough,
	}
	switch {
	case row.Intent != 0:
		if !row.UpdatedAt.IsZero() {
			return a.used, false, r.recoverGuard(ctx, lease, g, &row)
		}
		return a.used, true, r.advance(ctx, g, row.Intent, lease)
	case row.PurgedThrough < row.RetiredThrough:
		return a.used, true, r.purge(ctx, g, row.PurgedThrough, lease)
	case a.used > 0:
		_, err := r.sweep(ctx, g, row.SweepThrough, lease)
		return a.used, false, err
	default:
		return 0, false, nil
	}
}

// RunOnce 只在成功核实全链配置的一轮之后执行。单分区失败保留其意图，不允许推进到另一目标。
func (r *Retirer) RunOnce(ctx context.Context, lease int64) error {
	now := r.Journal.Clock.Now()
	if now.Sub(r.last) < time.Second {
		return nil
	}
	r.last = now
	var failed []error
	total := 32
	for range r.Journal.Partitions {
		p := r.next
		r.next = (r.next + 1) % r.Journal.Partitions
		for budget := 10; budget > 0 && total > 0; {
			n, again, err := r.step(ctx, lease, p, min(total, budget))
			budget -= n
			total -= n
			if err != nil {
				if errors.Is(err, errLease) || ctx.Err() != nil {
					return err
				}
				failed = append(failed, fmt.Errorf("计划分区 %d: %w", p, err))
				break
			}
			if !again {
				break
			}
		}
		if total == 0 {
			break
		}
	}
	return errors.Join(failed...)
}
