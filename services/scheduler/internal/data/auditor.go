package data

import (
	"context"
	"errors"
	"fmt"
	"math"

	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// Auditor 用应用账号把每个分片任期的起止和汇总写入平台租户的发件箱。
type Auditor struct {
	App      *db.DB
	Clock    clock.Clock
	Recorder *audit.Recorder
}

// Acquired 在开始任何跨租户访问前提交平台审计。
func (a *Auditor) Acquired(ctx context.Context, t biz.ShardTerm) error {
	return a.record(ctx, t, "acquired", &schedulerv1.ShardLeaseAuditSummary{})
}

// Released 记录正常退出、重分配、失去租约或本副本无法投递时结束的任期。
func (a *Auditor) Released(ctx context.Context, t biz.ShardTerm, reason biz.ReleaseReason, s biz.ShardStats) error {
	summary := &schedulerv1.ShardLeaseAuditSummary{
		EndTime: timestamppb.New(a.Clock.Now()), FiredCount: s.Fired, FailedCount: s.Failed, PurgedCount: s.Purged,
		CronScannedCount: s.CronScanned, RequestPurgedCount: s.RequestsPurged,
	}
	switch reason {
	case biz.Rebalanced:
		summary.ReleaseReason = schedulerv1.ShardLeaseAuditSummary_RELEASE_REASON_REBALANCED
	case biz.Shutdown:
		summary.ReleaseReason = schedulerv1.ShardLeaseAuditSummary_RELEASE_REASON_SHUTDOWN
	case biz.LeaseLost:
		summary.ReleaseReason = schedulerv1.ShardLeaseAuditSummary_RELEASE_REASON_LEASE_LOST
	case biz.DispatchUnavailable:
		summary.ReleaseReason = schedulerv1.ShardLeaseAuditSummary_RELEASE_REASON_DISPATCH_UNAVAILABLE
	default:
		return errors.New("scheduler: 未知的分片释放原因")
	}
	return a.record(ctx, t, "released", summary)
}

func (a *Auditor) record(ctx context.Context, t biz.ShardTerm, action string,
	s *schedulerv1.ShardLeaseAuditSummary,
) error {
	if t.Revision > math.MaxInt64 {
		return errors.New("scheduler: 任期 revision 超出审计字段范围")
	}
	s.Instance, s.LeaseRevision, s.StartTime = t.Instance, int64(t.Revision), timestamppb.New(t.StartedAt)
	actor := audit.SystemActor(conf.Name)
	return a.App.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(ctx context.Context) error {
		tx, ok := a.App.Tx(ctx)
		if !ok {
			return db.ErrTenantRequired
		}
		return a.Recorder.Record(ctx, tx, audit.Entry{
			TenantID: audit.PlatformTenantID, Entity: "shard", Action: action,
			ResourceType: "scheduler.iot/Shard", ResourceName: fmt.Sprintf("shards/%d", t.Shard), Actor: &actor, New: s,
		})
	})
}

// Change 在计划写事务内登记审计，只记录已变更的状态；回放请求不再次入审计。
func (a *Auditor) Change(ctx context.Context, old, current *biz.CronSchedule, disable bool, outcome biz.Outcome) error {
	tx, ok := a.App.Tx(ctx)
	if !ok {
		return db.ErrTenantRequired
	}
	tenant, ok := db.TenantFrom(ctx)
	if !ok || tenant != current.TenantID.String() || db.IsPlatform(ctx) {
		return db.ErrTenantMismatch
	}
	actor := audit.SystemActor(current.Owner)
	if current.System {
		actor = audit.SystemActor(conf.Name)
	}
	entry := audit.Entry{
		TenantID: tenant, Entity: "cron", Action: "upserted", Actor: &actor,
		ResourceType: "scheduler.iot/Cron", ResourceName: "crons/" + current.Owner + "/" + current.Name,
		New: cronAudit(current, outcome),
	}
	if disable {
		entry.Action = "disabled"
	}
	if old != nil {
		entry.Old = cronAudit(old, "")
	}
	return a.Recorder.Record(ctx, tx, entry)
}

func cronAudit(s *biz.CronSchedule, outcome biz.Outcome) *schedulerv1.CronAuditSummary {
	summary := &schedulerv1.CronAuditSummary{
		Owner: s.Owner, Key: s.Name, Revision: s.Revision, State: string(s.State), Expression: s.Expression,
		TimeZone: s.TimeZone, TzdbVersion: s.TZDBVersion, MisfirePolicy: string(s.Policy), Outcome: string(outcome),
	}
	if s.StartAt != nil {
		summary.StartTime = timestamppb.New(*s.StartAt)
	}
	return summary
}

// Inspection 在进度事务内写本轮巡检范围和核对结果，不包含任何业务载荷或请求明细。
func (a *Auditor) Inspection(ctx context.Context, r biz.InspectionReport) error {
	tid, _ := db.TenantFrom(ctx)
	tx, ok := a.App.Tx(ctx)
	if !ok || tid != audit.PlatformTenantID || db.IsPlatform(ctx) || r.Shard < 0 || r.Shard >= biz.ShardCount {
		return db.ErrTenantMismatch
	}
	actor := audit.SystemActor(conf.Name)
	return a.Recorder.Record(ctx, tx, audit.Entry{
		TenantID: tid, Entity: "cron", Action: "inspected", Actor: &actor,
		ResourceType: "scheduler.iot/Shard", ResourceName: fmt.Sprintf("shards/%d", r.Shard),
		New: &schedulerv1.CronInspectionAuditSummary{
			Shard: int32(r.Shard), LeaseRevision: r.Revision, StartTime: timestamppb.New(r.From),
			EndTime: timestamppb.New(r.Until), CheckedCount: r.Checked, OrphanCount: r.Orphans,
			Incomplete: r.Incomplete,
		},
	})
}
