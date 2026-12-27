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
