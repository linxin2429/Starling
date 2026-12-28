package biz

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
)

// RepairOrder 由运维入口验证两份签名后构造。原始意图和隔离时的候选可以有不同的业务身份。
type RepairOrder struct {
	TenantID, RequestID, IssueID                                 uuid.UUID
	Inspector, Approver                                          uuid.UUID
	ApprovedAt, ExpiresAt, QuarantinedAt                         time.Time
	CandidateDigest, WireDigest, ApprovalDigest, IsolationDigest [32]byte
	OriginalInternal, OriginalExternal                           bool
	Intent                                                       Intent
}

// RepairResult 仅说明接管候选是否已恢复，不代表通知已经派发。
type RepairResult string

const (
	// RepairChecked 表示校验通过，未写入。
	RepairChecked RepairResult = "checked"
	// RepairApplied 表示候选已回到待核验状态。
	RepairApplied RepairResult = "applied"
	// RepairRecorded 表示相同审批已完成，无需重复处理。
	RepairRecorded RepairResult = "already_recorded"
)

// RepairLedger 要求在同一租户事务内复核隔离证据、恢复原待办并追加审计。
type RepairLedger interface {
	RepairRecorded(ctx context.Context, order *RepairOrder) (bool, error)
	RestoreIntake(ctx context.Context, order *RepairOrder, apply bool, valid func() bool) (RepairResult, error)
}

// Repairer 只供独立运维进程使用。恢复入口不持有消息总线或外发客户端。
type Repairer struct {
	Ledger    RepairLedger
	Authority Authority
	Clock     clock.Clock
	Gate      rollout.Gate
}

func (o *RepairOrder) current(now time.Time) bool {
	return !o.ApprovedAt.After(now) && now.Before(o.ExpiresAt) &&
		o.ExpiresAt.Sub(o.ApprovedAt) <= 15*time.Minute &&
		!o.Intent.OccurredAt.After(o.ApprovedAt) && !o.QuarantinedAt.After(o.ApprovedAt) &&
		now.Before(o.Intent.ExpiresAt)
}

func (o *RepairOrder) grants() ([]Grant, error) {
	perms := []string{"notify:notification:read", "notify:route:publish", "notify:route:use"}
	switch o.Intent.Source {
	case SourceAlarm:
		perms = append(perms, "alarm:alarm:read", "alarm:security:read")
	case SourceRule:
		perms = append(perms, "rule:rule:read")
	default:
		return nil, ErrDenied
	}
	return []Grant{management(o.Inspector, perms...), management(o.Approver, perms...)}, nil
}

func (r Repairer) authorizeRepair(ctx context.Context, o *RepairOrder, c *checks) error {
	grants, err := o.grants()
	if err != nil {
		return err
	}
	got, err := r.Authority.Check(ctx, o.TenantID, grants)
	if err != nil {
		return err
	}
	if len(got) != 2 || len(c.leases) == 0 || !c.canDispatch() ||
		got[0].UserID != o.Inspector || got[1].UserID != o.Approver {
		return ErrDenied
	}
	for _, grant := range got {
		if grant.Scope != principal.ScopeAll ||
			grant.TenantEpoch <= 0 || grant.PrincipalEpoch <= 0 || grant.GrantEpoch <= 0 {
			return ErrDenied
		}
	}
	return nil
}

func (r Repairer) eligible(o *RepairOrder) bool {
	return o != nil && o.Inspector != o.Approver && o.OriginalInternal &&
		r.Gate.Internal(o.TenantID) && o.current(r.Clock.Now())
}

// Run 两名登记人员必须同时具备所属租户的全量权限。回源和 IAM 均在取得数据库锁前完成。
// 已成功工单只返回已登记标记，绝不因再次执行而重新打开后续隔离或已经完成的任务。
func (r Repairer) Run(ctx context.Context, o *RepairOrder, apply bool) (RepairResult, error) {
	if !r.eligible(o) {
		return "", ErrDenied
	}
	ctx, c := beginChecks(ctx)
	if err := r.authorizeRepair(ctx, o, c); err != nil {
		return "", err
	}
	done, err := r.Ledger.RepairRecorded(ctx, o)
	if err != nil {
		return "", err
	}
	if done {
		return RepairRecorded, nil
	}
	proof, err := r.Authority.Source(ctx, o.TenantID, &o.Intent)
	if err != nil {
		return "", err
	}
	if !proof.Authorized || proof.OriginalMID != o.Intent.MID.String() {
		return "", ErrDenied
	}
	valid := func() bool {
		now := r.Clock.Now()
		return ctx.Err() == nil && o.current(now) && now.Before(proof.Until) && c.canDispatch()
	}
	if !valid() {
		return "", ErrDenied
	}
	order := *o
	order.Intent.ExternalDenied = !o.OriginalExternal || !r.Gate.External(o.TenantID)
	return r.Ledger.RestoreIntake(ctx, &order, apply, valid)
}
