package purge

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/pkg/principal"
)

func validJobIDs(id, tenant uuid.UUID) bool {
	return id.Version() == 7 && tenant != uuid.Nil && tenant.String() != audit.PlatformTenantID
}

func (p *Participant) decodeReminder(m *mq.Message) (Job, error) {
	for _, r := range p.routes() {
		if m.Subject != r.subject() {
			continue
		}
		var body commonv1.PurgeRequestedPayload
		eventType := r.owner + "." + r.entity + ".purge_requested"
		ev, err := broadcast.DecodeDomainEvent(m, "iot."+eventType+".v1", &body)
		if err != nil {
			return Job{}, err
		}
		if ev.GetType() != eventType || ev.GetSource() != r.owner || ev.GetId() != m.ID() {
			return Job{}, errors.New("purge: 事件头与领域事件不符")
		}
		id, err := uuid.Parse(body.GetPurgeId())
		if err != nil || !validJobIDs(id, m.Tenant()) || body.GetAttempt() < 1 || body.GetScope() != r.scope ||
			m.Source() != "/iot/"+r.owner || ev.GetAggregateType() != "purge" || ev.GetAggregateVersion() != 0 ||
			ev.GetAggregateId() != body.GetPurgeId() {
			return Job{}, errors.New("purge: 事件来源、清理编号或范围不符")
		}
		return Job{ID: id, TenantID: m.Tenant(), Scope: r.scope}, nil
	}
	return Job{}, errors.New("purge: 未订阅的清理主题")
}

// Handle 是 mq.Handler。只有回源核实且本地任务提交成功后才确认有效提醒。
func (p *Participant) Handle(ctx context.Context, d *mq.Delivery) error {
	j, err := p.decodeReminder(&d.Message)
	if err != nil {
		p.unverified.WithLabelValues("malformed").Inc()
		return mq.Permanent(err)
	}
	return p.Request(ctx, j.Scope, j.TenantID, j.ID)
}

func (p *Participant) ownerCtx(ctx context.Context, j Job) (context.Context, context.CancelFunc) {
	ctx = principal.WithPrincipal(db.WithTenant(ctx, j.TenantID.String()), &principal.Principal{
		Type: principal.TypeService, ID: p.cfg.Manifest.Service, TenantID: j.TenantID.String(),
	})
	return context.WithTimeout(ctx, 5*time.Second)
}

var errScopeMismatch = errors.New("purge: 回源核实范围不符")

func (p *Participant) resolve(ctx context.Context, j Job) (Job, commonv1.ResolvePurgeResponse_State, error) {
	ctx, cancel := p.ownerCtx(ctx, j)
	defer cancel()
	resp, err := p.cfg.Owners[j.Scope].ResolvePurge(ctx, &commonv1.ResolvePurgeRequest{
		PurgeId: j.ID.String(), TenantId: j.TenantID.String(),
	})
	if err != nil {
		return Job{}, 0, err
	}
	if resp.GetScope() != j.Scope {
		return Job{}, 0, errScopeMismatch
	}
	if err := protovalidate.Validate(resp); err != nil {
		return Job{}, 0, fmt.Errorf("purge: 核实响应无效: %w", err)
	}
	out := Job{
		ID: j.ID, TenantID: j.TenantID, Scope: j.Scope, Round: resp.GetRound(),
		RequestedAt: resp.GetRequestTime().AsTime(), ProductKey: resp.GetProductKey(),
	}
	if resp.GetProductId() != "" {
		out.ProductID, err = uuid.Parse(resp.GetProductId())
		if err != nil || out.ProductID == uuid.Nil {
			return Job{}, 0, errors.New("purge: 无效的产品编号")
		}
	}
	for _, value := range resp.GetDeviceIds() {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil {
			return Job{}, 0, errors.New("purge: 无效的设备编号")
		}
		out.DeviceIDs = append(out.DeviceIDs, id)
	}
	return out, resp.GetState(), nil
}

// Request 供本地编排器和事件处理器共用；不接受外部提供的设备清单或产品标识。
func (p *Participant) Request(ctx context.Context, scope commonv1.PurgeScope, tenant, id uuid.UUID) error {
	if !validJobIDs(id, tenant) || p.cfg.Owners[scope] == nil {
		return errors.New("purge: 清理目标非法")
	}
	j, state, err := p.resolve(ctx, Job{ID: id, TenantID: tenant, Scope: scope})
	switch {
	case errorx.IsReason(err, errorx.ReasonPurgeNotFound):
		p.unverified.WithLabelValues("not_found").Inc()
		return nil
	case errors.Is(err, errScopeMismatch):
		p.unverified.WithLabelValues("scope_mismatch").Inc()
		return nil
	case err != nil:
		return err
	case state != commonv1.ResolvePurgeResponse_STATE_RUNNING:
		return nil
	}
	return p.inApp(ctx, tenant, func(ctx context.Context) error {
		if err := lockJobTenant(p.cfg.App.Conn(ctx), tenant); err != nil {
			return err
		}
		if !isTenantJob(j) {
			if yes, err := p.TenantPurging(ctx, tenant); yes || err != nil {
				return err
			}
		}
		old, err := p.read(ctx, "WHERE id=? AND tenant_id=? FOR UPDATE", id, tenant)
		if err != nil {
			return err
		}
		if old == nil {
			return p.insert(ctx, j)
		}
		return p.refresh(ctx, old, j)
	})
}

func isTenantJob(j Job) bool { return j.Scope == commonv1.PurgeScope_PURGE_SCOPE_TENANT }

func sameJob(a, b Job) bool {
	return a.ID == b.ID && a.TenantID == b.TenantID && a.Scope == b.Scope &&
		a.ProductID == b.ProductID && a.ProductKey == b.ProductKey && slices.Equal(a.DeviceIDs, b.DeviceIDs)
}

func (p *Participant) refresh(ctx context.Context, j *participantJob, resolved Job) error {
	if !sameJob(j.Job, resolved) {
		return errors.New("purge: 既有清理任务的范围发生变化")
	}
	now := p.cfg.Clock.Now()
	switch {
	case j.Progress.Open != nil:
		// 唤醒执行器结清，旧许可绝不能随轮次更新一起被抹去。
		if j.Round == resolved.Round {
			return nil
		}
	case j.Round < resolved.Round:
		j.reset(resolved.Round, false)
	case j.State == "done":
		j.State, j.CompletedAt = "cleared", nil
		j.ClearedAt = new(time.Time{})
	case !j.Progress.Waiting:
		return nil
	}
	j.NextAttemptAt = now
	return p.save(ctx, j)
}

// setRound 是改变本地轮次的唯一入口。编排方回到较早轮次时保留原轮次作为不可信上界，
// 之后再走到旧轮号，已丢失的删除历史不能证明零删除。
func (j *participantJob) setRound(round int32) {
	if j.Round > round {
		j.Progress.UntrustedThrough = max(j.Progress.UntrustedThrough, j.Round)
	}
	j.Round = round
}

func (j *participantJob) reset(round int32, waiting bool) {
	if j.Round == round && j.State == "cleared" {
		// 编排方恢复到较早阶段也不能解冻。允许回执时重新核零。
		j.Progress.Waiting = waiting
		j.ClearedAt = new(time.Time{})
		return
	}
	same := j.Round == round
	j.setRound(round)
	progress := jobProgress{
		Markers: j.Progress.Markers, UntrustedThrough: j.Progress.UntrustedThrough,
		Started: new(false), Waiting: waiting,
	}
	if round <= progress.UntrustedThrough {
		progress.Started = new(true)
	} else if same {
		progress.Started = j.Progress.Started
	}
	j.Progress = progress
	j.Pass, j.Step, j.State, j.Cursor = 1, "start", "running", nil
	j.Attempts, j.BlockedReason = 0, ""
	j.ReportedAt, j.ClearedAt, j.CompletedAt = nil, nil, nil
}
