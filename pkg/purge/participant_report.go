package purge

import (
	"context"
	"errors"
	"fmt"
	"time"

	"buf.build/go/protovalidate"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/errorx"
)

func (p *Participant) verify(ctx context.Context, j *participantJob) ([]*commonv1.PurgeItem, bool, error) {
	items, err := p.retained(j.Job)
	if err != nil {
		return nil, false, err
	}
	for _, s := range p.steps(j.Job) {
		item, err := s.Verify(ctx, j.Job)
		if err != nil {
			return nil, false, err
		}
		if item.GetStore() != s.Store || item.GetObject() != s.Object {
			return nil, false, fmt.Errorf("purge: 步骤 %s 回执与清单不符", s.Name)
		}
		if item.GetRemainingCount() != 0 && item.GetDisposition() == commonv1.PurgeItem_DISPOSITION_DELETED {
			return nil, false, nil
		}
		item.DeletedCount = j.Progress.Counts[s.Name]
		items = append(items, item)
	}
	return items, true, nil
}

func (p *Participant) freeze(ctx context.Context, j *participantJob) error {
	if j.Progress.Open != nil || j.State != "running" {
		return errJobChanged
	}
	items, empty, err := p.verify(ctx, j)
	if err != nil {
		return p.fail(ctx, j, err)
	}
	if !empty {
		j.Step, j.Cursor = "start", nil
		j.Pass++
		if j.Pass > 5 {
			return p.block(ctx, j, "RESIDUE_REMAINS")
		}
		return p.deferJob(ctx, j, p.cfg.BatchInterval)
	}
	j.Progress.Items = items
	j.Progress.Verified = isTenantJob(j.Job) && p.cfg.Manifest.Service != "iam" && j.Progress.Started != nil &&
		!*j.Progress.Started && len(j.Progress.Counts) == 0
	j.State, j.ClearedAt, j.BlockedReason = "cleared", new(p.cfg.Clock.Now()), ""
	if err := protovalidate.Validate(j.receipt(commonv1.ReportPurgeRequest_STATE_COMPLETED)); err != nil {
		return fmt.Errorf("purge: 清单回执无效: %w", err)
	}
	if err := p.persist(ctx, j); err != nil {
		return err
	}
	return p.complete(ctx, j)
}

func (p *Participant) complete(ctx context.Context, j *participantJob) error {
	if j.State != "cleared" || j.Progress.Open != nil || j.ClearedAt == nil {
		return errJobChanged
	}
	if p.cfg.Clock.Since(*j.ClearedAt) >= 10*time.Minute {
		_, empty, err := p.verify(ctx, j)
		if err != nil {
			return p.fail(ctx, j, err)
		}
		if !empty {
			return p.block(ctx, j, "RESIDUE_REMAINS")
		}
		j.ClearedAt = new(p.cfg.Clock.Now())
	}
	return p.report(ctx, j, commonv1.ReportPurgeRequest_STATE_COMPLETED)
}

func (j *participantJob) receipt(state commonv1.ReportPurgeRequest_State) *commonv1.ReportPurgeRequest {
	req := &commonv1.ReportPurgeRequest{
		PurgeId: j.ID.String(), TenantId: j.TenantID.String(), Round: j.Round, State: state,
	}
	switch state {
	case commonv1.ReportPurgeRequest_STATE_BLOCKED:
		req.ErrorReason = j.BlockedReason
	case commonv1.ReportPurgeRequest_STATE_COMPLETED:
		req.Items, req.ZeroDeletionVerified = j.Progress.Items, j.Progress.Verified
	default:
	}
	return req
}

func (p *Participant) report(ctx context.Context, j *participantJob, state commonv1.ReportPurgeRequest_State) error {
	if _, err := p.cfg.FencingToken(ctx); err != nil {
		return err
	}
	req := j.receipt(state)
	rpcCtx, cancel := p.ownerCtx(ctx, j.Job)
	_, err := p.cfg.Owners[j.Scope].ReportPurge(rpcCtx, req)
	cancel()
	switch {
	case errorx.IsReason(err, errorx.ReasonPurgeNotFound) && j.Progress.Open == nil:
		return errors.Join(errJobChanged, p.forget(ctx, j))
	case errorx.IsReason(err, errorx.ReasonPurgeRoundMismatch):
		// 立即让出执行权，下轮从主库重新核实，绝不使用回执错误里的轮次继续。
		return errors.Join(errJobChanged, p.deferJob(ctx, j, 0))
	case err != nil:
		return errors.Join(err, p.deferJob(ctx, j, p.cfg.PollInterval))
	}
	j.ReportedAt = new(p.cfg.Clock.Now())
	if state != commonv1.ReportPurgeRequest_STATE_COMPLETED {
		return p.persist(ctx, j)
	}
	j.State, j.CompletedAt, j.BlockedReason = "done", j.ReportedAt, ""
	return p.inApp(ctx, j.TenantID, func(ctx context.Context) error {
		audited := j.Progress.Audited
		j.Progress.Audited = true
		if err := p.save(ctx, j); err != nil {
			return err
		}
		if audited {
			return nil
		}
		if p.cfg.Finish != nil {
			if err := p.cfg.Finish(ctx, []Job{j.Job}); err != nil {
				return err
			}
		}
		actor := audit.SystemActor(p.cfg.Manifest.Service)
		return p.cfg.Audit.Record(ctx, p.cfg.App.Conn(ctx), audit.Entry{
			TenantID: j.TenantID.String(), Entity: "purge", Action: "completed", Actor: &actor,
			ResourceType: p.cfg.Manifest.Service + ".iot/Purge", ResourceName: "purges/" + j.ID.String(),
			Method: "purge." + jobRoute(j.Scope).name, New: req,
		})
	})
}
