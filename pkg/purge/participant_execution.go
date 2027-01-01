package purge

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/log"
)

// Run 在选主回调内启动两个独立执行槽，返回前等待两个槽都退出。
func (p *Participant) Run(ctx context.Context) error {
	group, ctx := errgroup.WithContext(ctx)
	for _, tenant := range []bool{true, false} {
		group.Go(func() error {
			t := p.cfg.Clock.NewTicker(p.cfg.PollInterval)
			defer t.Stop()
			for {
				if err := p.poll(ctx, tenant); err != nil && !errors.Is(err, errJobChanged) && ctx.Err() == nil {
					log.From(ctx).ErrorContext(ctx, "清理参与方轮询失败", log.Err(err))
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-t.C():
				}
			}
		})
	}
	return group.Wait()
}

func (p *Participant) poll(ctx context.Context, tenant bool) error {
	if _, err := p.cfg.FencingToken(ctx); err != nil {
		return err
	}
	if tenant {
		if err := p.expireJobs(ctx); err != nil {
			return err
		}
	}
	// 无任务时休眠，有积压则单次最多处理一批任务。长任务遇到等待条件即让出槽位。
	for range p.cfg.BatchRows {
		j, err := p.nextJob(ctx, tenant)
		if err != nil || j == nil {
			return err
		}
		if err := p.execute(ctx, j); err != nil {
			return err
		}
	}
	return nil
}

func (p *Participant) nextJob(ctx context.Context, tenant bool) (*participantJob, error) {
	var j *participantJob
	err := p.cfg.App.InTx(ctx, func(ctx context.Context) error {
		var err error
		j, err = p.read(ctx, `WHERE state<>'done' AND (scope='tenant')=? AND next_attempt_at<=?
			ORDER BY next_attempt_at,id LIMIT 1`, tenant, p.cfg.Clock.Now())
		return err
	}, db.TenantOptional(), db.ReadOnly())
	return j, err
}

func (p *Participant) execute(ctx context.Context, j *participantJob) error {
	if _, err := p.cfg.FencingToken(ctx); err != nil {
		return err
	}
	ctx = db.WithTenant(ctx, j.TenantID.String())
	if !isTenantJob(j.Job) {
		covered, err := p.TenantPurging(ctx, j.TenantID)
		if err != nil {
			return err
		}
		if covered {
			return p.deferJob(ctx, j, time.Hour)
		}
	}
	// 即使编排方忘记本轮，也必须先结清原许可。
	drained, err := p.drain(ctx, j)
	if err != nil {
		return p.fail(ctx, j, err)
	}
	if !drained {
		return p.block(ctx, j, "DELETE_NOT_DRAINED")
	}
	resolved, state, err := p.resolve(ctx, j.Job)
	if errorx.IsReason(err, errorx.ReasonPurgeNotFound) {
		return p.forget(ctx, j)
	}
	if err != nil {
		return errors.Join(err, p.deferJob(ctx, j, p.cfg.PollInterval))
	}
	if !sameJob(j.Job, resolved) {
		return errors.New("purge: 回源目标与本地不一致")
	}
	j.RequestedAt = resolved.RequestedAt
	return p.resume(ctx, j, resolved.Round, state)
}

func (p *Participant) resume(ctx context.Context, j *participantJob, round int32,
	state commonv1.ResolvePurgeResponse_State,
) error {
	if state == commonv1.ResolvePurgeResponse_STATE_COMPLETED && j.State == "cleared" && j.Round != round {
		// 选择性重开复制过本服务的完成回执。编排方不会等本服务再次删除，故只能重核。
		j.setRound(round)
		j.Progress.Verified = false
		j.ClearedAt = new(time.Time{})
		return p.complete(ctx, j)
	}
	if state == commonv1.ResolvePurgeResponse_STATE_WAITING {
		j.reset(round, true)
		return p.deferJob(ctx, j, time.Hour)
	}
	if round != j.Round || j.Progress.Waiting {
		j.reset(round, false)
		if err := p.persist(ctx, j); err != nil {
			return err
		}
	}
	return p.advance(ctx, j)
}

func (p *Participant) advance(ctx context.Context, j *participantJob) error {
	if j.State == "cleared" {
		return p.complete(ctx, j)
	}
	if isTenantJob(j.Job) {
		empty, err := p.removeCovered(ctx, j)
		if errors.Is(err, errCoveredPending) {
			return p.deferJob(ctx, j, p.cfg.BatchInterval)
		}
		if err != nil {
			return p.fail(ctx, j, err)
		}
		if !empty {
			return p.block(ctx, j, "DELETE_NOT_DRAINED")
		}
	}
	if j.Step == "verify" {
		return p.freeze(ctx, j)
	}
	return p.walk(ctx, j)
}

func (p *Participant) deferJob(ctx context.Context, j *participantJob, d time.Duration) error {
	j.NextAttemptAt = p.cfg.Clock.Now().Add(d)
	return p.persist(ctx, j)
}

func (p *Participant) walk(ctx context.Context, j *participantJob) error {
	steps := p.steps(j.Job)
	idx := slices.IndexFunc(steps, func(s ParticipantStep) bool { return s.Name == j.Step })
	if idx < 0 {
		idx = 0
		j.Cursor = nil
	}
	j.State = "running"
	for i := idx; i < len(steps); i++ {
		j.Step = steps[i].Name
		if done, err := p.runStep(ctx, j, steps[i]); err != nil || !done {
			return err
		}
		j.Cursor, j.Attempts, j.BlockedReason = nil, 0, ""
	}
	j.Step = "verify"
	return p.freeze(ctx, j)
}

func (p *Participant) runStep(ctx context.Context, j *participantJob, step ParticipantStep) (bool, error) {
	if j.Progress.Markers[step.Name] {
		return true, nil
	}
	for {
		if _, err := p.cfg.FencingToken(ctx); err != nil {
			return false, err
		}
		if err := p.heartbeat(ctx, j); err != nil {
			return false, err
		}
		work, err := step.Probe(ctx, j.Job, j.Cursor)
		if err != nil {
			return false, p.fail(ctx, j, err)
		}
		if !work.WaitUntil.IsZero() {
			return false, p.waitStep(ctx, j, work)
		}
		if work.Once != nil {
			return true, p.applyOnce(ctx, j, work)
		}
		if work.Delete == nil {
			return true, nil
		}
		if err := p.batch(ctx, j, step, work); err != nil {
			return false, err
		}
		if err := p.throttle(ctx); err != nil {
			return false, err
		}
	}
}

func (p *Participant) heartbeat(ctx context.Context, j *participantJob) error {
	if j.ReportedAt != nil && p.cfg.Clock.Since(*j.ReportedAt) < 10*time.Minute {
		return nil
	}
	return p.report(ctx, j, commonv1.ReportPurgeRequest_STATE_RUNNING)
}

func (p *Participant) throttle(ctx context.Context) error {
	if p.cfg.BatchInterval == 0 {
		return ctx.Err()
	}
	t := p.cfg.Clock.NewTimer(p.cfg.BatchInterval)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C():
		return nil
	}
}

func (p *Participant) batch(ctx context.Context, j *participantJob, s ParticipantStep, w Work) error {
	if _, err := p.cfg.FencingToken(ctx); err != nil {
		return err
	}
	permit, err := p.reserve(ctx, j, s)
	if err != nil {
		return err
	}
	n, cursor, err := w.Delete(ctx, permit)
	if err != nil {
		return p.fail(ctx, j, err)
	}
	if n < 0 || (n == 0 && permit.PostgresBatch) {
		return p.fail(ctx, j, fmt.Errorf("purge: %s 探测到目标但删除计数为 %d", s.Name, n))
	}
	j.Cursor = cursor
	if j.Progress.Counts == nil {
		j.Progress.Counts = make(map[string]int64)
	}
	j.Progress.Counts[s.Name] += n
	j.Progress.Open = nil
	j.Attempts, j.BlockedReason = 0, ""
	return p.persist(ctx, j)
}

func (p *Participant) waitStep(ctx context.Context, j *participantJob, w Work) error {
	if w.Delete != nil || w.Once != nil || !w.WaitUntil.After(p.cfg.Clock.Now()) {
		return p.fail(ctx, j, errors.New("purge: 等待条件与删除请求冲突或等待时间无效"))
	}
	j.NextAttemptAt = p.cfg.Clock.Now().Add(min(p.cfg.Clock.Until(w.WaitUntil), time.Hour))
	if w.WaitingFence {
		return p.persist(ctx, j)
	}
	j.State = "verifying"
	return p.report(ctx, j, commonv1.ReportPurgeRequest_STATE_VERIFYING)
}

func (p *Participant) fail(ctx context.Context, j *participantJob, cause error) error {
	j.Attempts++
	if j.Attempts >= 5 {
		return errors.Join(cause, p.block(ctx, j, "STEP_FAILED"))
	}
	return errors.Join(cause, p.deferJob(ctx, j, time.Minute<<(j.Attempts-1)))
}

func (p *Participant) block(ctx context.Context, j *participantJob, reason string) error {
	j.BlockedReason = reason
	j.NextAttemptAt = p.cfg.Clock.Now().Add(time.Hour)
	return p.report(ctx, j, commonv1.ReportPurgeRequest_STATE_BLOCKED)
}

// 应用状态变更与标记必须一起提交。登记先争用 revision，过期执行器不能先写业务数据。
func (p *Participant) applyOnce(ctx context.Context, j *participantJob, w Work) error {
	if w.Delete != nil {
		return p.fail(ctx, j, errors.New("purge: 一次性状态变更与删除必须分步"))
	}
	next := *j
	next.Progress.Markers = maps.Clone(j.Progress.Markers)
	if next.Progress.Markers == nil {
		next.Progress.Markers = make(map[string]bool)
	}
	next.Progress.Markers[j.Step] = true
	err := p.inApp(ctx, j.TenantID, func(ctx context.Context) error {
		if err := p.save(ctx, &next); err != nil {
			return err
		}
		return w.Once(ctx)
	})
	if err != nil {
		return p.fail(ctx, j, err)
	}
	*j = next
	return nil
}
