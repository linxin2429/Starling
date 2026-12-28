package server

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
)

// securitySampleComponent 由单独 leader 汇总诊断所需的 UTC 分钟桶，不阻塞登录路径。
func securitySampleComponent(w *wireCtx, e *leader.Elector) (app.Component, error) {
	scan, err := audit.NewRound(audit.RoundOptions{
		App: w.infra.db, Recorder: w.recorder, Instance: w.infra.identity, Scope: "security_sample",
	})
	if err != nil {
		return nil, err
	}
	w.app.OnStop("security-sample-audit", scan.Close)
	clk, logger := w.app.Clock(), w.app.Logger()
	sampler := biz.SecuritySampler{
		Tx: w.tx, Tenants: w.tenants, Events: w.events, Repo: data.NewSecuritySampleRepo(w.data),
		Clock: clk, IDs: w.ids, Metrics: w.infra.metrics,
	}
	return leaderScoped("security-sample", e, func(ctx context.Context) error {
		for {
			jobCtx, end := w.tracing.startJob(ctx, "SecuritySample")
			err := sampleLoginSecurity(jobCtx, scan, sampler, e)
			end(err)
			delay := nextSampleDelay(clk.Now())
			if err != nil && ctx.Err() == nil {
				logger.WarnContext(ctx, "登录安全样本部分失败", log.Err(err))
				delay = min(delay, 5*time.Second)
			}
			select {
			case <-ctx.Done():
				return nil
			case <-clk.After(delay):
			}
		}
	}), nil
}

// 每分钟的 30 秒处封桶，避免将任务执行时间逐轮累加到采样间隔。
func nextSampleDelay(now time.Time) time.Duration {
	point := now.UTC().Truncate(time.Minute).Add(biz.SecurityWindowDelay)
	if !point.After(now) {
		point = point.Add(time.Minute)
	}
	return point.Sub(now)
}

type sampleLeader interface {
	FencingToken(context.Context) (uint64, error)
	IsLeader() bool
}

// securityDirectory 只向审计回报平台目录候选数，不记录租户 ID。
type securityDirectory struct {
	biz.TenantReader
	page func(int64, error)
}

func (d securityDirectory) ListTenantIDs(ctx context.Context, after uuid.UUID, limit int) ([]uuid.UUID, error) {
	ids, err := d.TenantReader.ListTenantIDs(ctx, after, limit)
	d.page(int64(len(ids)), err)
	return ids, err
}

// 每次实际执行封桶或重试各结算一次。按值传入采样器，避免下一轮沿用已经结束的分页回调。
func sampleLoginSecurity(ctx context.Context, scan *audit.Round, s biz.SecuritySampler, e sampleLeader) error {
	return scan.RunStats(ctx, func(ctx context.Context, page func(int64, error)) (audit.RoundStats, error) {
		s.Tenants = securityDirectory{TenantReader: s.Tenants, page: page}
		result, err := s.RunOnce(ctx, func(ctx context.Context) error {
			_, err := e.FencingToken(ctx)
			return err
		})
		stats := audit.RoundStats{
			WindowEnd: result.WindowEnd, Processed: result.Sampled, Skipped: result.Skipped,
			Duplicate: result.Duplicate, Failed: result.Failed, Deleted: result.Deleted,
		}
		// 正常停机先取消回调，再释放身份。续租失败则先清空身份，再取消回调。
		if !e.IsLeader() || (ctx.Err() == nil && errors.Is(err, leader.ErrNotLeader)) {
			stats.Lost = 1
			err = errors.Join(err, leader.ErrNotLeader)
		}
		return stats, err
	})
}
