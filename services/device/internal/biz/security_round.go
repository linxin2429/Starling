package biz

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

// SecurityCandidate 仅暴露租户键及待执行任务，不从平台池读取计数或范围内容。
type SecurityCandidate struct {
	TenantID                              uuid.UUID
	MQTT, Quota, PurgeSamples, PurgeScope bool
}

// SecurityScan 是单轮的固定边界，候选按租户键分批轮转。
type SecurityScan struct {
	End, ScopeBefore time.Time
	Quota            bool
}

// SecurityCandidates 只对本服务授权的平台键进行跨租户枚举。
type SecurityCandidates interface {
	Candidates(ctx context.Context, scan SecurityScan, after uuid.UUID, limit int) ([]SecurityCandidate, error)
}

// SecurityMetrics 按完整性记录去重后的分钟窗口。
type SecurityMetrics interface{ SecurityWindow(complete bool) }

// SecurityDeps 绑定安全窗口、配额采样和日志保留的端口。
type SecurityDeps struct {
	Tx             Transactor
	Clock          Clock
	Repo           SecurityRepo
	Candidates     SecurityCandidates
	Auditor        Auditor
	Metrics        SecurityMetrics
	QuotaLimit     int
	ScopeRetention time.Duration
}

// SecurityAudit 是平台轮次的脱敏汇总。
type SecurityAudit struct {
	Started, Finished, WindowEnd time.Time
	Tenants, Failed              int
	Samples, Deleted             int64
}

// RunOnce 在到期后固定最近一个封口分钟，不以当前用量补写历史样本。按租户隔离故障，每轮落平台审计。
func (u *SecurityUsecase) RunOnce(ctx context.Context) error {
	start := u.d.Clock.Now().UTC()
	end := start.Add(-SecurityDelay).Truncate(time.Minute)
	audit := &SecurityAudit{Started: start, WindowEnd: end}
	scan := SecurityScan{
		End: end, ScopeBefore: start.Add(-max(7*24*time.Hour, u.d.ScopeRetention)),
		Quota: end.Minute()%5 == 0 && u.d.QuotaLimit > 0,
	}
	var result error
	var after uuid.UUID
	for {
		const limit = 128
		batch, err := u.d.Candidates.Candidates(ctx, scan, after, limit)
		if err != nil {
			result = errors.Join(result, err)
			break
		}
		for _, item := range batch {
			if err := ctx.Err(); err != nil {
				result = errors.Join(result, err)
				break
			}
			audit.Tenants++
			if err := u.runTenant(ctx, item, scan, audit); err != nil {
				audit.Failed++
				result = errors.Join(result, err)
			}
			after = item.TenantID
		}
		if len(batch) < limit || ctx.Err() != nil {
			break
		}
	}
	audit.Finished = u.d.Clock.Now().UTC()
	return errors.Join(result, u.audit(ctx, audit, result != nil))
}

func (u *SecurityUsecase) audit(ctx context.Context, stats *SecurityAudit, failed bool) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return u.d.Tx.InTx(ctx, PlatformTenantID, func(ctx context.Context) error {
		entry := AuditEntry{
			TenantID: PlatformTenantID, Entity: "security", Action: "collected",
			ResourceType: "device.iot/SecuritySample", Actor: SystemActor(ServiceName), New: stats,
		}
		if failed {
			entry.ErrorReason = "SECURITY_COLLECTION_FAILED"
		}
		return u.d.Auditor.Record(ctx, entry)
	})
}

func (u *SecurityUsecase) runTenant(ctx context.Context, c SecurityCandidate, scan SecurityScan,
	a *SecurityAudit,
) error {
	var errs []error
	if c.MQTT || c.Quota {
		if err := u.collect(ctx, c, scan, a); err != nil {
			errs = append(errs, err)
		}
	}
	if c.PurgeSamples || c.PurgeScope {
		var samples, changes int64
		err := u.d.Tx.InTx(ctx, c.TenantID, func(ctx context.Context) error {
			var err error
			if c.PurgeSamples {
				samples, err = u.d.Repo.PurgeSamples(ctx, c.TenantID, scan.End)
				if err != nil {
					return err
				}
			}
			if c.PurgeScope {
				changes, err = u.d.Repo.PurgeScope(ctx, c.TenantID, scan.ScopeBefore)
			}
			return err
		})
		if err != nil {
			errs = append(errs, err)
		} else {
			a.Deleted += samples + changes
		}
	}
	return errors.Join(errs...)
}

func (u *SecurityUsecase) collect(ctx context.Context, c SecurityCandidate, scan SecurityScan, a *SecurityAudit) error {
	var n int64
	var coverage *bool
	err := u.d.Tx.InTx(ctx, c.TenantID, func(ctx context.Context) error {
		// 事务可整体重试，指标和审计只能统计最终提交的那次。
		n, coverage = 0, nil
		samples, err := u.observations(ctx, c, scan)
		if err != nil {
			return err
		}
		for _, s := range samples {
			added, err := u.d.Repo.AppendSample(ctx, c.TenantID, s)
			if err != nil {
				return err
			}
			if added {
				n++
				if s.Kind == SecurityAuth {
					coverage = &s.Complete
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	a.Samples += n
	if coverage != nil {
		u.d.Metrics.SecurityWindow(*coverage)
	}
	return nil
}

func (u *SecurityUsecase) observations(ctx context.Context, c SecurityCandidate,
	scan SecurityScan,
) ([]SecuritySample, error) {
	var samples []SecuritySample
	if c.MQTT {
		rows, err := u.d.Repo.RecentWindows(ctx, c.TenantID, scan.End)
		if err != nil {
			return nil, err
		}
		samples = mqttSamples(scan.End, rows)
	}
	if c.Quota && scan.Quota {
		used, found, err := u.d.Repo.DeviceUsage(ctx, c.TenantID)
		if err != nil {
			return nil, err
		}
		if found && used >= 0 {
			samples = append(samples, SecuritySample{
				Kind: SecurityQuota, Start: scan.End.Add(-5 * time.Minute), End: scan.End,
				Value: &used, Limit: new(int64(u.d.QuotaLimit)), Complete: true,
			})
		}
	}
	return samples, nil
}
