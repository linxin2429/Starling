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

// DeviceLimits 在租户事务外批查有效设备数限额。缺席的租户本轮不采样。
type DeviceLimits func(context.Context, []uuid.UUID) (map[uuid.UUID]int64, error)

// SecurityDeps 绑定安全窗口、配额采样和日志保留的端口。
type SecurityDeps struct {
	Tx             Transactor
	Clock          Clock
	Repo           SecurityRepo
	Candidates     SecurityCandidates
	Auditor        Auditor
	Metrics        SecurityMetrics
	Limits         DeviceLimits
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
		Quota: end.Minute()%5 == 0,
	}
	var result error
	var after uuid.UUID
	// 45 秒的轮次中最多用 10 秒等待 IAM，避免逐页超时挤掉后续租户的 MQTT 窗口。
	remaining := 10 * time.Second
	for {
		const limit = 100
		batch, err := u.d.Candidates.Candidates(ctx, scan, after, limit)
		if err != nil {
			result = errors.Join(result, err)
			break
		}
		if err := u.runPage(ctx, scan, batch, audit, &remaining); err != nil {
			result = errors.Join(result, err)
		}
		if len(batch) < limit || ctx.Err() != nil {
			break
		}
		after = batch[len(batch)-1].TenantID
	}
	audit.Finished = u.d.Clock.Now().UTC()
	return errors.Join(result, u.audit(ctx, audit, result != nil))
}

func (u *SecurityUsecase) runPage(ctx context.Context, scan SecurityScan, batch []SecurityCandidate,
	audit *SecurityAudit, remaining *time.Duration,
) error {
	limits, lookupErr := u.pageLimits(ctx, scan, batch, remaining)
	result := lookupErr
	for _, item := range batch {
		if err := ctx.Err(); err != nil {
			return errors.Join(result, err)
		}
		audit.Tenants++
		err := u.runTenant(ctx, item, scan, limits[item.TenantID], audit)
		if err != nil || (lookupErr != nil && item.Quota) {
			audit.Failed++
		}
		if err != nil {
			result = errors.Join(result, err)
		}
	}
	return result
}

func (u *SecurityUsecase) pageLimits(ctx context.Context, scan SecurityScan, batch []SecurityCandidate,
	remaining *time.Duration,
) (map[uuid.UUID]int64, error) {
	if !scan.Quota {
		return nil, nil
	}
	ids := make([]uuid.UUID, 0, len(batch))
	for _, c := range batch {
		if c.Quota {
			ids = append(ids, c.TenantID)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	if *remaining <= 0 {
		return nil, context.DeadlineExceeded
	}
	start := u.d.Clock.Now()
	lookup, cancel := context.WithTimeout(ctx, *remaining)
	defer cancel()
	limits, err := u.d.Limits(lookup, ids)
	*remaining -= max(0, u.d.Clock.Now().Sub(start))
	if err != nil {
		return nil, err
	}
	if err := lookup.Err(); err != nil {
		return nil, err
	}
	return limits, nil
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

func (u *SecurityUsecase) runTenant(ctx context.Context, c SecurityCandidate, scan SecurityScan, limit int64,
	a *SecurityAudit,
) error {
	var errs []error
	if c.MQTT || limit > 0 {
		if err := u.collect(ctx, c, scan, limit, a); err != nil {
			errs = append(errs, err)
		}
	}
	if c.PurgeSamples || c.PurgeScope {
		var samples, changes int64
		err := u.d.Tx.InTx(ctx, c.TenantID, func(ctx context.Context) error {
			samples, changes = 0, 0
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

func (u *SecurityUsecase) collect(ctx context.Context, c SecurityCandidate, scan SecurityScan,
	limit int64, a *SecurityAudit,
) error {
	var n int64
	var coverage *bool
	err := u.d.Tx.InTx(ctx, c.TenantID, func(ctx context.Context) error {
		// 事务可整体重试，指标和审计只能统计最终提交的那次。
		n, coverage = 0, nil
		samples, err := u.observations(ctx, c, scan, limit)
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
	scan SecurityScan, limit int64,
) ([]SecuritySample, error) {
	var samples []SecuritySample
	if c.MQTT {
		rows, err := u.d.Repo.RecentWindows(ctx, c.TenantID, scan.End)
		if err != nil {
			return nil, err
		}
		samples = mqttSamples(scan.End, rows)
	}
	if c.Quota && limit > 0 {
		used, found, err := u.d.Repo.DeviceUsage(ctx, c.TenantID)
		if err != nil {
			return nil, err
		}
		if found && used >= 0 {
			samples = append(samples, SecuritySample{
				Kind: SecurityQuota, Start: scan.End.Add(-5 * time.Minute), End: scan.End,
				Value: &used, Limit: &limit, Complete: true,
			})
		}
	}
	return samples, nil
}
