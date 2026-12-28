package biz

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

const (
	// SecurityWindowDelay 给登录日志的短事务与时钟偏差预留封桶时间。
	SecurityWindowDelay = 30 * time.Second
	// SecurityRetention 同一窗口的权威样本及事件 ID 至少保留三十天。
	SecurityRetention = 30 * 24 * time.Hour
)

// LoginSecuritySample 表示已封桶的租户认证失败数。只含归属与统计，不携带任何登录标识。
type LoginSecuritySample struct {
	TenantID               uuid.UUID
	WindowStart, WindowEnd time.Time
	Failures               int64
}

// EventName 实现 EventPayload。
func (LoginSecuritySample) EventName() (string, string) { return "security", "sampled" }

// AggregateType 实现 EventPayload。
func (LoginSecuritySample) AggregateType() string { return "security" }

// SecuritySampleRepo 在单租户事务内从已持久化的登录日志汇总并登记规范样本。
type SecuritySampleRepo interface {
	CountLoginFailures(ctx context.Context, tid uuid.UUID, start, end time.Time) (int64, error)
	SaveLoginSample(ctx context.Context, eventID uuid.UUID, sample LoginSecuritySample) (bool, error)
	PurgeLoginSamples(ctx context.Context, tid uuid.UUID, before time.Time) (int64, error)
}

// SecurityMetrics 记录安全样本的发布、重复和失败。
type SecurityMetrics interface {
	SecuritySampled(result string)
}

// SecuritySampler 在领导租约有效时逐租户统计最近一个已结束的 UTC 分钟。
// 不回填陈旧的动作证据。间断时让下游看到时间跳跃，数据库失败不能改报为 0。
type SecuritySampler struct {
	Tx      Transactor
	Tenants TenantReader
	Repo    SecuritySampleRepo
	Events  EventPublisher
	Clock   Clock
	IDs     IDGenerator
	Metrics SecurityMetrics
}

// SecuritySampleStats 记录一次封桶和到期清理的已提交结果，不含租户标识和登录统计值。
// 清理失败的租户可能同时计入 Sampled 和 Failed，后者不否定前一笔已提交的事务。
type SecuritySampleStats struct {
	WindowEnd                                    time.Time
	Sampled, Duplicate, Skipped, Failed, Deleted int64
}

func (a *SecuritySampleStats) committed(result string) {
	switch result {
	case "sampled":
		a.Sampled++
	case "duplicate":
		a.Duplicate++
	case "skipped":
		a.Skipped++
	}
}

// RunOnce 只处理已存在且启用的租户。单个租户失败不影响其他租户，领导权丢失立即停止。
func (s *SecuritySampler) RunOnce(ctx context.Context, guard func(context.Context) error) (SecuritySampleStats, error) {
	end := s.Clock.Now().UTC().Add(-SecurityWindowDelay).Truncate(time.Minute)
	stats := SecuritySampleStats{WindowEnd: end}
	var last error
	err := ForEachTenant(ctx, s.Tenants, 500, func(ctx context.Context, tid uuid.UUID) error {
		if err := guard(ctx); err != nil {
			return err
		}
		result, err := s.sampleTenant(ctx, tid, end)
		var lost error
		if err == nil {
			stats.committed(result)
		}
		if err == nil && end.Minute() == 0 {
			if lost = guard(ctx); lost == nil {
				err = s.purgeTenant(ctx, tid, &stats)
			}
		}
		if err != nil {
			stats.Failed++
			result = "error"
			last = fmt.Errorf("汇总租户登录失败: %w", err)
		}
		if s.Metrics != nil {
			s.Metrics.SecuritySampled(result)
		}
		return lost
	})
	if err == nil {
		// 即使目录为空，或处理最后一个租户时失去领导权，也不能把本轮记作正常结束。
		err = guard(ctx)
	}
	return stats, errors.Join(last, err, ctx.Err())
}

// 按小时有界清理，单独事务失败不会回滚已确认样本。停用租户也执行保留策略。
func (s *SecuritySampler) purgeTenant(ctx context.Context, tid uuid.UUID, stats *SecuritySampleStats) error {
	var deleted int64
	err := s.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		var err error
		deleted, err = s.Repo.PurgeLoginSamples(ctx, tid, stats.WindowEnd.Add(-SecurityRetention))
		return err
	})
	if err == nil {
		stats.Deleted += deleted
	}
	return err
}

func (s *SecuritySampler) sampleTenant(ctx context.Context, tid uuid.UUID, end time.Time) (string, error) {
	start := end.Add(-time.Minute)
	result := "skipped"
	err := s.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		result = "skipped"
		tenant, err := s.Tenants.GetTenant(ctx, tid)
		if err != nil {
			return err
		}
		if tenant.ID != tid {
			return ErrTenantNotFound
		}
		if !tenant.Active() || tenant.CreatedAt.After(start) {
			return nil
		}
		failures, err := s.Repo.CountLoginFailures(ctx, tid, start, end)
		if err != nil {
			return err
		}
		sample := LoginSecuritySample{TenantID: tid, WindowStart: start, WindowEnd: end, Failures: failures}
		eventID := s.IDs.New()
		added, err := s.Repo.SaveLoginSample(ctx, eventID, sample)
		if err != nil {
			return err
		}
		if !added {
			result = "duplicate"
			return nil
		}
		result = "sampled"
		return s.Events.Publish(ctx, Event{
			ID: eventID, TenantID: tid, AggregateID: tid.String(),
			Actor: SystemActor("iam"), Payload: sample,
		})
	})
	return result, err
}
