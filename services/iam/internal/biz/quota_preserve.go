package biz

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/quota"
)

// QuotaPreserve 指定升级切点和升级前实际使用的上限。
type QuotaPreserve struct {
	Before time.Time
	Set    map[string]int64
	DryRun bool
}

// QuotaExcess 是保留旧上限后仍超额的 IAM 资源。
type QuotaExcess struct {
	Key         string
	Used, Limit int64
}

// QuotaReport 只列出本次补齐的键与仍需人工处理的超额项。
type QuotaReport struct {
	TenantID uuid.UUID
	Added    []string
	Excess   []QuotaExcess
}

// PreserveQuotas 只供 iam quota preserve 调用。每租户独立提交，提交后才报告结果，
// 避免事务重试重复输出。中断后可以用原参数重跑。
func (uc *TenantUsecase) PreserveQuotas(ctx context.Context, in QuotaPreserve, report func(QuotaReport) error) error {
	if in.Before.IsZero() || report == nil {
		return errors.New("保留限额需要升级切点和结果接收方")
	}
	limits, err := uc.legacyLimits(in.Set)
	if err != nil {
		return err
	}
	run := uc.d.Tx.InTx
	if in.DryRun {
		run = uc.d.Tx.InSnapshot
	}
	ctx = SystemContext(ctx, ActorCLI)
	return ForEachTenant(ctx, uc.d.Tenants, 500, func(ctx context.Context, id uuid.UUID) error {
		var result QuotaReport
		err := run(ctx, id, func(ctx context.Context) error {
			var err error
			result, err = uc.preserveTenant(ctx, id, in, limits)
			return err
		})
		if err != nil {
			return fmt.Errorf("保留租户 %s 的限额: %w", id, err)
		}
		if len(result.Added)+len(result.Excess) > 0 {
			if err := report(result); err != nil {
				return fmt.Errorf("输出租户 %s 的限额结果: %w", id, err)
			}
		}
		return nil
	})
}

// legacyLimits 固定升级前的四个上限。此前未设上限的六种资源取 enterprise 的值。
func (uc *TenantUsecase) legacyLimits(set map[string]int64) (map[string]int64, error) {
	plan, err := uc.checkPlan("plan", "enterprise")
	if err != nil {
		return nil, err
	}
	limits := map[string]int64{
		quota.DevicesPerTenant: 100000, quota.ProductsPerTenant: 1000,
		quota.TSLBytesPerTenant: 1 << 30, quota.AppsPerTenant: 1000,
	}
	for _, key := range []string{
		quota.UsersPerTenant, quota.RulesPerTenant, quota.SubscriptionsPerTenant,
		quota.QueuedCommandsPerTenant, quota.OnlineConnectionsPerTenant, quota.UplinkMessagesPerDay,
	} {
		limits[key] = plan.Quotas[key]
	}
	for _, key := range slices.Sorted(maps.Keys(set)) {
		if _, ok := limits[key]; !ok {
			return nil, fmt.Errorf("--set 不支持存量范围以外的键 %q", key)
		}
		if err := quota.Validate(key, set[key]); err != nil {
			return nil, fmt.Errorf("--set %s: %w", key, err)
		}
		limits[key] = set[key]
	}
	return limits, nil
}

func (uc *TenantUsecase) preserveTenant(ctx context.Context, id uuid.UUID, in QuotaPreserve, limits map[string]int64,
) (QuotaReport, error) {
	result := QuotaReport{TenantID: id}
	// 已开始清除的租户可能已无 tenant_setting。预查只用于跳过，实际写入以锁内读到的租户为准。
	cur, err := uc.d.Tenants.GetTenant(ctx, id)
	if err != nil || !in.eligible(cur) {
		return result, err
	}
	if !in.DryRun {
		cur, err = uc.d.Repo.LockTenantRow(ctx, id)
		if err != nil || !in.eligible(cur) {
			return result, err
		}
	}
	plan, err := uc.checkPlan("plan", cur.PlanCode)
	if err != nil {
		return result, err
	}
	overrides := make(map[string]int64, len(cur.QuotaOverrides)+len(limits))
	maps.Copy(overrides, cur.QuotaOverrides)
	for key, limit := range limits {
		if _, ok := overrides[key]; !ok && plan.Quotas[key] < limit {
			overrides[key] = limit
			result.Added = append(result.Added, key)
		}
	}
	slices.Sort(result.Added)
	if err := uc.checkPreservedUsage(ctx, &result, EffectiveQuotas(plan, overrides)); err != nil {
		return result, err
	}
	if !in.DryRun && len(result.Added) != 0 {
		_, err = uc.applyTenantUpdate(ctx, cur, TenantUpdate{ID: id, QuotaOverrides: &overrides})
	}
	return result, err
}

func (in QuotaPreserve) eligible(t *Tenant) bool {
	return !t.IsPlatform && (t.State == TenantActive || t.State == TenantDisabled) && t.CreatedAt.Before(in.Before)
}

func (uc *TenantUsecase) checkPreservedUsage(ctx context.Context, result *QuotaReport, limits map[string]int64) error {
	all := OrgScope{All: true}
	users, err := uc.d.Users.CountUsers(ctx, result.TenantID, nil, all)
	if err != nil {
		return err
	}
	apps, err := uc.d.Apps.CountApps(ctx, result.TenantID, nil, all)
	if err != nil {
		return err
	}
	for _, item := range []QuotaExcess{
		{Key: quota.UsersPerTenant, Used: users, Limit: limits[quota.UsersPerTenant]},
		{Key: quota.AppsPerTenant, Used: apps, Limit: limits[quota.AppsPerTenant]},
	} {
		if item.Used > item.Limit {
			result.Excess = append(result.Excess, item)
		}
	}
	return nil
}
