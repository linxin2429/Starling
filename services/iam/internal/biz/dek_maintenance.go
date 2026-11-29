package biz

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// 本文件实现 iam dek rewrap 的编排（设计文档第 6.6、8.3 节，L-25）：先删除孤儿 DEK，再把 KEK 版本落后的 DEK 重新包装为
// 当前版本，最后在平台租户写一条审计。孤儿先删，因此不会被重新包装；失败时也尽力写审计，并返回原错误。

const (
	// OrphanDEKMinAge 是孤儿 DEK 的最小存在时长：只删除创建超过该时长的 DEK，避免删除仍在建的租户的 DEK（建租户是秒级单事务）。
	OrphanDEKMinAge = time.Hour

	// dekAuditEntity 与 dekAuditAction 组成审计 subject audit.iam.tenant_data_key.rewrapped。
	dekAuditEntity = "tenant_data_key"
	dekAuditAction = "rewrapped"
	// DEKAuditResourceType 是 DEK 维护审计的资源类型；资源名为空（一次执行覆盖全部租户的 DEK，没有具体资源）。
	DEKAuditResourceType = "iam.iot/TenantDataKey"
)

// DEK 维护失败的阶段描述（写入审计与输出，不含底层错误细节）。
const (
	dekStageOrphans    = "清理孤儿 DEK 失败"
	dekStageKEKVersion = "读取 KEK 当前版本失败"
	dekStageRewrap     = "重新包装 DEK 失败"
)

// DEKRewrapResult 是一次 DEK 维护的结果，也是审计的新值。
type DEKRewrapResult struct {
	// KEKVersion 为本次重新包装的目标 KEK 版本；0 表示未读取到。
	KEKVersion uint32
	// Rewrapped 为已重新包装的 DEK 数（失败时为失败前已提交的数量）。
	Rewrapped int
	// OrphansDeleted 为已删除的孤儿 DEK 数。
	OrphansDeleted int
	// Failed 为本次执行是否失败。
	Failed bool
	// Error 为失败阶段的描述（不含底层错误细节）；成功时为空。
	Error string
}

// DEKMaintenanceDeps 是 DEK 维护的依赖。
type DEKMaintenanceDeps struct {
	Tx         Transactor
	Auditor    Auditor
	Orphans    OrphanDEKStore
	Rewrap     RewrapFunc
	KEKVersion KEKVersionFunc
	Metrics    DEKMaintenanceMetrics
	Clock      Clock
}

// DEKMaintenance 实现 iam dek rewrap。
type DEKMaintenance struct {
	d DEKMaintenanceDeps
}

// NewDEKMaintenance 创建 DEK 维护用例。
func NewDEKMaintenance(d DEKMaintenanceDeps) *DEKMaintenance {
	return &DEKMaintenance{d: d}
}

// Rewrap 依次删除孤儿 DEK（创建超过 OrphanDEKMinAge 且租户不存在）、读取 KEK 当前版本、以每批 batch 条重新包装落后的 DEK，
// 最后在平台租户写审计 tenant_data_key.rewrapped（操作者 system:iam-cli）。任一阶段失败即停止后续阶段，仍写审计
// （Failed 与失败阶段），返回原错误；审计也失败时两者一并返回。batch 不为正数时不执行任何阶段、不写审计，返回 nil 结果与
// 错误；其余情况结果总是非 nil。
func (m *DEKMaintenance) Rewrap(ctx context.Context, batch int) (*DEKRewrapResult, error) {
	if batch <= 0 {
		return nil, fmt.Errorf("biz: DEK 批大小必须为正数，实际 %d", batch)
	}
	ctx = SystemContext(ctx, ActorCLI)
	res := &DEKRewrapResult{}
	err := m.run(ctx, batch, res)
	if err != nil {
		res.Failed = true
	}
	if aerr := m.audit(ctx, res); aerr != nil {
		return res, errors.Join(err, fmt.Errorf("写入 DEK 维护审计: %w", aerr))
	}
	return res, err
}

// run 执行三个阶段，失败时在 res.Error 记录阶段描述。
func (m *DEKMaintenance) run(ctx context.Context, batch int, res *DEKRewrapResult) error {
	n, err := m.deleteOrphans(ctx, batch)
	res.OrphansDeleted = n
	if err != nil {
		res.Error = dekStageOrphans
		return fmt.Errorf("清理孤儿 DEK: %w", err)
	}
	if res.KEKVersion, err = m.d.KEKVersion(ctx); err != nil {
		res.Error = dekStageKEKVersion
		return fmt.Errorf("读取 KEK 当前版本: %w", err)
	}
	res.Rewrapped, err = m.d.Rewrap(ctx, batch)
	if err != nil {
		res.Error = dekStageRewrap
		return fmt.Errorf("重新包装 DEK: %w", err)
	}
	return nil
}

// deleteOrphans 按租户 ID 键集翻页列出持有孤儿 DEK 的租户并逐个删除，返回已删除数（已提交的删除总是计入指标）。
func (m *DEKMaintenance) deleteOrphans(ctx context.Context, batch int) (deleted int, err error) {
	before := m.d.Clock.Now().Add(-OrphanDEKMinAge)
	defer func() {
		if deleted > 0 {
			m.d.Metrics.OrphanDEKsDeleted(deleted)
		}
	}()
	after := uuid.Nil
	for {
		tenants, err := m.d.Orphans.ListOrphanDEKTenants(ctx, before, after, batch)
		if err != nil {
			return deleted, err
		}
		for _, id := range tenants {
			n, err := m.d.Orphans.DeleteOrphanDEKs(ctx, id, before)
			deleted += n
			if err != nil {
				return deleted, fmt.Errorf("租户 %s: %w", id, err)
			}
		}
		if len(tenants) < batch {
			return deleted, nil
		}
		after = tenants[len(tenants)-1]
	}
}

// dekAuditTimeout 是写审计的时限：执行因 ctx 取消而失败时仍要留痕，审计不继承调用方的取消，只受该时限约束。
const dekAuditTimeout = 30 * time.Second

// audit 在平台租户的事务中写入 DEK 维护审计。
func (m *DEKMaintenance) audit(ctx context.Context, res *DEKRewrapResult) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dekAuditTimeout)
	defer cancel()
	return m.d.Tx.InTx(ctx, PlatformTenantID, func(ctx context.Context) error {
		return m.d.Auditor.Record(ctx, AuditEntry{
			TenantID: PlatformTenantID, Entity: dekAuditEntity, Action: dekAuditAction,
			ResourceType: DEKAuditResourceType, New: res, Actor: SystemActor(ActorCLI),
		})
	})
}
