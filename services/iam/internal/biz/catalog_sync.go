package biz

import (
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"
)

// BuiltinRole 是租户中引用平台模板的内置角色。
type BuiltinRole struct {
	ID           uuid.UUID
	Code         string
	TemplateCode string
	DataScope    DataScope
}

// NewBuiltinRole 是待创建的内置角色。
type NewBuiltinRole struct {
	ID          uuid.UUID
	Code        string
	DisplayName string
	Description string
	DataScope   DataScope
}

// BuiltinRoleRepo 是内置角色的仓储（data 实现，必须在租户事务内调用）。
type BuiltinRoleRepo interface {
	// ListBuiltinRoles 返回租户的全部内置角色。
	ListBuiltinRoles(ctx context.Context, tenantID uuid.UUID) ([]BuiltinRole, error)
	// InsertBuiltinRole 创建内置角色（template_code = code）；编码已被自定义角色占用时返回 ErrRoleCodeDuplicated。
	InsertBuiltinRole(ctx context.Context, tenantID uuid.UUID, r NewBuiltinRole) error
	// UpdateBuiltinRole 更新内置角色的显示名、描述与数据范围。
	UpdateBuiltinRole(ctx context.Context, tenantID, roleID uuid.UUID, displayName, description string,
		scope DataScope) error
	// ReplaceRolePermissions 用 perms 替换角色的全部权限。
	ReplaceRolePermissions(ctx context.Context, tenantID, roleID uuid.UUID, perms []string) error
	// SetCatalogVersion 记录已同步到租户的目录版本。
	SetCatalogVersion(ctx context.Context, tenantID uuid.UUID, version int) error
}

// CatalogSyncMetrics 记录目录同步结果。
type CatalogSyncMetrics interface {
	CatalogSynced(result string)
}

// CatalogSyncer 把平台目录中的角色模板同步到租户（设计第 5.3 节「平台目录同步」）：内置角色的权限像自定义角色一样
// 存入 role_permission，所有副本都从库中读取，滚动升级期间结果一致；只在库中的 catalog_version 小于二进制中的版本时
// 重写，旧版本副本不会回退。
type CatalogSyncer struct {
	tx       Transactor
	catalog  *Catalog
	tenants  TenantReader
	roles    BuiltinRoleRepo
	versions *Versions
	auditor  Auditor
	ids      IDGenerator
	metrics  CatalogSyncMetrics
}

// NewCatalogSyncer 创建目录同步。
func NewCatalogSyncer(tx Transactor, cat *Catalog, tenants TenantReader, roles BuiltinRoleRepo, versions *Versions,
	auditor Auditor, ids IDGenerator, metrics CatalogSyncMetrics,
) *CatalogSyncer {
	if metrics == nil {
		metrics = noopMetrics{}
	}
	return &CatalogSyncer{
		tx: tx, catalog: cat, tenants: tenants, roles: roles, versions: versions, auditor: auditor, ids: ids,
		metrics: metrics,
	}
}

// ApplyTemplates 按当前目录写入租户的内置角色：补建缺失的角色，重写已有内置角色的显示名、数据范围与权限。
// 返回涉及的角色编码。必须在租户事务内调用（CreateTenant、bootstrap 与 SyncTenant 共用）。
func (s *CatalogSyncer) ApplyTemplates(ctx context.Context, tenantID uuid.UUID, platform bool) ([]string, error) {
	existing, err := s.roles.ListBuiltinRoles(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	byTemplate := make(map[string]BuiltinRole, len(existing))
	for _, r := range existing {
		byTemplate[r.TemplateCode] = r
	}
	var codes []string
	templates := s.catalog.TemplatesFor(platform)
	for i := range templates {
		tpl := &templates[i]
		roleID := byTemplate[tpl.Code].ID
		if roleID == uuid.Nil {
			roleID = s.ids.New()
			err = s.roles.InsertBuiltinRole(ctx, tenantID, NewBuiltinRole{
				ID: roleID, Code: tpl.Code, DisplayName: tpl.Name.Zh, Description: tpl.Description.Zh,
				DataScope: tpl.DataScope,
			})
		} else {
			err = s.roles.UpdateBuiltinRole(ctx, tenantID, roleID, tpl.Name.Zh, tpl.Description.Zh, tpl.DataScope)
		}
		if err != nil {
			return nil, fmt.Errorf("写入内置角色 %s: %w", tpl.Code, err)
		}
		if err := s.roles.ReplaceRolePermissions(ctx, tenantID, roleID, tpl.Permissions); err != nil {
			return nil, fmt.Errorf("写入内置角色 %s 的权限: %w", tpl.Code, err)
		}
		codes = append(codes, tpl.Code)
	}
	if err := s.roles.SetCatalogVersion(ctx, tenantID, s.catalog.Version()); err != nil {
		return nil, err
	}
	slices.Sort(codes)
	return codes, nil
}

// SyncTenant 同步一个租户：租户级串行（tenant_setting FOR UPDATE）下，库中版本更小时写入内置角色、递增 perm_version、
// 发布 permission.changed（REASON_ROLE_TEMPLATE_CHANGED）并记审计。返回是否发生了更新。
func (s *CatalogSyncer) SyncTenant(ctx context.Context, tenantID uuid.UUID) (bool, error) {
	updated := false
	err := s.tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		updated = false
		setting, err := s.versions.LockTenant(ctx, tenantID)
		if err != nil {
			return err
		}
		if setting.CatalogVersion >= s.catalog.Version() {
			return nil
		}
		tenant, err := s.tenants.GetTenant(ctx, tenantID)
		if err != nil {
			return err
		}
		codes, err := s.ApplyTemplates(ctx, tenantID, tenant.IsPlatform)
		if err != nil {
			return err
		}
		if _, err := s.versions.BumpPerm(ctx, tenantID, PermReasonRoleTemplateChanged, codes); err != nil {
			return err
		}
		// 旧目录来源可跨多个版本，不能从当前模板推断原权限的连续性。
		if err := s.versions.invalidateShared(ctx, s.auditor, tenantID,
			PermReasonRoleTemplateChanged.String()); err != nil {
			return err
		}
		updated = true
		return s.auditor.Record(ctx, AuditEntry{
			TenantID: tenantID, Entity: "catalog", Action: "synced", ResourceType: "iam.iot/Catalog",
			ResourceName: fmt.Sprintf("catalogs/%d", s.catalog.Version()), Actor: SystemActor("iam"),
			ChangedFields: []string{"catalog_version"},
		})
	})
	switch {
	case err != nil:
		s.metrics.CatalogSynced("error")
	case updated:
		s.metrics.CatalogSynced("updated")
	default:
		s.metrics.CatalogSynced("skipped")
	}
	return updated, err
}

// SyncAll 逐个租户同步，单个租户失败不影响其他租户，返回失败的租户数与最后一个错误。
func (s *CatalogSyncer) SyncAll(ctx context.Context) (failed int, lastErr error) {
	err := ForEachTenant(ctx, s.tenants, 500, func(ctx context.Context, id uuid.UUID) error {
		if _, err := s.SyncTenant(ctx, id); err != nil {
			failed++
			lastErr = fmt.Errorf("同步租户 %s: %w", id, err)
		}
		return nil
	})
	if err != nil {
		return failed, err
	}
	return failed, lastErr
}
