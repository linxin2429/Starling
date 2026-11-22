package biz

import (
	"cmp"
	"context"
	"slices"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// 本文件实现菜单目录的只读用例（设计文档第 9.5 节，T2）：菜单来自平台目录（不入库、租户不可定制），
// 普通租户看不到平台专用节点，租户未开通的功能对应的节点不可见（平台专用与功能依赖在目录加载时沿树向下继承）。

// ErrMenuNotFound 表示菜单节点不存在或对当前租户不可见（metadata menu）。
var ErrMenuNotFound = errorx.NotFound(errorx.ReasonNotFound, "菜单不存在")

// MenuReader 按租户返回可见的菜单节点。可并发使用。
type MenuReader struct {
	catalog  *Catalog
	tenants  TenantReader
	features *FeatureGate
}

// NewMenuReader 创建菜单读取用例。
func NewMenuReader(cat *Catalog, tenants TenantReader, features *FeatureGate) *MenuReader {
	return &MenuReader{catalog: cat, tenants: tenants, features: features}
}

// ListMenus 返回租户可见的全部菜单节点，按 (depth, sort_order, code) 排序。
func (m *MenuReader) ListMenus(ctx context.Context, tenantID uuid.UUID) ([]Menu, error) {
	visible, err := m.visibility(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	out := slices.DeleteFunc(m.catalog.Menus(), func(menu Menu) bool { return !visible(menu) })
	slices.SortFunc(out, func(a, b Menu) int {
		return cmp.Or(cmp.Compare(a.Depth, b.Depth), cmp.Compare(a.SortOrder, b.SortOrder), cmp.Compare(a.Code, b.Code))
	})
	return out, nil
}

// GetMenu 返回菜单节点；不存在或对租户不可见时返回 ErrMenuNotFound。
func (m *MenuReader) GetMenu(ctx context.Context, tenantID uuid.UUID, code string) (Menu, error) {
	menu, ok := m.catalog.Menu(code)
	if !ok {
		return Menu{}, ErrMenuNotFound.WithMetadata("menu", code)
	}
	visible, err := m.visibility(ctx, tenantID)
	if err != nil {
		return Menu{}, err
	}
	if !visible(menu) {
		return Menu{}, ErrMenuNotFound.WithMetadata("menu", code)
	}
	return menu, nil
}

// visibility 返回租户的菜单可见性判定：平台租户可见平台专用节点，依赖功能的节点要求租户已开通该功能。
func (m *MenuReader) visibility(ctx context.Context, tenantID uuid.UUID) (func(Menu) bool, error) {
	t, err := m.tenants.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	features := m.features.TenantFeatures(t)
	return func(menu Menu) bool {
		if menu.PlatformOnly && !t.IsPlatform {
			return false
		}
		return menu.Feature == "" || slices.Contains(features, menu.Feature)
	}, nil
}
