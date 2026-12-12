package service

import (
	"strings"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// menuNamePrefix 是菜单资源名前缀（menus/{code}，code 为目录编码）。
const menuNamePrefix = "menus/"

// menuKinds 是菜单节点类型的领域值与 API 枚举的对应。
var menuKinds = map[biz.MenuKind]iamv1.Menu_Kind{
	biz.MenuDirectory: iamv1.Menu_KIND_DIRECTORY,
	biz.MenuPage:      iamv1.Menu_KIND_PAGE,
	biz.MenuAction:    iamv1.Menu_KIND_ACTION,
}

// MenuToProto 把菜单节点转换为 API 表示；显示名按语言 lang 取中文或英文。
func MenuToProto(m *biz.Menu, lang string) *iamv1.Menu {
	out := &iamv1.Menu{
		Name: menuNamePrefix + m.Code, Kind: menuKinds[m.Kind], DisplayName: m.Name.In(lang),
		Permission: m.Permission, Path: m.Path, Icon: m.Icon, SortOrder: m.SortOrder, PlatformOnly: m.PlatformOnly,
		Feature: m.Feature,
	}
	if m.Parent != "" {
		out.Parent = menuNamePrefix + m.Parent
	}
	return out
}

// menuParseName 解析菜单资源名，返回目录编码；格式非法时按「不存在」处理。
func menuParseName(name string) (string, error) {
	code, ok := strings.CutPrefix(name, menuNamePrefix)
	if !ok || code == "" {
		return "", biz.ErrMenuNotFound.WithMetadata("menu", name)
	}
	return code, nil
}

// menuFilterFields 是 ListMenus 的可过滤字段（proto 方法注释）：kind 取枚举名（如 KIND_PAGE），parent 取上级资源名，
// 空串表示顶层节点。两者都只支持 = 与 !=。
var menuFilterFields = map[string]listing.FilterField{
	"kind":   {},
	"parent": {},
}

// menuMatcher 把过滤条件转换为菜单节点的判定函数（条件之间为 AND）；取值非法时返回 field.filter 错误。
func menuMatcher(conds []listing.FilterCondition) (func(*biz.Menu) bool, error) {
	preds := make([]func(*biz.Menu) bool, 0, len(conds))
	for _, c := range conds {
		eq, err := menuEquals(c)
		if err != nil {
			return nil, err
		}
		if c.Op == listing.OpNe {
			preds = append(preds, func(m *biz.Menu) bool { return !eq(m) })
		} else {
			preds = append(preds, eq)
		}
	}
	return func(m *biz.Menu) bool {
		for _, p := range preds {
			if !p(m) {
				return false
			}
		}
		return true
	}, nil
}

// menuEquals 返回条件「字段 = 值」的判定函数。
func menuEquals(c listing.FilterCondition) (func(*biz.Menu) bool, error) {
	if c.Field == "kind" {
		for k, v := range menuKinds {
			if v.String() == c.Value {
				return func(m *biz.Menu) bool { return m.Kind == k }, nil
			}
		}
		return nil, biz.InvalidField("filter", "字段 kind 的取值非法")
	}
	parent := ""
	if c.Value != "" {
		code, ok := strings.CutPrefix(c.Value, menuNamePrefix)
		if !ok || code == "" {
			return nil, biz.InvalidField("filter", "字段 parent 的取值非法")
		}
		parent = code
	}
	return func(m *biz.Menu) bool { return m.Parent == parent }, nil
}
