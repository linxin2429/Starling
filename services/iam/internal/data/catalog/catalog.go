// Package catalog 加载 iam 内嵌的平台目录（设计文档第 9.5 节）：菜单树、内置角色模板（带 catalog_version）与套餐。
// 目录随二进制发布、只读；结构与一致性由 biz.NewCatalog 与本包测试保证。
package catalog

import (
	"bytes"
	"crypto/sha256"
	_ "embed" // 内嵌目录 YAML
	"encoding/hex"
	"fmt"

	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

var (
	//go:embed menus.yaml
	menusYAML []byte
	//go:embed role_templates.yaml
	templatesYAML []byte
	//go:embed plans.yaml
	plansYAML []byte
)

type text struct {
	Zh string `yaml:"zh"`
	En string `yaml:"en"`
}

func (t text) biz() biz.I18nText { return biz.I18nText{Zh: t.Zh, En: t.En} }

type menuNode struct {
	Code         string     `yaml:"code"`
	Kind         string     `yaml:"kind"`
	Name         text       `yaml:"name"`
	Permission   string     `yaml:"permission"`
	Path         string     `yaml:"path"`
	Icon         string     `yaml:"icon"`
	SortOrder    int32      `yaml:"sort_order"`
	PlatformOnly bool       `yaml:"platform_only"`
	Feature      string     `yaml:"feature"`
	Children     []menuNode `yaml:"children"`
}

type menusFile struct {
	Menus []menuNode `yaml:"menus"`
}

type template struct {
	Code        string   `yaml:"code"`
	Scope       string   `yaml:"scope"`
	Name        text     `yaml:"name"`
	Description text     `yaml:"description"`
	DataScope   string   `yaml:"data_scope"`
	Assignable  bool     `yaml:"assignable"`
	Permissions []string `yaml:"permissions"`
}

type templatesFile struct {
	CatalogVersion int        `yaml:"catalog_version"`
	Templates      []template `yaml:"templates"`
}

type plan struct {
	Code               string                `yaml:"code"`
	Name               text                  `yaml:"name"`
	Description        text                  `yaml:"description"`
	DefaultStorageTier string                `yaml:"default_storage_tier"`
	Features           []string              `yaml:"features"`
	Internal           bool                  `yaml:"internal"`
	Quotas             map[string]quotaValue `yaml:"quotas"`
}

type quotaValue int64

// YAML 解码到 int64 会截断浮点数，目录只接受整数。
func (q *quotaValue) UnmarshalYAML(n *yaml.Node) error {
	if n.ShortTag() != "!!int" {
		return fmt.Errorf("第 %d 行的限额须为整数", n.Line)
	}
	return n.Decode((*int64)(q))
}

type feature struct {
	Code string `yaml:"code"`
	Name text   `yaml:"name"`
}

type plansFile struct {
	Features []feature `yaml:"features"`
	Plans    []plan    `yaml:"plans"`
}

var menuKinds = map[string]biz.MenuKind{
	"directory": biz.MenuDirectory, "page": biz.MenuPage, "action": biz.MenuAction,
}

// Load 解析并校验内嵌目录。
func Load() (*biz.Catalog, error) {
	var mf menusFile
	if err := decode(menusYAML, &mf); err != nil {
		return nil, fmt.Errorf("catalog: menus.yaml: %w", err)
	}
	var tf templatesFile
	if err := decode(templatesYAML, &tf); err != nil {
		return nil, fmt.Errorf("catalog: role_templates.yaml: %w", err)
	}
	var pf plansFile
	if err := decode(plansYAML, &pf); err != nil {
		return nil, fmt.Errorf("catalog: plans.yaml: %w", err)
	}
	menus, err := flatten(mf.Menus, "", nil)
	if err != nil {
		return nil, err
	}
	templates, err := convertTemplates(tf.Templates)
	if err != nil {
		return nil, err
	}
	plans, err := convertPlans(pf.Plans)
	if err != nil {
		return nil, err
	}
	features := make([]biz.Feature, 0, len(pf.Features))
	for _, f := range pf.Features {
		features = append(features, biz.Feature{Code: f.Code, Name: f.Name.biz()})
	}
	return biz.NewCatalog(tf.CatalogVersion, menus, templates, plans, features)
}

// decode 严格解析 YAML（未知字段即报错，防止拼写错误被静默忽略）。
func decode(data []byte, v any) error {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	return dec.Decode(v)
}

// flatten 把菜单树展开为父节点在前的列表。
func flatten(nodes []menuNode, parent string, out []biz.Menu) ([]biz.Menu, error) {
	for i := range nodes {
		n := &nodes[i]
		kind, ok := menuKinds[n.Kind]
		if !ok {
			return nil, fmt.Errorf("catalog: 菜单 %s 的类型 %q 非法", n.Code, n.Kind)
		}
		out = append(out, biz.Menu{
			Code: n.Code, Parent: parent, Kind: kind, Name: n.Name.biz(), Permission: n.Permission, Path: n.Path,
			Icon: n.Icon, SortOrder: n.SortOrder, PlatformOnly: n.PlatformOnly, Feature: n.Feature,
		})
		var err error
		if out, err = flatten(n.Children, n.Code, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func convertTemplates(in []template) ([]biz.RoleTemplate, error) {
	out := make([]biz.RoleTemplate, 0, len(in))
	for i := range in {
		t := &in[i]
		scope, ok := biz.ParseDataScope(t.DataScope)
		if !ok {
			return nil, fmt.Errorf("catalog: 模板 %s 的数据范围 %q 非法", t.Code, t.DataScope)
		}
		if t.Scope != "platform" && t.Scope != "tenant" {
			return nil, fmt.Errorf("catalog: 模板 %s 的 scope %q 非法（platform / tenant）", t.Code, t.Scope)
		}
		out = append(out, biz.RoleTemplate{
			Code: t.Code, Platform: t.Scope == "platform", Name: t.Name.biz(), Description: t.Description.biz(),
			DataScope: scope, Assignable: t.Assignable, Permissions: t.Permissions,
		})
	}
	return out, nil
}

func convertPlans(in []plan) ([]biz.Plan, error) {
	out := make([]biz.Plan, 0, len(in))
	for i := range in {
		p := &in[i]
		tier, ok := biz.ParseStorageTier(p.DefaultStorageTier)
		if !ok {
			return nil, fmt.Errorf("catalog: 套餐 %s 的默认档位 %q 非法", p.Code, p.DefaultStorageTier)
		}
		limits := make(map[string]int64, len(p.Quotas))
		for k, v := range p.Quotas {
			limits[k] = int64(v)
		}
		if err := quota.ValidatePlan(limits); err != nil {
			return nil, fmt.Errorf("catalog: 套餐 %s 的配额非法: %w", p.Code, err)
		}
		out = append(out, biz.Plan{
			Code: p.Code, Name: p.Name.biz(), Description: p.Description.biz(), DefaultStorageTier: tier,
			Features: p.Features, Internal: p.Internal, Quotas: limits,
		})
	}
	return out, nil
}

// TemplatesDigest 返回角色模板内容（不含 catalog_version）的 SHA-256：模板变化而版本未递增时，
// catalog_test.go 的版本登记表校验失败。
func TemplatesDigest() (string, error) {
	return templatesDigest(templatesYAML)
}

func templatesDigest(raw []byte) (string, error) {
	var tf templatesFile
	if err := decode(raw, &tf); err != nil {
		return "", err
	}
	canonical, err := yaml.Marshal(tf.Templates)
	if err != nil {
		return "", fmt.Errorf("catalog: %w", err)
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}
