package biz

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"

	"github.com/linxin2429/Starling/pkg/authz"
)

// 平台目录（设计文档第 5.3、9.5 节）：菜单树（含权限码）、内置角色模板与套餐，随平台版本发布，由 data/catalog 从内嵌
// YAML 加载。内置角色的权限由目录同步写入各租户的 role_permission，所有副本都从库中读取权限。

// I18nText 是中英文文本。
type I18nText struct {
	Zh string
	En string
}

// In 按语言返回文本：语言以 en 开头时取英文（英文为空时回退中文），否则取中文。
func (t I18nText) In(lang string) string {
	if len(lang) >= 2 && lang[:2] == "en" && t.En != "" {
		return t.En
	}
	return t.Zh
}

// DataScope 是角色的数据范围（数值与 principal.DataScope、iamv1.DataScope 一致）。
type DataScope int

// 数据范围。
const (
	DataScopeUnspecified DataScope = iota
	DataScopeAll
	DataScopeDepartmentAndBelow
	DataScopeDepartment
	DataScopeSelf
	DataScopeCustom
)

// dataScopeNames 是数据范围的存储值（role.data_scope）。
var dataScopeNames = map[DataScope]string{
	DataScopeAll:                "all",
	DataScopeDepartmentAndBelow: "department_and_below",
	DataScopeDepartment:         "department",
	DataScopeSelf:               "self",
	DataScopeCustom:             "custom",
}

// String 返回存储值；未指定时为空串。
func (s DataScope) String() string { return dataScopeNames[s] }

// ParseDataScope 解析存储值。
func ParseDataScope(v string) (DataScope, bool) {
	for k, name := range dataScopeNames {
		if name == v {
			return k, true
		}
	}
	return DataScopeUnspecified, false
}

// MenuKind 是菜单节点类型。
type MenuKind int

// 菜单节点类型。
const (
	MenuDirectory MenuKind = iota + 1
	MenuPage
	MenuAction
)

// Menu 是菜单节点。
type Menu struct {
	// Code 为稳定编码（资源名 menus/{code}）。
	Code string
	// Parent 为上级节点编码；顶层为空。
	Parent string
	// Kind 为节点类型。
	Kind MenuKind
	// Name 为显示名。
	Name I18nText
	// Permission 为权限码；目录节点为空。
	Permission string
	// Path 为前端路由（页面节点）。
	Path string
	// Icon 为图标名。
	Icon string
	// SortOrder 为同级排序号。
	SortOrder int32
	// PlatformOnly 表示平台专用（只对平台租户可见，其权限不能授予普通租户）；继承自上级。
	PlatformOnly bool
	// Feature 为依赖的功能编码；继承自上级。
	Feature string
	// Depth 为层级，顶层为 1。
	Depth int
}

// RoleTemplate 是内置角色模板。
type RoleTemplate struct {
	// Code 为模板编码（内置角色的 code）。
	Code string
	// Platform 为 true 表示只用于平台租户，否则只用于普通租户。
	Platform bool
	// Name、Description 为显示名与描述。
	Name, Description I18nText
	// DataScope 为数据范围。
	DataScope DataScope
	// Assignable 为 false 表示不能经任何 API 分配（platform_super_admin，只由 bootstrap 产生）。
	Assignable bool
	// Permissions 为权限模式。
	Permissions []string
}

// Plan 是套餐。
type Plan struct {
	// Code 为套餐编码（资源名 plans/{code}）。
	Code string
	// Name、Description 为显示名与描述。
	Name, Description I18nText
	// DefaultStorageTier 为默认存储档位。
	DefaultStorageTier StorageTier
	// Features 为默认开通的功能。
	Features []string
	// Quotas 为完整的套餐默认限额。
	Quotas map[string]int64
	// Internal 为 true 表示内部套餐（平台租户使用），不出现在套餐列表中，不能分配给普通租户。
	Internal bool
}

func (p Plan) clone() Plan {
	p.Quotas = maps.Clone(p.Quotas)
	p.Features = slices.Clone(p.Features)
	return p
}

// Feature 是功能编码。
type Feature struct {
	// Code 为功能编码。
	Code string
	// Name 为显示名。
	Name I18nText
}

// Catalog 是加载并校验后的平台目录，不可变，可并发使用。
type Catalog struct {
	version     int
	menus       []Menu
	menuByCode  map[string]*Menu
	templates   []RoleTemplate
	templateIdx map[string]*RoleTemplate
	plans       []Plan
	planIdx     map[string]*Plan
	features    []Feature
	featureIdx  map[string]*Feature
	platformSet *authz.Set // 平台专用节点的权限码
}

var (
	menuCodePattern = regexp.MustCompile(`^[a-z][a-z0-9-]{1,63}$`)
	codePattern     = regexp.MustCompile(`^[a-z][a-z0-9_]{1,31}$`)
	roleCodePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{1,63}$`)
)

// maxMenuDepth 是菜单树的最大层级。
const maxMenuDepth = 5

// NewCatalog 校验目录并建立索引：编码唯一且合法、上级存在且无环、页面与操作节点有合法的权限码、
// 模板与套餐引用的功能存在、权限模式合法；平台专用与功能依赖沿树向下继承。menus 按父节点在前的顺序给出。
func NewCatalog(version int, menus []Menu, templates []RoleTemplate, plans []Plan, features []Feature,
) (*Catalog, error) {
	if version <= 0 || version > math.MaxInt32 {
		return nil, errors.New("catalog: catalog_version 须为 1 至 2147483647 的整数")
	}
	c := &Catalog{
		version: version, menuByCode: map[string]*Menu{}, templateIdx: map[string]*RoleTemplate{},
		planIdx: map[string]*Plan{}, featureIdx: map[string]*Feature{},
	}
	if err := c.addFeatures(features); err != nil {
		return nil, err
	}
	if err := c.addMenus(menus); err != nil {
		return nil, err
	}
	if err := c.addTemplates(templates); err != nil {
		return nil, err
	}
	if err := c.addPlans(plans); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Catalog) addFeatures(features []Feature) error {
	c.features = slices.Clone(features)
	for i := range c.features {
		f := &c.features[i]
		if !codePattern.MatchString(f.Code) || c.featureIdx[f.Code] != nil {
			return fmt.Errorf("catalog: 功能编码 %q 非法或重复", f.Code)
		}
		c.featureIdx[f.Code] = f
	}
	return nil
}

func (c *Catalog) addMenus(menus []Menu) error {
	c.menus = make([]Menu, 0, len(menus))
	var platform []string
	for i := range menus {
		m := menus[i]
		if !menuCodePattern.MatchString(m.Code) || c.menuByCode[m.Code] != nil {
			return fmt.Errorf("catalog: 菜单编码 %q 非法或重复", m.Code)
		}
		m.Depth = 1
		if m.Parent != "" {
			parent := c.menuByCode[m.Parent]
			if parent == nil {
				return fmt.Errorf("catalog: 菜单 %s 的上级 %s 不存在或排在其后", m.Code, m.Parent)
			}
			if parent.Kind == MenuAction {
				return fmt.Errorf("catalog: 菜单 %s 的上级 %s 是操作节点", m.Code, m.Parent)
			}
			m.Depth = parent.Depth + 1
			m.PlatformOnly = m.PlatformOnly || parent.PlatformOnly
			m.Feature = cmp.Or(m.Feature, parent.Feature)
		}
		if err := c.validateMenu(&m); err != nil {
			return err
		}
		if m.PlatformOnly && m.Permission != "" {
			platform = append(platform, m.Permission)
		}
		c.menus = append(c.menus, m)
		c.menuByCode[m.Code] = &c.menus[len(c.menus)-1]
	}
	set, err := authz.NewSet(platform...)
	if err != nil {
		return fmt.Errorf("catalog: %w", err)
	}
	c.platformSet = set
	return nil
}

func (c *Catalog) validateMenu(m *Menu) error {
	switch {
	case m.Depth > maxMenuDepth:
		return fmt.Errorf("catalog: 菜单 %s 超过 %d 层", m.Code, maxMenuDepth)
	case m.Name.Zh == "" || m.Name.En == "":
		return fmt.Errorf("catalog: 菜单 %s 缺少中英文名称", m.Code)
	case m.Feature != "" && c.featureIdx[m.Feature] == nil:
		return fmt.Errorf("catalog: 菜单 %s 引用了不存在的功能 %s", m.Code, m.Feature)
	}
	switch m.Kind {
	case MenuDirectory:
		if m.Permission != "" {
			return fmt.Errorf("catalog: 目录节点 %s 不能有权限码", m.Code)
		}
	case MenuPage, MenuAction:
		if _, err := authz.Parse(m.Permission); err != nil {
			return fmt.Errorf("catalog: 菜单 %s 的权限码: %w", m.Code, err)
		}
	default:
		return fmt.Errorf("catalog: 菜单 %s 的类型非法", m.Code)
	}
	return nil
}

func (c *Catalog) addTemplates(templates []RoleTemplate) error {
	c.templates = slices.Clone(templates)
	for i := range c.templates {
		t := &c.templates[i]
		if !roleCodePattern.MatchString(t.Code) || c.templateIdx[t.Code] != nil {
			return fmt.Errorf("catalog: 模板编码 %q 非法或重复", t.Code)
		}
		if t.DataScope == DataScopeUnspecified || t.DataScope == DataScopeCustom {
			return fmt.Errorf("catalog: 模板 %s 的数据范围必须是 all / department_and_below / department / self", t.Code)
		}
		if len(t.Permissions) == 0 || t.Name.Zh == "" || t.Name.En == "" {
			return fmt.Errorf("catalog: 模板 %s 缺少权限或中英文名称", t.Code)
		}
		for _, p := range t.Permissions {
			if _, err := authz.ParsePattern(p); err != nil {
				return fmt.Errorf("catalog: 模板 %s 的权限: %w", t.Code, err)
			}
			if !t.Platform && c.MatchesPlatformOnly(p) {
				return fmt.Errorf("catalog: 普通租户模板 %s 含平台专用权限 %s", t.Code, p)
			}
		}
		c.templateIdx[t.Code] = t
	}
	return nil
}

func (c *Catalog) addPlans(plans []Plan) error {
	c.plans = make([]Plan, len(plans))
	for i := range c.plans {
		c.plans[i] = plans[i].clone()
		p := &c.plans[i]
		if !codePattern.MatchString(p.Code) || c.planIdx[p.Code] != nil {
			return fmt.Errorf("catalog: 套餐编码 %q 非法或重复", p.Code)
		}
		if !p.DefaultStorageTier.Valid() {
			return fmt.Errorf("catalog: 套餐 %s 的默认档位非法", p.Code)
		}
		for _, f := range p.Features {
			if c.featureIdx[f] == nil {
				return fmt.Errorf("catalog: 套餐 %s 引用了不存在的功能 %s", p.Code, f)
			}
		}
		c.planIdx[p.Code] = p
	}
	return nil
}

// Version 返回目录版本（catalog_version）。
func (c *Catalog) Version() int { return c.version }

// Menus 返回全部菜单节点（父节点在前）。
func (c *Catalog) Menus() []Menu { return slices.Clone(c.menus) }

// Menu 返回菜单节点。
func (c *Catalog) Menu(code string) (Menu, bool) {
	m, ok := c.menuByCode[code]
	if !ok {
		return Menu{}, false
	}
	return *m, true
}

// Templates 返回全部角色模板。
func (c *Catalog) Templates() []RoleTemplate { return slices.Clone(c.templates) }

// Template 返回角色模板。
func (c *Catalog) Template(code string) (RoleTemplate, bool) {
	t, ok := c.templateIdx[code]
	if !ok {
		return RoleTemplate{}, false
	}
	return *t, true
}

// TemplatesFor 返回适用于平台租户（platform 为 true）或普通租户的模板。
func (c *Catalog) TemplatesFor(platform bool) []RoleTemplate {
	var out []RoleTemplate
	for i := range c.templates {
		if c.templates[i].Platform == platform {
			out = append(out, c.templates[i])
		}
	}
	return out
}

// Plans 返回套餐；includeInternal 为 false 时不含内部套餐。
func (c *Catalog) Plans(includeInternal bool) []Plan {
	var out []Plan
	for i := range c.plans {
		if includeInternal || !c.plans[i].Internal {
			out = append(out, c.plans[i].clone())
		}
	}
	return out
}

// Plan 返回套餐。
func (c *Catalog) Plan(code string) (Plan, bool) {
	p, ok := c.planIdx[code]
	if !ok {
		return Plan{}, false
	}
	return p.clone(), true
}

// Features 返回全部功能。
func (c *Catalog) Features() []Feature { return slices.Clone(c.features) }

// Feature 返回功能。
func (c *Catalog) Feature(code string) (Feature, bool) {
	f, ok := c.featureIdx[code]
	if !ok {
		return Feature{}, false
	}
	return *f, true
}

// MatchesPlatformOnly 判断权限模式是否匹配任何平台专用权限码（普通租户的角色不得授予这类模式，如 *、iam:*:*、iam:tenant:*）。
func (c *Catalog) MatchesPlatformOnly(pattern string) bool {
	p, err := authz.ParsePattern(pattern)
	if err != nil {
		return false
	}
	for _, q := range c.platformSet.Patterns() {
		if p.Covers(q) {
			return true
		}
	}
	return false
}

// PlatformOnlyPermissions 返回平台专用节点的权限码。
func (c *Catalog) PlatformOnlyPermissions() []string {
	pats := c.platformSet.Patterns()
	out := make([]string, 0, len(pats))
	for _, p := range pats {
		out = append(out, p.String())
	}
	return out
}
