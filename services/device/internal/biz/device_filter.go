package biz

import (
	"context"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/dsl"
	"github.com/linxin2429/Starling/protocol/identity"
)

// 本文件是设备检索 DSL 的字段白名单与 group 的三条规则（设计第 5.5.2、5.5.4 节）：protocol/dsl 判定文法、上限、字段、运算符与
// 取值格式；too_many_groups、group_not_found、group_in_group_filter 需要查询分组，在 Parse 之后用 Walk 判定。设备列表、动态分组、
// 导出与设备集合解析共用同一张白名单。被拒的条件一律以 *dsl.Error 返回，由 service 层映射为 INVALID_ARGUMENT（field.filter）。

// DSL 的设备字段名（第 5.5.2 节）。
const (
	FilterFieldProductKey      = "product_key"
	FilterFieldDeviceName      = "device_name"
	FilterFieldDisplayName     = "display_name"
	FilterFieldState           = "state"
	FilterFieldTags            = "tags"
	FilterFieldGroup           = "group"
	FilterFieldDepartment      = "department"
	FilterFieldName            = "name"
	FilterFieldCreateTime      = "create_time"
	FilterFieldActivateTime    = "activate_time"
	FilterFieldFirmwareVersion = "firmware_version"
)

// 资源名字段的集合段。
const (
	groupCollection      = "deviceGroups"
	departmentCollection = "departments"
)

// group 的三条规则（protocol/dsl 之外，第 5.5.4 节）。
const (
	RuleTooManyGroups      = "too_many_groups"
	RuleGroupNotFound      = "group_not_found"
	RuleGroupInGroupFilter = "group_in_group_filter"
)

// FilterRules 是被拒的 DSL 可能的全部规则（iot_device_filter_rejections_total 的预置标签）。
var FilterRules = []string{
	dsl.RuleTooLong, dsl.RuleTooManyComparisons, dsl.RuleTooDeep, dsl.RuleValueTooLong, dsl.RuleSyntax,
	dsl.RuleUnknownField, dsl.RuleOperatorNotAllowed, dsl.RuleValueInvalid, dsl.RuleFieldUnavailable,
	RuleTooManyGroups, RuleGroupNotFound, RuleGroupInGroupFilter,
}

// group 引用的上限：每个条件至多 5 个 group 比较，内联动态分组的条件后合计比较至多 50 个。
const (
	MaxGroupRefs          = 5
	MaxInlinedComparisons = 50
)

// maxDisplayNameChars 是昵称的字符数上限（AIP-148，与 Device.display_name 一致）。
const maxDisplayNameChars = 64

var (
	equality   = []dsl.Op{dsl.OpEq, dsl.OpNe}
	comparison = []dsl.Op{dsl.OpLt, dsl.OpLe, dsl.OpGt, dsl.OpGe}
)

// deviceSchema 是设备字段白名单（第 5.5.2 节）。资源名字段用 Collection；productKey 与 deviceName 的字符集用 Validate。
var deviceSchema = &dsl.Schema{Fields: []dsl.Field{
	{Name: FilterFieldProductKey, Type: dsl.TypeText, Ops: equality, Validate: func(v dsl.Value) bool {
		return identity.ValidateProductKey(v.Text) == nil
	}},
	{Name: FilterFieldDeviceName, Type: dsl.TypeText, Ops: equality, Prefix: true, Validate: func(v dsl.Value) bool {
		if v.Prefix {
			return identity.ValidateDeviceNamePrefix(v.Text) == nil
		}
		return identity.ValidateDeviceName(v.Text) == nil
	}},
	{
		Name: FilterFieldDisplayName, Type: dsl.TypeText, Ops: []dsl.Op{dsl.OpEq}, Prefix: true,
		Validate: func(v dsl.Value) bool { return utf8.RuneCountInString(v.Text) <= maxDisplayNameChars },
	},
	{Name: FilterFieldState, Type: dsl.TypeEnum, Ops: equality, Enum: stateEnum()},
	{
		Name: FilterFieldTags, DynamicKey: true, Type: dsl.TypeText, Ops: []dsl.Op{dsl.OpEq, dsl.OpNe, dsl.OpHas},
		AllowAny: true,
	},
	{Name: FilterFieldGroup, Type: dsl.TypeUUID, Ops: []dsl.Op{dsl.OpEq}, Collection: groupCollection},
	{Name: FilterFieldDepartment, Type: dsl.TypeUUID, Ops: equality, Collection: departmentCollection},
	{Name: FilterFieldName, Type: dsl.TypeUUID, Ops: equality, Collection: DeviceCollection},
	{Name: FilterFieldCreateTime, Type: dsl.TypeTime, Ops: comparison},
	{Name: FilterFieldActivateTime, Type: dsl.TypeTime, Ops: comparison},
	{
		Name: FilterFieldFirmwareVersion, Type: dsl.TypeVersion, Ops: slices.Concat(equality, comparison),
		Unavailable: true,
	},
}}

// stateEnum 返回 state 字段的取值（Device.State 的枚举名，不含 UNSPECIFIED）。
func stateEnum() []string {
	out := make([]string, 0, len(States))
	for _, s := range States {
		out = append(out, s.String())
	}
	return out
}

// ParseDeviceFilter 按设备字段白名单解析条件，并判定 group 引用个数（too_many_groups）。空串或只含空白时返回 nil。
// 条件不合法时返回 *dsl.Error；group 是否存在、动态分组内联后的比较个数由 ResolveDeviceFilter 判定。
func ParseDeviceFilter(src string) (*dsl.Filter, error) {
	f, err := dsl.Parse(src, deviceSchema)
	if err != nil || f == nil {
		return nil, err
	}
	if c := groupCompares(f.Root); len(c) > MaxGroupRefs {
		return nil, &dsl.Error{
			Pos: c[MaxGroupRefs].Pos(), Rule: RuleTooManyGroups,
			Message: fmt.Sprintf("group 引用超过 %d 个", MaxGroupRefs),
		}
	}
	return f, nil
}

// ParseGroupFilter 解析动态分组的条件：与设备列表同一张白名单，但不允许 group 字段（group_in_group_filter，无递归）。
func ParseGroupFilter(src string) (*dsl.Filter, error) {
	f, err := dsl.Parse(src, deviceSchema)
	if err != nil || f == nil {
		return nil, err
	}
	if c := groupCompares(f.Root); len(c) > 0 {
		return nil, &dsl.Error{Pos: c[0].Pos(), Rule: RuleGroupInGroupFilter, Message: "动态分组的条件不能引用分组"}
	}
	return f, nil
}

// groupCompares 按源码顺序返回 group 字段的比较。
func groupCompares(root dsl.Expr) []*dsl.Compare {
	var out []*dsl.Compare
	dsl.Walk(root, func(e dsl.Expr) bool {
		if c, ok := e.(*dsl.Compare); ok && c.Field == FilterFieldGroup {
			out = append(out, c)
		}
		return true
	})
	return out
}

// FilterGroup 是条件引用的一个分组：静态分组编译为成员子查询，动态分组内联其条件（第 5.5.2 节）。
type FilterGroup struct {
	// Dynamic 为 true 表示动态分组。
	Dynamic bool
	// Expr 为动态分组已解析的条件；静态分组为 nil。
	Expr *dsl.Filter
}

// DeviceFilter 是解析并解析完引用的设备条件，可直接交给 data 编译。Expr 为 nil 表示不过滤。
type DeviceFilter struct {
	// Expr 为条件。
	Expr *dsl.Filter
	// Groups 为条件引用的分组。
	Groups map[uuid.UUID]FilterGroup
	// ProductIDs 为条件（含内联的动态分组条件）中 product_key 对应的产品 ID；没有产品状态行的 productKey 不在其中。
	ProductIDs map[string]uuid.UUID
}

// Canonical 返回条件的规范形式（分页令牌的 FilterHash 与导出任务保存的条件）。
func (f *DeviceFilter) Canonical() string {
	if f == nil {
		return ""
	}
	return f.Expr.String()
}

// ResolveDeviceFilter 解析条件引用的外部对象（在 refs 所属连接池的事务内调用）：分组不存在或已删除为 group_not_found，
// 动态分组内联后合计比较超过 50 个为 too_many_groups，再把全部 product_key 解析为产品 ID。f 为 nil 时返回不过滤的条件。
// 分组中保存的条件无法解析说明数据损坏，返回非 *dsl.Error 的错误。
func ResolveDeviceFilter(ctx context.Context, refs FilterRefRepo, tenantID uuid.UUID, f *dsl.Filter,
) (*DeviceFilter, error) {
	out := &DeviceFilter{Expr: f}
	if f == nil {
		return out, nil
	}
	compares := groupCompares(f.Root)
	if len(compares) > 0 {
		ids := make([]uuid.UUID, 0, len(compares))
		for _, c := range compares {
			ids = append(ids, groupID(c))
		}
		stored, err := refs.Groups(ctx, tenantID, ids)
		if err != nil {
			return nil, err
		}
		if out.Groups, err = inlineGroups(f, compares, stored); err != nil {
			return nil, err
		}
	}
	keys := productKeys(f.Root)
	for _, g := range out.Groups {
		if g.Dynamic {
			keys = append(keys, productKeys(g.Expr.Root)...)
		}
	}
	slices.Sort(keys)
	if keys = slices.Compact(keys); len(keys) > 0 {
		var err error
		if out.ProductIDs, err = refs.ProductIDs(ctx, tenantID, keys); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// inlineGroups 按源码顺序核对引用的分组并解析动态分组的条件，返回分组 ID → 分组。
func inlineGroups(f *dsl.Filter, compares []*dsl.Compare, stored map[uuid.UUID]StoredGroup,
) (map[uuid.UUID]FilterGroup, error) {
	out := make(map[uuid.UUID]FilterGroup, len(compares))
	total := f.Comparisons
	for _, c := range compares {
		id := groupID(c)
		s, ok := stored[id]
		if !ok {
			return nil, &dsl.Error{Pos: c.Pos(), Rule: RuleGroupNotFound, Message: "分组不存在"}
		}
		g, seen := out[id]
		if !seen {
			g = FilterGroup{Dynamic: s.Dynamic}
			if s.Dynamic {
				expr, err := ParseGroupFilter(s.Filter)
				if err != nil {
					return nil, fmt.Errorf("device: 分组 %s 保存的条件无法解析: %w", id, err)
				}
				if expr == nil {
					return nil, fmt.Errorf("device: 分组 %s 保存的条件为空", id)
				}
				g.Expr = expr
			}
			out[id] = g
		}
		if g.Dynamic {
			total += g.Expr.Comparisons - 1
		}
		if total > MaxInlinedComparisons {
			return nil, &dsl.Error{
				Pos: c.Pos(), Rule: RuleTooManyGroups,
				Message: fmt.Sprintf("内联动态分组的条件后比较超过 %d 个", MaxInlinedComparisons),
			}
		}
	}
	return out, nil
}

// groupID 返回 group 比较引用的分组 ID（取值已由 Schema 校验为 deviceGroups/<小写 UUID>，解析不会失败；
// 万一失败返回 uuid.Nil，按分组不存在处理）。
func groupID(c *dsl.Compare) uuid.UUID {
	id, err := uuid.Parse(c.Value.Text[len(groupCollection)+1:])
	if err != nil {
		return uuid.Nil
	}
	return id
}

// productKeys 返回条件中 product_key 比较的取值（可能重复）。
func productKeys(root dsl.Expr) []string {
	var out []string
	dsl.Walk(root, func(e dsl.Expr) bool {
		if c, ok := e.(*dsl.Compare); ok && c.Field == FilterFieldProductKey {
			out = append(out, c.Value.Text)
		}
		return true
	})
	return out
}
