package biz

import (
	"bytes"
	"context"
	"log/slog"
	"slices"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/log"
)

// 本文件实现数据范围合成（设计文档第 8.4 节六条规则）：把主体全部角色的数据范围叠加为令牌的 ds / orgs。
// 令牌只依赖「角色定义 + 本人部门」，部门树结构变化不会让令牌内容过期。用户以本人部门计算；应用的「本部门」类
// 以负责人所在部门计算，SELF 以应用自身计算（T4 签发与 T5 AK 解析复用）。

// MaxScopeOrgs 是合成结果 orgs 的上限（令牌大小预算，与单个角色的自定义部门上限一致）。
const MaxScopeOrgs = 50

// RoleScope 是参与合成的一个角色的数据范围（Role.ScopeSpec）。
type RoleScope struct {
	Scope DataScope
	// Departments 为自定义部门（只在 Scope 为 DataScopeCustom 时使用）。
	Departments []uuid.UUID
}

// DataScopeInput 是数据范围合成的输入。
type DataScopeInput struct {
	// Roles 为主体全部角色的数据范围。
	Roles []RoleScope
	// Home 为本人部门（应用为负责人部门）；nil 表示没有部门。
	Home *Department
	// Departments 为自定义部门的现存记录（按 ID 索引，用 DepartmentRepo.GetDepartments 读取 CustomDepartmentIDs 的结果）；
	// 不在其中的自定义部门视为已删除，被忽略。只有子树判定（规则 3）需要 Path。
	Departments map[uuid.UUID]*Department
}

// ComposedScope 是合成结果（令牌的 ds / orgs）。
type ComposedScope struct {
	// Scope 为 DataScopeAll、DataScopeDepartmentAndBelow、DataScopeDepartment、DataScopeCustom 或 DataScopeSelf。
	Scope DataScope
	// Orgs 为部门 ID（按 ID 升序，≤ MaxScopeOrgs）；ALL / SELF 时为空。Scope 为 DataScopeDepartment 且 Orgs 为空时
	// 什么都看不到（fail closed，规则 6）。
	Orgs []uuid.UUID
	// Truncated 为 true 表示合成时丢弃了部门（规则 3 的子树外部门，或规则 4 超过上限）。
	Truncated bool
}

// CustomDepartmentIDs 返回 roles 中自定义部门的并集（升序），供调用方读取 DataScopeInput.Departments。
func CustomDepartmentIDs(roles []RoleScope) []uuid.UUID {
	var ids []uuid.UUID
	for _, r := range roles {
		if r.Scope == DataScopeCustom {
			ids = append(ids, r.Departments...)
		}
	}
	return sortedUnique(ids)
}

// ComposeDataScope 按设计第 8.4 节合成数据范围：
//
//  1. 任一角色为 all → ALL；
//  2. 否则计算 roots（存在 department_and_below 时为 {本人部门}）、exact（存在 department 时为 {本人部门}）、
//     custom（全部 custom 角色的现存部门并集）；
//  3. roots 非空 → ORG_AND_BELOW，orgs = roots；exact ∪ custom 中落在 roots 子树内的已被覆盖，子树外的丢弃（Truncated）；
//  4. roots 为空且 exact ∪ custom 非空 → 只有 exact 时 ORG，否则 CUSTOM；orgs 超过 50 个时按 ID 排序取前 50 个（Truncated）；
//  5. 只有 self 角色（没有任何部门类角色）→ SELF；self 与部门类（department、department_and_below、custom）同时存在时
//     以部门类为准，即使部门类没有贡献部门（没有本人部门、自定义部门都已删除）也不回落到 SELF；
//  6. 没有本人部门时 department / department_and_below 不贡献部门；结果为空集时 ORG + 空 orgs（什么都看不到）。
func ComposeDataScope(in DataScopeInput) ComposedScope {
	k := collectScopeKinds(in)
	if k.all {
		return ComposedScope{Scope: DataScopeAll}
	}
	home := in.Home
	if home != nil && k.below {
		outside := func(id uuid.UUID) bool { return !home.Contains(in.Departments[id]) }
		truncated := slices.ContainsFunc(k.custom, outside)
		return ComposedScope{Scope: DataScopeDepartmentAndBelow, Orgs: []uuid.UUID{home.ID}, Truncated: truncated}
	}
	orgs := k.custom
	if home != nil && k.exact {
		orgs = sortedUnique(append(slices.Clone(k.custom), home.ID))
	}
	switch {
	case !k.departmental() && k.self:
		return ComposedScope{Scope: DataScopeSelf}
	case len(orgs) == 0:
		return ComposedScope{Scope: DataScopeDepartment}
	}
	out := ComposedScope{Scope: DataScopeCustom, Orgs: orgs}
	if len(k.custom) == 0 {
		out.Scope = DataScopeDepartment
	}
	if len(orgs) > MaxScopeOrgs {
		out.Orgs, out.Truncated = orgs[:MaxScopeOrgs], true
	}
	return out
}

// scopeKinds 是全部角色数据范围的汇总。
type scopeKinds struct {
	all, below, exact, self bool
	// customRole 表示存在 custom 角色（不论其部门是否仍然存在）。
	customRole bool
	// custom 为自定义角色的现存部门并集（升序）。
	custom []uuid.UUID
}

// departmental 判断是否存在部门类角色（department、department_and_below、custom）；存在时 self 不参与合成。
func (k scopeKinds) departmental() bool { return k.below || k.exact || k.customRole }

func collectScopeKinds(in DataScopeInput) scopeKinds {
	var k scopeKinds
	for _, r := range in.Roles {
		switch r.Scope {
		case DataScopeAll:
			k.all = true
		case DataScopeDepartmentAndBelow:
			k.below = true
		case DataScopeDepartment:
			k.exact = true
		case DataScopeSelf:
			k.self = true
		case DataScopeCustom:
			k.customRole = true
			for _, id := range r.Departments {
				if _, ok := in.Departments[id]; ok {
					k.custom = append(k.custom, id)
				}
			}
		default: // 未指定的数据范围不贡献任何部门
		}
	}
	k.custom = sortedUnique(k.custom)
	return k
}

// DataScopeMetrics 记录数据范围合成的收窄（data.Metrics 实现 iot_iam_data_scope_truncated_total）。
type DataScopeMetrics interface {
	DataScopeTruncated()
}

// DataScopeComposer 合成数据范围，收窄时记 WARN 日志与指标（宁缺勿滥，规则 3、4）。可并发使用。
type DataScopeComposer struct {
	metrics DataScopeMetrics
}

// NewDataScopeComposer 创建合成器；metrics 为 nil 时不记指标。
func NewDataScopeComposer(metrics DataScopeMetrics) *DataScopeComposer {
	return &DataScopeComposer{metrics: metrics}
}

// Compose 合成数据范围（见 ComposeDataScope）；subject 为日志中标识主体的值（如 user:<id>、app:<id>）。
func (c *DataScopeComposer) Compose(ctx context.Context, subject string, in DataScopeInput) ComposedScope {
	out := ComposeDataScope(in)
	if out.Truncated {
		if c.metrics != nil {
			c.metrics.DataScopeTruncated()
		}
		log.From(ctx).WarnContext(ctx, "数据范围合成时收窄", slog.String("subject", subject),
			slog.Int("data_scope", int(out.Scope)), slog.Int("orgs", len(out.Orgs)))
	}
	return out
}

// sortedUnique 返回按 ID 升序去重后的新切片。
func sortedUnique(ids []uuid.UUID) []uuid.UUID {
	if len(ids) == 0 {
		return nil
	}
	out := slices.Clone(ids)
	slices.SortFunc(out, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	return slices.Compact(out)
}
