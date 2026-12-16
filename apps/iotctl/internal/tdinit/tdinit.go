// Package tdinit 是 TDengine 库参数的版本化脚本（TD-06～TD-09）：按 profile 生成库计划，
// 经 pkg/tdx 的 EnsureDatabase 幂等创建。库已存在时不修改参数（建库后调整代价很高，TD-08），
// 只比对差异并报告，由运维评估后通过新版本的计划与改动记录处理。
package tdinit

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/linxin2429/Starling/pkg/tdx"
)

// PlanVersion 是库计划的版本。修改库清单或默认参数时递增，并写改动记录（TD-09）。
const PlanVersion = "v1"

// walLevel 是全部库的 WAL 级别（TD-08，ADR-0019）。
const walLevel = 2

// Profile 是按环境区分的库参数。
type Profile struct {
	// Name 为 profile 名称：dev 或 prod。
	Name string
	// Replica 为副本数：开发单节点 1，生产 3（TD-07）。
	Replica int
	// VGroups 为每个库的 vgroup 数，0 表示 TDengine 默认值（TD-08：按 dnode 数 × 单 dnode 核数初估，以压测校准）。
	VGroups int
	// CacheSizeMB 为设备库每个 vnode 的最新值缓存大小，0 表示默认值。
	CacheSizeMB int
}

// ProfileByName 返回内置 profile：dev（REPLICA 1）或 prod（REPLICA 3）。
func ProfileByName(name string) (Profile, error) {
	switch name {
	case "dev":
		return Profile{Name: "dev", Replica: 1}, nil
	case "prod":
		return Profile{Name: "prod", Replica: 3}, nil
	default:
		return Profile{}, fmt.Errorf("tdinit: 未知的 profile %q（可选 dev、prod）", name)
	}
}

// dbSpec 是计划中一个库的固定参数（TD-06 的库清单）。
type dbSpec struct {
	name     string
	keep     int
	duration int
	device   bool // 设备数据库：开启 CACHEMODEL 'both' 与 CACHESIZE
}

// specs 是 TD-06 规定的库清单。DURATION 满足 KEEP ≥ 3 × DURATION（TD-07）。
var specs = []dbSpec{
	{name: "iot_d30", keep: 30, duration: 10, device: true},
	{name: "iot_d90", keep: 90, duration: 10, device: true},
	{name: "iot_d365", keep: 365, duration: 30, device: true},
	{name: "iot_d1095", keep: 1095, duration: 60, device: true},
	{name: "iot_trace", keep: 15, duration: 1},
	{name: "iot_ops", keep: 400, duration: 30},
	{name: "iot_rollup", keep: 3650, duration: 90},
}

// Plan 返回 profile 对应的建库参数，按 TD-06 的库清单顺序排列。
func Plan(p Profile) []tdx.DatabaseOptions {
	out := make([]tdx.DatabaseOptions, 0, len(specs))
	for _, s := range specs {
		o := tdx.DatabaseOptions{
			Name: s.name, KeepDays: s.keep, DurationDays: s.duration, Replica: p.Replica, Precision: "ms",
			VGroups: p.VGroups, WALLevel: walLevel,
		}
		if s.device {
			o.CacheModel = tdx.CacheModelBoth
			o.CacheSizeMB = p.CacheSizeMB
		}
		out = append(out, o)
	}
	return out
}

// Filter 只保留 names 中列出的库；names 为空时返回全部。名称不在计划中时返回错误。
func Filter(plan []tdx.DatabaseOptions, names []string) ([]tdx.DatabaseOptions, error) {
	if len(names) == 0 {
		return plan, nil
	}
	var out []tdx.DatabaseOptions
	for _, n := range names {
		i := slices.IndexFunc(plan, func(o tdx.DatabaseOptions) bool { return o.Name == n })
		if i < 0 {
			return nil, fmt.Errorf("tdinit: 库 %q 不在计划中", n)
		}
		out = append(out, plan[i])
	}
	return out, nil
}

// Describe 以 SQL 形式描述建库参数（只用于 --dry-run 展示；实际执行由 pkg/tdx 生成语句）。
func Describe(o tdx.DatabaseOptions) string {
	var sb strings.Builder
	sb.WriteString("CREATE DATABASE IF NOT EXISTS " + o.Name)
	fmt.Fprintf(&sb, " KEEP %dd DURATION %dd", o.KeepDays, o.DurationDays)
	if o.Replica > 0 {
		fmt.Fprintf(&sb, " REPLICA %d", o.Replica)
	}
	fmt.Fprintf(&sb, " PRECISION '%s'", o.Precision)
	if o.CacheModel != "" {
		fmt.Fprintf(&sb, " CACHEMODEL '%s'", o.CacheModel)
	}
	if o.VGroups > 0 {
		fmt.Fprintf(&sb, " VGROUPS %d", o.VGroups)
	}
	if o.CacheSizeMB > 0 {
		fmt.Fprintf(&sb, " CACHESIZE %d", o.CacheSizeMB)
	}
	if o.WALLevel > 0 {
		fmt.Fprintf(&sb, " WAL_LEVEL %d", o.WALLevel)
	}
	return sb.String()
}

// Admin 是 iotctl 的 TDengine 管理连接，由 *tdx.Client 实现。
type Admin interface {
	DatabaseAdmin
	AccountAdmin
}

// DatabaseAdmin 是执行库计划需要的 TDengine 操作。
type DatabaseAdmin interface {
	// EnsureDatabase 幂等建库。
	EnsureDatabase(ctx context.Context, opts tdx.DatabaseOptions) (tdx.DatabaseInfo, error)
	// DescribeDatabase 返回库的当前参数。
	DescribeDatabase(ctx context.Context, name string) (tdx.DatabaseInfo, error)
}

var _ Admin = (*tdx.Client)(nil)

// Result 是一个库的执行结果。
type Result struct {
	// Name 为库名。
	Name string
	// Info 为执行后的库参数。
	Info tdx.DatabaseInfo
	// Diffs 为现有参数与计划不一致的项（库已存在时不会修改，需人工评估）。
	Diffs []string
}

// Apply 按顺序幂等创建计划中的库，并比对现有参数。遇到错误立即返回已完成的结果与错误。
func Apply(ctx context.Context, admin DatabaseAdmin, plan []tdx.DatabaseOptions) ([]Result, error) {
	results := make([]Result, 0, len(plan))
	for _, o := range plan {
		info, err := admin.EnsureDatabase(ctx, o)
		if err != nil {
			return results, fmt.Errorf("tdinit: 建库 %s: %w", o.Name, err)
		}
		results = append(results, Result{Name: o.Name, Info: info, Diffs: Diff(o, info)})
	}
	return results, nil
}

// Status 读取计划中各库的当前参数；库不存在时 Info 为空、Diffs 为「库不存在」。
func Status(ctx context.Context, admin DatabaseAdmin, plan []tdx.DatabaseOptions) ([]Result, error) {
	results := make([]Result, 0, len(plan))
	for _, o := range plan {
		info, err := admin.DescribeDatabase(ctx, o.Name)
		switch {
		case err == nil:
			results = append(results, Result{Name: o.Name, Info: info, Diffs: Diff(o, info)})
		case errors.Is(err, tdx.ErrSchemaMismatch): // errorx 按 reason 匹配
			results = append(results, Result{Name: o.Name, Diffs: []string{"库不存在"}})
		default:
			return results, fmt.Errorf("tdinit: 查询库 %s: %w", o.Name, err)
		}
	}
	return results, nil
}

// Diff 比对计划与现有参数，返回不一致的项。
func Diff(o tdx.DatabaseOptions, info tdx.DatabaseInfo) []string {
	var diffs []string
	add := func(name, want, got string) {
		if want != got {
			diffs = append(diffs, fmt.Sprintf("%s：计划 %s，实际 %s", name, want, got))
		}
	}
	add("KEEP", strconv.Itoa(o.KeepDays)+"d", normalizeDays(info.Keep))
	add("DURATION", strconv.Itoa(o.DurationDays)+"d", normalizeDays(info.Duration))
	add("PRECISION", o.Precision, info.Precision)
	if o.Replica > 0 {
		add("REPLICA", strconv.Itoa(o.Replica), strconv.Itoa(info.Replica))
	}
	want := o.CacheModel
	if want == "" {
		want = tdx.CacheModelNone
	}
	add("CACHEMODEL", want, info.CacheModel)
	if o.VGroups > 0 {
		add("VGROUPS", strconv.Itoa(o.VGroups), strconv.Itoa(info.VGroups))
	}
	if o.WALLevel > 0 {
		add("WAL_LEVEL", strconv.Itoa(o.WALLevel), strconv.Itoa(info.WALLevel))
	}
	return diffs
}

// normalizeDays 把 TDengine 返回的时长（如 "90d,90d,90d"、"129600m"、"2160h"）取第一项并换算为「N d」；
// 无法换算为整天时原样返回，使差异可见。
func normalizeDays(s string) string {
	first, _, _ := strings.Cut(strings.TrimSpace(s), ",")
	if first == "" {
		return s
	}
	unit := first[len(first)-1]
	num := first
	perDay := int64(1440) // 无单位时 TDengine 以分钟表示
	switch unit {
	case 'd':
		num, perDay = first[:len(first)-1], 1
	case 'h':
		num, perDay = first[:len(first)-1], 24
	case 'm':
		num = first[:len(first)-1]
	}
	n, err := strconv.ParseInt(num, 10, 64)
	if err != nil || n%perDay != 0 {
		return s
	}
	return strconv.FormatInt(n/perDay, 10) + "d"
}
