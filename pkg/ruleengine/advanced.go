package ruleengine

import (
	"context"
	"crypto/sha256"
	"slices"
)

// RuntimeV2 只启用第二版定义和恢复格式，组件仍按各自版本检查。
const RuntimeV2 = "runtime/2"

// AdvancedRuleDefinition 的图结构与第一版共用，但版本必须为 2，不能直接交给 Compile。
type AdvancedRuleDefinition struct {
	Definition           Definition
	RequiredCapabilities []string
}

// DependencySnapshot 由宿主按冻结资料生成。资源修订和交付目标影响执行计划，
// 只有影响观测含义的证据变化才需要重建相邻的状态段。
type DependencySnapshot struct {
	Resources [32]byte
	Evidence  [32]byte
}

// Runtime 是当前副本的只读准入条件。零值仅支持 P3。非零预算只能进一步收紧高级图的上限。
type Runtime struct {
	Advanced bool
	Limits   Cost
}

type advancedPlan struct {
	required []string
	snapshot DependencySnapshot
}

func (p *Plan) format() int {
	if p.advanced != nil {
		return 2
	}
	return 1
}

// CapabilityDigest 用于预览和发布时确认客户端理解所需的完整能力集。它不授予执行权限。
func CapabilityDigest(required []string) [32]byte {
	return sha256.Sum256(encodeParts("capabilities", slices.Sorted(slices.Values(required))))
}

// CompileAdvanced 仅接受实现和部署均已启用的能力组合，未知能力不能静默忽略。
func CompileAdvanced(ctx context.Context, d AdvancedRuleDefinition, schema Schema,
	caps Capabilities, runtime Runtime,
) (*Plan, []Diagnostic) {
	if d.Definition.FormatVersion != 2 {
		return nil, []Diagnostic{{Path: "format_version", Reason: "UNSUPPORTED_VERSION"}}
	}
	if !runtime.supports(d.RequiredCapabilities) {
		return nil, []Diagnostic{{Path: "required_capabilities", Reason: "UNSUPPORTED_CAPABILITY"}}
	}
	a := &advancedPlan{required: slices.Clone(d.RequiredCapabilities), snapshot: schema.Snapshot}
	p, ds := compileGraph(ctx, d.Definition, schema, caps, a)
	if p != nil && !runtime.Supports(p) {
		return nil, []Diagnostic{{Path: "nodes", Reason: "RULE_BUDGET_EXCEEDED"}}
	}
	return p, ds
}

func (r Runtime) supports(required []string) bool {
	return r.Advanced && len(required) == 1 && required[0] == RuntimeV2
}

// Supports 在热加载和恢复时复核本副本能力。编译通过不代表另一副本也可接管。
func (r Runtime) Supports(p *Plan) bool {
	if p == nil {
		return false
	}
	if p.advanced == nil {
		return p.def.FormatVersion == 1
	}
	return p.def.FormatVersion == 2 && r.supports(p.advanced.required) && r.admits(p.cost)
}

func (r Runtime) admits(c Cost) bool {
	b := r.Limits
	return (b.Nodes == 0 || c.Nodes <= b.Nodes) && (b.Edges == 0 || c.Edges <= b.Edges) &&
		(b.Actions == 0 || c.Actions <= b.Actions) && (b.Depth == 0 || c.Depth <= b.Depth) &&
		(b.Width == 0 || c.Width <= b.Width) && (b.Expressions == 0 || c.Expressions <= b.Expressions) &&
		(b.Duration == 0 || c.Duration <= b.Duration)
}

// RequiredCapabilities 返回独立副本。旧图不声明第二版能力。
func (p *Plan) RequiredCapabilities() []string {
	if p.advanced == nil {
		return nil
	}
	return slices.Clone(p.advanced.required)
}

// Dependencies 返回编译时固定的外部依赖摘要，原始材料由宿主随版本保存。
func (p *Plan) Dependencies() DependencySnapshot {
	if p.advanced == nil {
		return DependencySnapshot{}
	}
	return p.advanced.snapshot
}
