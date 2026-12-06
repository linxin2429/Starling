package tsl

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// tightened 相对最新已发布版本判定收紧项。只比较两个版本中种类与类型签名都相同的要素；
// 恢复已废弃的要素不在最新版本中，因此不产生收紧项（product 设计第 5.4 节）。
func (p *planner) tightened(prev *Model) {
	pm := map[string]*melem{}
	for _, e := range walkModel(prev) {
		pm[e.key] = e
	}
	for _, e := range p.elems {
		pe := pm[e.key]
		if pe != nil && !p.skipped[e.key] && pe.kind == e.kind && pe.sig == e.sig {
			p.elementNarrowed(pe, e)
		}
	}
}

func (p *planner) elementNarrowed(pe, e *melem) {
	switch e.kind {
	case kindProperty:
		if pe.access == ReadWrite && e.access == ReadOnly {
			p.warnings.warn(RuleAccessModeNarrowed, e.display+".access_mode", "属性由读写改为只读")
		}
		p.dataTypeNarrowed(pe.dt, e.dt, e.display+".data_type")
	case kindEvent:
		if pe.level != e.level {
			p.warnings.warn(RuleEventLevelChanged, e.display+".level",
				fmt.Sprintf("事件级别由 %s 改为 %s", pe.level, e.level))
		}
	case kindService:
		if pe.call != e.call {
			p.warnings.warn(RuleCallTypeChanged, e.display+".call_type",
				fmt.Sprintf("调用方式由 %s 改为 %s", pe.call, e.call))
		}
	case kindParam, kindField:
		p.dataTypeNarrowed(pe.dt, e.dt, e.display+".data_type")
	default: // 模块没有可收紧的约束
	}
}

// dataTypeNarrowed 比较同类型的取值约束；数组再比较元素的约束（struct 的字段是独立的要素）。
func (p *planner) dataTypeNarrowed(old, cur *DataType, path string) {
	if rule, msg := narrowing(old, cur); rule != "" {
		p.warnings.warn(rule, path, msg)
	}
	if cur.Type == TypeArray && old.Array != nil && cur.Array != nil {
		p.dataTypeNarrowed(&old.Array.Item, &cur.Array.Item, path+".item")
	}
}

// narrowing 返回同类型取值约束的收紧规则与说明，没有收紧时 rule 为空。
func narrowing(old, cur *DataType) (rule, msg string) {
	switch cur.Type {
	case TypeInt, TypeLong:
		if o, c := derefOr(old.Int), derefOr(cur.Int); intNarrowed(&o, &c) {
			return RuleRangeNarrowed, "取值范围缩小，或新增、修改了步长"
		}
	case TypeFloat, TypeDouble:
		if o, c := derefOr(old.Float), derefOr(cur.Float); raised(o.Min, c.Min) || lowered(o.Max, c.Max) {
			return RuleRangeNarrowed, "取值范围缩小"
		}
	case TypeEnum:
		if gone := removedEnumValues(derefOr(old.Enum), derefOr(cur.Enum)); len(gone) > 0 {
			return RuleEnumItemRemoved, "删除了枚举值 " + strings.Join(gone, "、")
		}
	case TypeText:
		if o, c := derefOr(old.Text), derefOr(cur.Text); c.MaxLength < o.MaxLength {
			return RuleTextShortened, fmt.Sprintf("最大长度由 %d 缩短为 %d 字节", o.MaxLength, c.MaxLength)
		}
	case TypeArray:
		if o, c := derefOr(old.Array), derefOr(cur.Array); c.MaxSize < o.MaxSize {
			return RuleArraySizeReduced, fmt.Sprintf("最大元素数由 %d 减为 %d", o.MaxSize, c.MaxSize)
		}
	default: // bool、date 没有取值约束；struct 的字段是独立的要素
	}
	return "", ""
}

// intNarrowed 判断整数约束收紧：min 变大、max 变小，或新增、修改了步长。
func intNarrowed(o, c *IntSpecs) bool {
	stepChanged := c.Step != nil && (o.Step == nil || *o.Step != *c.Step)
	return raised(o.Min, c.Min) || lowered(o.Max, c.Max) || stepChanged
}

func derefOr[T any](v *T) T {
	if v == nil {
		var zero T
		return zero
	}
	return *v
}

// raised 判断下界被提高（或由不限改为有界）。
func raised[T cmp.Ordered](old, cur *T) bool {
	return cur != nil && (old == nil || *cur > *old)
}

// lowered 判断上界被降低（或由不限改为有界）。
func lowered[T cmp.Ordered](old, cur *T) bool {
	return cur != nil && (old == nil || *cur < *old)
}

func removedEnumValues(old, cur EnumSpecs) []string {
	keep := make(map[int32]bool, len(cur.Items))
	for _, it := range cur.Items {
		keep[it.Value] = true
	}
	var gone []int32
	for _, it := range old.Items {
		if !keep[it.Value] {
			gone = append(gone, it.Value)
		}
	}
	slices.Sort(gone)
	out := make([]string, len(gone))
	for i, v := range gone {
		out[i] = strconv.Itoa(int(v))
	}
	return out
}
