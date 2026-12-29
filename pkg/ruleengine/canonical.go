package ruleengine

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/cronexpr"
)

const semantics = "starling-rule/v1:components-1:expr-1.18.2:tzdb-" + cronexpr.Version

// 规范编码只处理本包静态定义的标量和结构，不接受表达式输入的任意对象。
// 格式 1 按结构字段序号固定顺序，变更字段顺序、含义或类型必须升版。
type canonical []byte

func (b canonical) number(n int64) canonical {
	// 有符号数的二进制补码位模式是协议的一部分，负值不作数值域转换。
	return binary.BigEndian.AppendUint64(b, uint64(n)) //nolint:gosec // 有意保留 int64 补码
}

func (b canonical) text(s string) canonical { return append(b.number(int64(len(s))), s...) }

func (b canonical) write(v reflect.Value) canonical {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return append(b, 0)
		}
		return canonical(append(b, 1)).write(v.Elem())
	case reflect.Struct:
		b = b.number(int64(v.NumField()))
		for i := 0; i < v.NumField(); i++ {
			b = b.write(v.Field(i))
		}
		return b
	case reflect.Map:
		keys := v.MapKeys()
		slices.SortFunc(keys, func(x, y reflect.Value) int { return strings.Compare(x.String(), y.String()) })
		b = b.number(int64(len(keys)))
		for _, k := range keys {
			b = b.text(k.String()).write(v.MapIndex(k))
		}
		return b
	case reflect.Array, reflect.Slice:
		b = b.number(int64(v.Len()))
		for i := 0; i < v.Len(); i++ {
			b = b.write(v.Index(i))
		}
		return b
	default:
		return b.scalar(v)
	}
}

func encodeParts(parts ...any) canonical {
	b := canonical(nil).text(semantics)
	for _, v := range parts {
		b = b.write(reflect.ValueOf(v))
	}
	return b
}

func sortAssignments(items []Assignment) {
	slices.SortFunc(items, func(a, b Assignment) int { return strings.Compare(a.Key, b.Key) })
	for i := range items {
		slices.Sort(items[i].Members)
	}
}

func sortCalendar(c Calendar) {
	slices.SortFunc(c.Intervals, func(a, b Interval) int {
		return cmp.Or(cmp.Compare(a.Day, b.Day), cmp.Compare(a.Start, b.Start), cmp.Compare(a.End, b.End))
	})
}

func normalize(d *Definition) {
	slices.Sort(d.Trigger.Fields)
	slices.Sort(d.Trigger.States)
	slices.SortFunc(d.Nodes, func(a, b Node) int { return strings.Compare(a.ID, b.ID) })
	slices.SortFunc(d.Reads, func(a, b Read) int { return strings.Compare(a.Alias, b.Alias) })
	slices.SortFunc(d.Parameters, func(a, b Parameter) int { return strings.Compare(a.Key, b.Key) })
	sortCalendar(d.Guard.Calendar)
	for i := range d.Parameters {
		p := &d.Parameters[i]
		slices.Sort(p.Members)
		slices.SortFunc(p.Choices, func(x, y Value) int { return x.compare(y) })
	}
	for i := range d.Reads {
		slices.Sort(d.Reads[i].Members)
		sortCalendar(d.Reads[i].Calendar)
	}
	for i := range d.Nodes {
		n := &d.Nodes[i]
		switch {
		case n.Action != nil:
			sortAssignments(n.Action.Inputs)
		case n.Transform != nil:
			sortAssignments(n.Transform.Inputs)
		case n.Map != nil:
			sortAssignments(n.Map.Outputs)
		case n.Window != nil:
			slices.Sort(n.Window.LastReads)
		case n.Fork != nil:
			slices.SortFunc(n.Fork.Paths, func(a, b Case) int { return strings.Compare(a.ID, b.ID) })
		}
	}
}

func (p *Plan) seal(caps Capabilities, schema Schema, body canonical) {
	b := body.write(reflect.ValueOf(caps)).write(reflect.ValueOf(p.contracts(schema)))
	for _, node := range slices.Sorted(maps.Keys(p.children)) {
		b = append(b.text(node), p.children[node].digest[:]...)
	}
	if p.advanced != nil {
		b = append(b, p.advanced.snapshot.Resources[:]...)
		b = append(b, p.advanced.snapshot.Evidence[:]...)
	}
	p.canonical = b
	p.digest = sha256.Sum256(b)
	// 后继动作、授权修订与其他对象的覆盖不参与该对象状态段的判定语义。
	var w Window
	if p.window != nil {
		w = *p.window
		w.OnEnter, w.OnExit = "", ""
	}
	var chain []Node
	if p.window != nil {
		for id := p.def.EntryID; id != p.windowID; id = p.nodes[id].Map.Next {
			chain = append(chain, p.nodes[id])
		}
	}
	fields := make(map[string]Field, len(p.def.Parameters))
	for i := range p.def.Parameters {
		item := &p.def.Parameters[i]
		fields[item.Key] = item.Field
	}
	p.state = encodeParts(p.windowID, p.def.Trigger, w, p.def.Reads, p.def.Guard.Calendar,
		p.managed, p.primary, chain, fields)
	if p.advanced != nil {
		p.state = append(p.state, encodeParts(RuntimeV2, p.advanced.required)...)
	}
}

// StateDigest 计算对象有效窗口与参数的语义摘要。状态段还必须满足宿主的相邻性和相同成员约束。
func (p *Plan) StateDigest(params Parameters) [32]byte {
	input := bytes.NewBuffer(make([]byte, 0, len(p.state)+128))
	input.Write(p.state)
	if p.advanced != nil {
		evidence := params.Evidence
		if evidence == [32]byte{} {
			evidence = p.advanced.snapshot.Evidence
		}
		input.Write(evidence[:])
	}
	input.Write(encodeParts(params.Values))
	return sha256.Sum256(input.Bytes())
}

func (b canonical) scalar(v reflect.Value) canonical {
	switch v.Kind() {
	case reflect.String:
		return b.text(v.String())
	case reflect.Bool:
		if v.Bool() {
			return append(b, 1)
		}
		return append(b, 0)
	case reflect.Float64:
		v64 := v.Float()
		if v64 == 0 {
			v64 = 0
		}
		return binary.BigEndian.AppendUint64(b, math.Float64bits(v64))
	default:
		if v.Type() == reflect.TypeFor[time.Duration]() {
			return b.number(v.Int() / int64(time.Millisecond))
		}
		return b.number(v.Int())
	}
}
