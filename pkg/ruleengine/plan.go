package ruleengine

import (
	"encoding/json/v2"
	"slices"
	"time"

	"github.com/expr-lang/expr/vm"
)

// Plan 是一个已编译的不可变计划。租户运行态、授权令牌和绑定参数不进入计划。
type Plan struct {
	advanced    *advancedPlan
	def         Definition
	canonical   []byte
	digest      [32]byte
	state       []byte
	cost        Cost
	nodes       map[string]Node
	expressions map[string]*expression
	calendars   map[string]calendar
	windowID    string
	window      *Window
	primary     Field
	cross       bool
	managed     bool
	children    map[string]*Plan
	branches    map[branchKey]map[string]string
	optional    map[string]map[string]bool
	numbers     map[string]uint64
	live        map[string]uint64
}

type expression struct {
	field       Field
	op, slot    string
	literal     Value
	left, right *expression
	program     *vm.Program
	offset      int
}

type calendar struct {
	zone    *time.Location
	minutes []uint64
}

// Digest 用于在不同副本热载入时校验同一份编译语义。
func (p *Plan) Digest() [32]byte { return p.digest }

// Canonical 返回用于摘要比对的独立字节副本。
func (p *Plan) Canonical() []byte { return slices.Clone(p.canonical) }

// Cost 返回展开后的图预算。
func (p *Plan) Cost() Cost { return p.cost }

// Primary 返回主测点在编译时固定的独立副本。没有主测点或模型信息时为零值。
func (p *Plan) Primary() Field {
	f := p.primary
	f.Members = slices.Clone(f.Members)
	return f
}

// Definition 返回逻辑图的独立副本，用于回读或派发端审查固定引用。
func (p *Plan) Definition() Definition {
	// 编译时已成功做过同样的往返，冻结后只读，同一实现无法改变其可编码性。
	d, err := cloneDefinition(p.def)
	if err != nil {
		panic(err)
	}
	return d
}

func cloneDefinition(def Definition) (Definition, error) {
	data, err := json.Marshal(def)
	if err != nil {
		return Definition{}, err
	}
	var copyDef Definition
	err = json.Unmarshal(data, &copyDef)
	return copyDef, err
}
