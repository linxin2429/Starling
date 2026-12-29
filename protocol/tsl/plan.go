package tsl

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// PlanOptions 是发布规划的参数。
type PlanOptions struct {
	// TextExtThreshold 是扩展阈值（字节）：首次发布的 text 的 max_length 超过它时写入 prop_ext；
	// 0 表示 DefaultTextExtThreshold，取值范围 1～MaxTextLength。
	TextExtThreshold int
	// Previous 是最新已发布版本的模型，用于收紧项判定；台账版本为 0（首次发布）时必须为 nil，否则必填。
	Previous *Model
}

// Plan 是发布规划的结果。
type Plan struct {
	// Next 是发布后的台账（版本号 = 当前 + 1）。Validate 不通过时为 nil；存在其他错误级问题时
	// （含 Plan 发现的 value_size_exceeded）不为 nil，但只用于试算展示，不得持久化。
	// 是否可以发布以 Errors() 为空判断，不以 Next 是否为 nil 判断。
	Next *Ledger
	// Issues 是全部问题：错误在前（结构、兼容性、预算），收紧项在后。
	Issues []Issue
	// Added 是本次新增的列（ADD COLUMN），按列名升序。
	Added []Column
	// Widened 是本次加宽的 VARCHAR 列（MODIFY COLUMN，Length 为新宽度），按列名升序。
	Widened []Column
	// RowBytes 是发布后的累积行长（含 ts）。
	RowBytes int
	// ColumnCount 是发布后的列数（含 ts 与标签）。
	ColumnCount int
}

// Errors 返回错误级问题。
func (p *Plan) Errors() []Issue { return p.filter(SeverityError) }

// Warnings 返回收紧项。
func (p *Plan) Warnings() []Issue { return p.filter(SeverityWarning) }

func (p *Plan) filter(s Severity) []Issue {
	var out []Issue
	for _, is := range p.Issues {
		if is.Severity == s {
			out = append(out, is)
		}
	}
	return out
}

// errPlanOptions 表示规划参数与台账不一致（调用方错误）。
var errPlanOptions = errors.New("tsl: 发布规划参数不合法")

// Plan 计算以 m 发布下一版本的结果（纯函数，不修改 l）：
//  1. 结构校验（Validate），不通过时只返回结构问题；
//  2. 逐要素与台账比较：种类、标识符大小写、类型签名、存储位置、列名冲突；
//  3. 相对 opts.Previous 判定收紧项，删除最新已发布版本中的要素为 element_removed；
//  4. 计算下一份台账、新增与加宽的列，检查行长、列数、累积 prop_ext 属性数与台账大小，以及写入 prop_ext 的
//     struct 属性的取值最坏编码长度（取决于存储位置，因此在这里而不是 Validate 中检查）。
//
// l 为 nil 时按从未发布处理。参数不合法时返回 error。
func (l *Ledger) Plan(m *Model, opts PlanOptions) (*Plan, error) {
	thr := opts.TextExtThreshold
	if thr == 0 {
		thr = DefaultTextExtThreshold
	}
	switch {
	case m == nil:
		return nil, fmt.Errorf("%w: 模型为空", errPlanOptions)
	case thr < 1 || thr > MaxTextLength:
		return nil, fmt.Errorf("%w: 扩展阈值 %d 超出 1～%d", errPlanOptions, thr, MaxTextLength)
	case l.Version() == 0 && opts.Previous != nil:
		return nil, fmt.Errorf("%w: 首次发布不应提供 Previous", errPlanOptions)
	case l.Version() > 0 && opts.Previous == nil:
		return nil, fmt.Errorf("%w: 已发布过的产品必须提供 Previous", errPlanOptions)
	}
	if list := m.validate(); len(list) > 0 {
		return &Plan{Issues: list, RowBytes: l.RowBytes(), ColumnCount: l.columnCount()}, nil
	}
	cur := l
	if cur == nil {
		cur = &Ledger{}
	}
	p := &planner{
		cur: cur, next: l.clone(), thr: thr, version: l.Version() + 1,
		elems: walkModel(m), touched: map[string]bool{}, skipped: map[string]bool{},
	}
	p.next.version = p.version
	p.byKey = make(map[string]*melem, len(p.elems))
	p.children = map[string][]*melem{}
	for _, e := range p.elems {
		p.byKey[e.key] = e
		p.children[e.parent] = append(p.children[e.parent], e)
	}
	p.compareElements()
	p.removed()
	if opts.Previous != nil {
		p.tightened(opts.Previous)
	}
	p.storage()
	return p.result(), nil
}

type planner struct {
	cur, next *Ledger
	thr       int
	version   int64
	elems     []*melem
	byKey     map[string]*melem
	children  map[string][]*melem // 父要素的键 → 子要素
	// skipped 是不参与存储规划与收紧判定的要素：种类或类型与台账不同（已报告错误），或其父要素被跳过。
	skipped map[string]bool
	touched map[string]bool // 本版本仍在使用的列
	added   []string
	widened []string

	structural, compat, budgetIssues, warnings issues
}

// compareElements 逐要素与台账比较，并在下一份台账中记录要素。
func (p *planner) compareElements() {
	for _, e := range p.elems {
		if p.skipped[e.parent] {
			p.skipped[e.key] = true
			continue
		}
		old := p.cur.elements[e.key]
		if old != nil {
			if old.Kind != e.kind {
				p.compat.add(RuleKindChanged, e.display,
					fmt.Sprintf("标识符 %s 曾以%s发布，不能改作%s", e.ident, kindLabel(old.Kind), kindLabel(e.kind)))
				p.skipped[e.key] = true
				continue
			}
			if oldID := lastSegment(old.Path); oldID != e.ident {
				p.compat.add(RuleIdentifierCaseChanged, e.display,
					fmt.Sprintf("标识符 %s 与已发布的 %s 只有大小写不同", e.ident, oldID))
			}
			if old.Type != e.sig {
				p.compat.add(RuleTypeChanged, e.display+".data_type",
					fmt.Sprintf("类型 %s 与已发布的 %s 不同", e.sig, old.Type))
				p.skipped[e.key] = true
			}
		}
		ne := p.next.elements[e.key]
		if ne == nil {
			if e.kind == kindService && strings.HasSuffix(e.ident, "_reply") {
				p.structural.add(RuleReservedServiceIdentifier, e.display, "新增服务的标识符不能以 _reply 结尾")
			}
			ne = &element{Kind: e.kind, FirstVersion: p.version}
			p.next.elements[e.key] = ne
		}
		ne.Path, ne.Type, ne.LastVersion, ne.Deprecated = e.path, e.sig, p.version, false
	}
}

// removed 把模型中不再出现的要素标为废弃；最新已发布版本中的要素记为 element_removed。
func (p *planner) removed() {
	for _, k := range slices.Sorted(maps.Keys(p.cur.elements)) {
		if p.byKey[k] != nil {
			continue
		}
		old := p.cur.elements[k]
		p.next.elements[k].Deprecated = true
		if !old.Deprecated && old.LastVersion == p.cur.version {
			p.warnings.warn(RuleElementRemoved, p.cur.displayPath(old),
				fmt.Sprintf("删除了已发布的%s %s（按废弃处理，列保留并继续占用预算）", kindLabel(old.Kind), old.Path))
		}
	}
}

// storage 按台账记录（新属性按扩展阈值）确定属性的存储位置，计算列与 prop_ext 清单。
func (p *planner) storage() {
	for _, e := range p.elems {
		if e.kind == kindProperty && !p.skipped[e.key] {
			p.property(e)
		}
	}
	for name, c := range p.next.columns {
		c.Deprecated = !p.touched[name]
	}
}

func (p *planner) property(e *melem) {
	ne := p.next.elements[e.key]
	if old := p.cur.elements[e.key]; old != nil {
		ne.Storage = old.Storage
	} else {
		ne.Storage = p.initialStorage(e.dt)
	}
	if ne.Storage == storageExt {
		p.extProperty(e)
		return
	}
	segs := strings.Split(e.path, ":")
	if e.dt.Type != TypeStruct {
		p.column(e, segs, ne)
		return
	}
	for _, f := range p.children[e.key] {
		if f.kind == kindField && !p.skipped[f.key] {
			p.column(f, append(append([]string(nil), segs...), f.ident), p.next.elements[f.key])
		}
	}
}

// initialStorage 返回首次发布的属性的存储位置（D10）。
func (p *planner) initialStorage(dt *DataType) storageKind {
	switch dt.Type {
	case TypeArray:
		return storageExt
	case TypeText:
		if dt.Text.MaxLength > p.thr {
			return storageExt
		}
	case TypeStruct:
		for i := range dt.Struct.Fields {
			if f := &dt.Struct.Fields[i]; f.DataType.Type == TypeText && f.DataType.Text.MaxLength > p.thr {
				return storageExt
			}
		}
	default:
	}
	return storageColumn
}

// column 为按列存储的标量属性或 struct 字段 e 计算列。
func (p *planner) column(e *melem, segs []string, ne *element) {
	ct, length := columnTypeOf(e.dt.Type), 0
	if e.dt.Type == TypeText {
		limit := p.thr
		if old := p.cur.elements[e.key]; old != nil && old.TextCap > 0 {
			limit = old.TextCap
		}
		if e.dt.Text.MaxLength > limit {
			p.compat.add(RuleStorageRelocated, e.display+".data_type",
				fmt.Sprintf("按列存储的 text 最大长度 %d 超过列宽上限 %d，需要改写入 prop_ext", e.dt.Text.MaxLength, limit))
			return
		}
		ne.TextCap, length = limit, e.dt.Text.MaxLength
	}
	name := columnName(segs...)
	c := p.next.columns[name]
	if c == nil {
		p.next.columns[name] = &columnRec{
			Column: Column{Name: name, Type: ct, Length: length, FirstVersion: p.version},
			Source: e.key,
		}
		p.added = append(p.added, name)
		p.touched[name] = true
		return
	}
	if c.Source != e.key {
		p.compat.add(RuleColumnNameConflict, e.display,
			fmt.Sprintf("展开后的列名 %s 与已发布的 %s 的列相同", name, c.Source))
		return
	}
	p.touched[name] = true
	if length > c.Length {
		c.Length = length
		p.widened = append(p.widened, name)
	}
}

// extProperty 把属性登记到 prop_ext 清单；struct 的取值最坏编码长度须不超过 MaxExtValueBytes。
func (p *planner) extProperty(e *melem) {
	enc := ExtJSON
	switch e.dt.Type {
	case TypeText:
		enc = ExtText
	case TypeStruct:
		if worst := worstValueBytes(e.dt); worst > MaxExtValueBytes {
			p.structural.add(RuleValueSizeExceeded, e.display+".data_type",
				fmt.Sprintf("写入 prop_ext 的 struct 取值最坏编码长度为 %d 字节，超过上限 %d", worst, MaxExtValueBytes))
		}
	default:
	}
	if p.next.ext[e.key] == nil {
		p.next.ext[e.key] = &extRec{
			ExtProperty:  ExtProperty{Identifier: e.path, Encoding: enc},
			FirstVersion: p.version,
		}
	}
}

// budget 检查行长、列数、累积 prop_ext 属性数与台账大小。
func (p *planner) budget(rowBytes, cols int) {
	if rowBytes >= RowBudgetBytes || cols > MaxColumns {
		p.budgetIssues.add(RuleBudgetExceeded, "",
			fmt.Sprintf("累积行长 %d 字节（须小于 %d）、列数 %d（上限 %d）", rowBytes, RowBudgetBytes, cols, MaxColumns))
	} else if len(p.next.columns) > MaxColumns-mirrorFixedColumns-TagColumns {
		// 每个数值列最多 8 字节，镜像先达到列数上限。只有临界模型才需逐列核对来源类型。
		if n := p.next.MirrorColumnCount(); n > MaxColumns {
			p.budgetIssues.add(RuleBudgetExceeded, "",
				fmt.Sprintf("数值镜像累积列数 %d（含 %d 个固定列和 %d 个标签，上限 %d）", n, mirrorFixedColumns, TagColumns, MaxColumns))
		}
	}
	if n := len(p.next.ext); n > MaxExtProperties {
		p.budgetIssues.add(RuleExtLimitExceeded, "",
			fmt.Sprintf("累积 prop_ext 属性 %d 个，超过上限 %d", n, MaxExtProperties))
	}
	if n := p.next.EncodedBytes(); n > MaxLedgerBytes {
		p.budgetIssues.add(RuleLedgerSizeExceeded, "",
			fmt.Sprintf("台账序列化后 %d 字节，超过上限 %d", n, MaxLedgerBytes))
	}
}

func (p *planner) result() *Plan {
	out := &Plan{Next: p.next, RowBytes: p.next.RowBytes(), ColumnCount: p.next.columnCount()}
	p.budget(out.RowBytes, out.ColumnCount)
	for _, list := range []issues{p.structural, p.compat, p.budgetIssues, p.warnings} {
		out.Issues = append(out.Issues, list...)
	}
	slices.Sort(p.added)
	for _, name := range p.added {
		out.Added = append(out.Added, p.next.columns[name].Column)
	}
	slices.Sort(p.widened)
	for _, name := range p.widened {
		out.Widened = append(out.Widened, p.next.columns[name].Column)
	}
	return out
}

func kindLabel(k elementKind) string {
	switch k {
	case kindModule:
		return "模块"
	case kindProperty:
		return "属性"
	case kindEvent:
		return "事件"
	case kindService:
		return "服务"
	case kindParam:
		return "参数"
	default:
		return "struct 字段"
	}
}
