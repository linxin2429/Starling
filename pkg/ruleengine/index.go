package ruleengine

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"time"
)

var (
	// ErrBudget 表示超出已发布规则或单次处理预算，宿主须整体拒绝，禁止截断为成功。
	ErrBudget = errors.New("ruleengine: 超出计算预算")
	// ErrCoverage 表示缺少连续目录或成员覆盖，禁止将其当作空匹配。
	ErrCoverage = errors.New("ruleengine: 版本或成员覆盖不完整")
	// ErrInvalid 表示宿主提供的身份、证据、状态或恢复参数不满足不变量。
	ErrInvalid = errors.New("ruleengine: 输入或状态不合法")
)

// IndexEntry 描述一项已获准的范围和生效区间。空起止时刻表示宿主已按区间分片。
// 同一绑定允许具有多个选择器；ID 列表为设备、分组或产品的固定成员。
type IndexEntry struct {
	TenantID, RuleID, BindingID, VersionID string
	Revision                               int64
	Plan                                   *Plan
	Selector                               string
	IDs                                    []string
	From, Until                            time.Time
	// ProductID 可将选择器进一步限定到一个产品，空值表示不附加产品约束。
	ProductID string
}

// Query 描述本次查找的已校验成员与触发字段，Incomplete 由宿主在目录或成员出现缺口时置位。
type Query struct {
	TenantID, RuleID, BindingID, VersionID    string
	ProductID, DeviceID, ObjectType, ObjectID string
	Groups                                    []string
	At                                        time.Time
	Kind                                      Source
	Keys                                      []string
	Revision                                  int64
	Incomplete                                bool
	HistoryOnly                               bool
}

type bucket struct {
	tenant, selector, object, key string
	source                        Source
}

type bindingKey struct{ tenant, id string }

// Index 是只读多级候选表，返回的下标指向构造时的原始列表。
type Index struct {
	entries []IndexEntry
	routes  map[bucket][]int
	direct  map[bindingKey][]int
}

// NewIndex 以触发字段而非只读依赖组织候选。传入的列表和选择器切片不会被保留。
func NewIndex(entries []IndexEntry) (*Index, error) {
	return Runtime{}.NewIndex(entries)
}

// NewIndex 在建立任何匹配结果之前核验整份目录。缺能力不能变成负匹配。
func (r Runtime) NewIndex(entries []IndexEntry) (*Index, error) {
	index := &Index{entries: slices.Clone(entries), routes: make(map[bucket][]int), direct: make(map[bindingKey][]int)}
	for i := range index.entries {
		item := &index.entries[i]
		if item.Plan == nil || item.BindingID == "" || item.TenantID == "" ||
			!item.Until.IsZero() && !item.From.Before(item.Until) {
			return nil, ErrInvalid
		}
		if !r.Supports(item.Plan) {
			return nil, ErrCoverage
		}
		bk := bindingKey{item.TenantID, item.BindingID}
		index.direct[bk] = append(index.direct[bk], i)
		if err := index.include(i, item); err != nil {
			return nil, err
		}
		item.IDs = nil
	}
	return index, nil
}

func (idx *Index) include(i int, item *IndexEntry) error {
	ids := item.IDs
	switch item.Selector {
	case "MULTI_GROUPS", "MULTI_DEVICES", "PRODUCT":
		if len(ids) == 0 || slices.Contains(ids, "") {
			return ErrInvalid
		}
	case "ALL", "BINDING":
		if len(ids) != 0 {
			return ErrInvalid
		}
		ids = []string{""}
	default:
		return ErrInvalid
	}
	t := item.Plan.def.Trigger
	keys := t.keys()
	for _, id := range ids {
		for _, key := range keys {
			b := bucket{item.TenantID, item.Selector, id, key, t.Kind}
			idx.routes[b] = append(idx.routes[b], i)
		}
	}
	return nil
}

func (t Trigger) keys() []string {
	switch t.Kind {
	case Property:
		return t.Fields
	case Event:
		return append([]string{t.EventID}, t.Fields...)
	case Command:
		return []string{t.Method}
	case Alarm:
		return []string{t.PolicyID}
	case Raw:
		return []string{t.Topic}
	case Security:
		return []string{t.SecurityKind}
	default:
		return []string{""}
	}
}

func (entry IndexEntry) covers(q Query) bool {
	if q.HistoryOnly && !entry.Plan.def.Trigger.Historical {
		return false
	}
	if q.RuleID != "" && entry.RuleID != q.RuleID || q.Revision != 0 && q.Revision != entry.Revision {
		return false
	}
	// 产品互斥的设备候选须在绑定去重和预算统计前排除。无设备或产品上下文时仍交宿主核验。
	if q.DeviceID != "" && q.ProductID != "" && entry.ProductID != "" && entry.ProductID != q.ProductID {
		return false
	}
	if q.VersionID != "" {
		return entry.VersionID == q.VersionID
	}
	return !q.At.Before(entry.From) && (entry.Until.IsZero() || q.At.Before(entry.Until))
}

// Lookup 返回按绑定、版本和原下标稳定排序的唯一候选。指定绑定用于已核验的定时与恢复。
// 旧版本恢复必须固定原版本；成员、发布和授权覆盖不足时宿主应暂停该输入。
func (idx *Index) Lookup(ctx context.Context, q Query) ([]int, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if idx == nil || q.Incomplete || q.TenantID == "" {
		return nil, ErrCoverage
	}
	candidates := idx.candidates(q)
	seen := make(map[string]int)
	for _, i := range candidates {
		e := idx.entries[i]
		if !e.covers(q) {
			continue
		}
		if other, ok := seen[e.BindingID]; ok {
			prior := idx.entries[other]
			if prior.VersionID != e.VersionID || prior.Revision != e.Revision || prior.Plan.digest != e.Plan.digest {
				return nil, ErrCoverage
			}
			seen[e.BindingID] = min(i, other)
			continue
		}
		seen[e.BindingID] = i
		if len(seen) > maxCandidates {
			return nil, ErrBudget
		}
	}
	slots := slices.Collect(maps.Values(seen))
	slices.SortFunc(slots, func(i, j int) int {
		return cmp.Compare(idx.entries[i].BindingID, idx.entries[j].BindingID)
	})
	if !idx.withinBudget(slots) {
		return nil, ErrBudget
	}
	return slots, ctx.Err()
}

func (idx *Index) candidates(q Query) []int {
	if q.BindingID != "" {
		return idx.direct[bindingKey{q.TenantID, q.BindingID}]
	}
	var list []int
	add := func(selector, id string) {
		if id == "" && selector != "ALL" && selector != "BINDING" {
			return
		}
		b := bucket{tenant: q.TenantID, source: q.Kind, selector: selector, object: id}
		list = append(list, idx.routes[b]...)
		for _, key := range q.Keys {
			if key != "" {
				b.key = key
				list = append(list, idx.routes[b]...)
			}
		}
	}
	add("ALL", "")
	if q.ObjectType == "BINDING" || q.DeviceID == "" {
		add("BINDING", "")
	}
	add("PRODUCT", q.ProductID)
	add("MULTI_DEVICES", q.DeviceID)
	for _, g := range q.Groups {
		add("MULTI_GROUPS", g)
	}
	return list
}

func (idx *Index) withinBudget(slots []int) bool {
	devices := make(map[string]bool)
	paths := make(map[[2]string]bool)
	total := 0
	for _, slot := range slots {
		p := idx.entries[slot].Plan
		total += p.cost.Actions
		for i := range p.def.Reads {
			r := &p.def.Reads[i]
			if r.Kind == Latest {
				devices[r.DeviceID] = true
				paths[[2]string{r.DeviceID, r.Path}] = true
			}
		}
	}
	return total <= 128 && len(devices) <= 32 && len(paths) <= 128
}
