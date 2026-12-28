package catalog

import (
	"cmp"
	"context"
	"maps"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// AlarmTemplate 只含告警服务允许配置的来源、阈值与等待时长，不能携带执行图。
type AlarmTemplate struct {
	Kind, Identifier, Unit, ClearEvent string
	Low                                bool
	Aggregate                          ruleengine.AggregateSpec
	Cron                               ruleengine.CronSpec
	Base                               Settings
	Overrides                          map[string]Settings
	Conditions                         map[string]string
}

// Settings 用指针保留零时长和显式零值，稀疏覆盖不影响其余设备。
type Settings struct {
	Threshold, Recovery                                               *float64
	RaiseAfter, ClearAfter, MaxGap, Lateness, FirstGrace, RepeatAfter *time.Duration
}

func (s Settings) overlay(o Settings) Settings {
	return Settings{
		Threshold: cmp.Or(o.Threshold, s.Threshold), Recovery: cmp.Or(o.Recovery, s.Recovery),
		RaiseAfter: cmp.Or(o.RaiseAfter, s.RaiseAfter), ClearAfter: cmp.Or(o.ClearAfter, s.ClearAfter),
		MaxGap: cmp.Or(o.MaxGap, s.MaxGap), Lateness: cmp.Or(o.Lateness, s.Lateness),
		FirstGrace: cmp.Or(o.FirstGrace, s.FirstGrace), RepeatAfter: cmp.Or(o.RepeatAfter, s.RepeatAfter),
	}
}

func duration(v *time.Duration) time.Duration {
	if v == nil {
		return 0
	}
	return *v
}

func (c *Catalog) buildTemplate(ctx context.Context, p *Policy) error {
	if p.Disable {
		return nil
	}
	t := p.Template
	if p.Draft.Managed.PolicyID != p.PolicyID || t.Kind == "SCENE" || len(t.Overrides) > 500 {
		return ErrDenied
	}
	if _, err := c.approve(
		ctx,
		Publish{Grant: p.Grant, Change: p.Change},
		[]string{"alarm:alarmPolicy:publish"},
	); err != nil {
		return err
	}
	var m Model
	var err error
	if t.Kind != "PLATFORM" && t.Kind != "OFFLINE_DURATION" {
		if p.Draft.Managed.ModelVersion <= 0 || p.Selector.ProductID == "" {
			return invalid("托管属性或事件需要固定物模型")
		}
		m, err = c.access.Model(ctx, p.TenantID, p.Selector.ProductID, p.Draft.Managed.ModelVersion)
		if err != nil {
			return err
		}
	}
	p.product = m
	return t.apply(m, p)
}

func (t AlarmTemplate) apply(m Model, p *Policy) error {
	def, values, err := t.definition(m, t.Base, p.Draft.Managed.Platform)
	if err != nil {
		return err
	}
	p.Draft.Definition = def
	p.Selector.Values = values
	if len(t.Overrides) == 0 {
		return nil
	}
	if t.Kind == "EVENT" || t.Kind == "PLATFORM" {
		return invalid("该策略来源不支持设备覆盖")
	}
	p.Selector.Overrides = make(map[string]map[string]ruleengine.Value)
	p.Draft.Managed.Variants = make(map[string]ruleengine.Definition)
	for id, o := range t.Overrides {
		variant, v, err := t.definition(m, t.Base.overlay(o), p.Draft.Managed.Platform)
		if err != nil {
			return err
		}
		maps.DeleteFunc(v, func(k string, x ruleengine.Value) bool { return values[k] == x })
		p.Selector.Overrides[id] = v
		if !sameWindow(def.Nodes[0].Window, variant.Nodes[0].Window) {
			p.Draft.Managed.Variants[id] = variant
		}
	}
	return nil
}

func sameWindow(a, b *ruleengine.Window) bool {
	return a.EnterFor == b.EnterFor && a.ExitFor == b.ExitFor && a.Width == b.Width && a.FirstGrace == b.FirstGrace &&
		a.MaxGap == b.MaxGap && a.RepeatAfter == b.RepeatAfter && duration(a.Lateness) == duration(b.Lateness) &&
		(a.Lateness == nil) == (b.Lateness == nil)
}

func (t AlarmTemplate) definition(
	m Model,
	s Settings,
	p Platform,
) (ruleengine.Definition, map[string]ruleengine.Value, error) {
	w := &ruleengine.Window{
		Lateness:    s.Lateness,
		OnEnter:     "raise",
		OnExit:      "clear",
		RepeatAfter: duration(s.RepeatAfter),
	}
	d := ruleengine.Definition{FormatVersion: 1, EntryID: "monitor", Nodes: []ruleengine.Node{
		{ID: "monitor", Version: 1, Window: w},
		{ID: "raise", Version: 1, Action: &ruleengine.Action{Kind: ruleengine.ManagedSignal, Signal: "RAISE"}},
		{ID: "clear", Version: 1, Action: &ruleengine.Action{Kind: ruleengine.ManagedSignal, Signal: "CLEAR"}},
	}}
	d.Trigger = ruleengine.Trigger{Kind: ruleengine.Property, Fields: []string{t.Identifier}, Primary: t.Identifier}
	var params map[string]ruleengine.Value
	var err error
	switch t.Kind {
	case "THRESHOLD", "AGGREGATE":
		params, err = t.threshold(m.Fields[t.Identifier], s, &d, w)
	case "MISSING_POINT":
		w.Kind, w.Width = ruleengine.Missing, duration(s.RaiseAfter)
		w.FirstGrace = duration(cmp.Or(s.FirstGrace, s.RaiseAfter))
	case "OFFLINE_DURATION":
		d.Trigger = ruleengine.Trigger{Kind: ruleengine.Status}
		w.Kind, w.Width = ruleengine.Offline, duration(s.RaiseAfter)
	case "PLATFORM":
		d.Trigger = ruleengine.Trigger{Kind: ruleengine.Security, SecurityKind: p.Kind}
		w.Kind = ruleengine.SecurityWindow
	case "EVENT":
		params, err = t.event(m, &d)
	default:
		err = invalid("托管策略来源不受支持")
	}
	return d, params, err
}

func (t AlarmTemplate) threshold(
	f ruleengine.Field,
	s Settings,
	d *ruleengine.Definition,
	w *ruleengine.Window,
) (map[string]ruleengine.Value, error) {
	if s.Threshold == nil || s.Recovery == nil || !numericField(f) {
		return nil, invalid("阈值需要固定单位的数值型物模型属性")
	}
	if t.Kind == "AGGREGATE" {
		d.Trigger = ruleengine.Trigger{Kind: ruleengine.Aggregate, Aggregate: t.Aggregate, Cron: t.Cron}
		f = aggregateField(f, t.Aggregate.Function)
	}
	if f.Unit != t.Unit {
		return nil, invalid("阈值单位与物模型或聚合输出不匹配")
	}
	w.Kind, w.EnterFor = ruleengine.Hold, duration(s.RaiseAfter)
	w.ExitFor, w.MaxGap = duration(s.ClearAfter), duration(s.MaxGap)
	w.Enter, w.Exit = "obs.point >= params.limit", "obs.point <= params.recovery"
	if t.Low {
		w.Enter, w.Exit = "obs.point <= params.limit", "obs.point >= params.recovery"
	}
	d.Reads = []ruleengine.Read{{Alias: "point", Kind: ruleengine.Point, Path: t.Identifier, Field: f}}
	d.Parameters = []ruleengine.Parameter{
		{Key: "limit", Field: f, Required: true},
		{Key: "recovery", Field: f, Required: true},
	}
	limit, err := thresholdValue(f.Type, *s.Threshold, t.Low)
	if err != nil {
		return nil, err
	}
	recovery, err := thresholdValue(f.Type, *s.Recovery, !t.Low)
	if err != nil {
		return nil, err
	}
	if !t.Low && *s.Threshold <= *s.Recovery || t.Low && *s.Threshold >= *s.Recovery {
		return nil, invalid("开警与恢复阈值顺序错误")
	}
	return map[string]ruleengine.Value{"limit": limit, "recovery": recovery}, nil
}

func thresholdValue(kind ruleengine.Type, v float64, less bool) (ruleengine.Value, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return ruleengine.Value{}, invalid("阈值必须为有限数")
	}
	if kind == ruleengine.Double {
		return ruleengine.Value{Type: kind, Double: v}, nil
	}
	if less {
		v = math.Floor(v)
	} else {
		v = math.Ceil(v)
	}
	if v < math.MinInt64 || v >= -float64(math.MinInt64) {
		return ruleengine.Value{}, invalid("整数阈值越界")
	}
	return ruleengine.Value{Type: kind, Int: int64(v)}, nil
}

func (t AlarmTemplate) event(m Model, d *ruleengine.Definition) (map[string]ruleengine.Value, error) {
	d.Trigger = ruleengine.Trigger{Kind: ruleengine.Event, EventID: t.Identifier}
	d.Reads = []ruleengine.Read{{Alias: "event", Kind: ruleengine.Point, Type: ruleengine.Text, Path: "$event"}}
	condition := "obs.event == " + strconv.Quote(t.Identifier)
	values := map[string]ruleengine.Value{}
	for i, key := range slices.Sorted(maps.Keys(t.Conditions)) {
		f := m.EventFields[t.Identifier][key]
		val, err := eventValue(f, t.Conditions[key])
		if err != nil {
			return nil, err
		}
		alias := "arg" + strconv.Itoa(i)
		d.Reads = append(d.Reads, ruleengine.Read{Alias: alias, Kind: ruleengine.Point, Field: f, Path: key})
		d.Parameters = append(d.Parameters, ruleengine.Parameter{Key: alias, Field: f, Required: true})
		values[alias] = val
		condition += " && obs." + alias + " == params." + alias
	}
	b := &ruleengine.Branch{
		Mode:      "FIRST",
		Cases:     []ruleengine.Case{{ID: "matched", When: condition, Next: "raise"}},
		Otherwise: "ignored",
	}
	if t.ClearEvent != "" {
		if !slices.Contains(m.Events, t.ClearEvent) || t.ClearEvent == t.Identifier {
			return nil, invalid("退出事件不存在或重复")
		}
		d.Trigger.Fields = []string{t.ClearEvent}
		b.Cases = append(
			b.Cases,
			ruleengine.Case{ID: "recovered", When: "obs.event == " + strconv.Quote(t.ClearEvent), Next: "clear"},
		)
	} else {
		d.Nodes = d.Nodes[:2]
	}
	d.Nodes[0] = ruleengine.Node{ID: "monitor", Version: 1, Branch: b}
	d.Nodes = append(d.Nodes, ruleengine.Node{ID: "ignored", Version: 1, Stop: &ruleengine.Stop{Reason: "ignored"}})
	return values, nil
}

func eventValue(f ruleengine.Field, text string) (ruleengine.Value, error) {
	v := ruleengine.Value{Type: f.Type}
	switch f.Type {
	case ruleengine.Text:
		v.Text = text
	case ruleengine.Bool:
		if text != "true" && text != "false" {
			return v, invalid("事件参数布尔字面量非法")
		}
		v.Bool = text == "true"
	case ruleengine.Int, ruleengine.Enum:
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil || strconv.FormatInt(n, 10) != text {
			return v, invalid("事件参数数字非法")
		}
		if f.Type == ruleengine.Enum && !slices.Contains(f.Members, n) {
			return v, invalid("事件参数枚举编码未在物模型中定义")
		}
		v.Int = n
	default:
		return v, invalid("事件参数类型不受支持")
	}
	return v, nil
}
