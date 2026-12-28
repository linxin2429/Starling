//go:build integration

package p3

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/ruleengine/ruletest"
)

// 能力表只声明本宿主能离线复核的集合。没有可插拔网络、授权查询或脚本兜底。
type localCapabilities struct {
	operator   re.Operator
	action     re.ActionKind
	zone       *time.Location
	fields     map[string]re.Field
	device     string
	authorized re.StateKey
	version    [32]byte
	limits     re.Cost
}

func availableFor(c *ruletest.Case) localCapabilities {
	return localCapabilities{
		operator: re.Hold, action: re.ManagedSignal, zone: time.UTC,
		fields: map[string]re.Field{"temp": {Type: re.Double, Unit: "℃"}},
		device: c.Initial.Key.ObjectID, authorized: c.Initial.Key, version: c.Plan.Digest(),
		limits: re.Cost{Nodes: 3, Edges: 2, Depth: 1, Width: 1, Actions: 1, Expressions: 64, Duration: 24 * time.Hour},
	}
}

func (a *localCapabilities) allows(p *re.Plan, key re.StateKey) bool {
	if a.authorized != key || a.version != p.Digest() || key.ObjectType != "DEVICE" || a.device != key.ObjectID {
		return false
	}
	def, cost := p.Definition(), p.Cost()
	if def.FormatVersion != 1 || def.Trigger.Kind != re.Property || def.EntryID != key.NodeID ||
		a.zone != time.UTC || len(def.Guard.Calendar.Intervals) > 0 {
		return false
	}
	for _, field := range def.Trigger.Fields {
		if _, ok := a.fields[field]; !ok {
			return false
		}
	}
	for i := range def.Reads {
		read := &def.Reads[i]
		field, ok := a.fields[read.Path]
		if !ok || read.Kind != re.Point || read.Type != field.Type || read.Unit != field.Unit {
			return false
		}
	}
	for _, node := range def.Nodes {
		if node.Version != 1 {
			return false
		}
		switch {
		case node.Window != nil && node.Window.Kind == a.operator:
		case node.Action != nil && node.Action.Kind == a.action:
		default:
			return false
		}
	}
	limit := a.limits
	return cost.Nodes <= limit.Nodes && cost.Edges <= limit.Edges && cost.Depth <= limit.Depth &&
		cost.Width <= limit.Width && cost.Actions <= limit.Actions && cost.Expressions <= limit.Expressions &&
		cost.Duration <= limit.Duration
}

// 重开文件后，检查点恢复与激活分开执行。失效的运行许可不会随文件恢复。
type activation struct {
	version [32]byte
	from    time.Time
}

func (a activation) covers(d delivery) bool {
	key, e := d.prior.Key, d.input.Envelope
	return !a.from.IsZero() && a.from.Equal(d.prior.ValidFrom) && a.version == d.plan.Digest() &&
		e.TenantID == key.TenantID && e.BindingID == key.BindingID && e.DeviceID == key.ObjectID &&
		e.ObjectID == key.ObjectID && e.MID != "" && e.Source == re.Property
}

func (h *localHost) activate(c *ruletest.Case, a localCapabilities) error {
	key := c.Initial.Key
	if !a.allows(c.Plan, key) {
		delete(h.active, key)
		return missingCapability
	}
	h.active[key] = activation{version: c.Plan.Digest(), from: c.Initial.ValidFrom}
	return nil
}

func TestBoltCapabilities(t *testing.T) {
	all := ruletest.Load(t)
	c := &all[0]
	cases := map[string]func(*localCapabilities){
		"operator":      func(a *localCapabilities) { a.operator = re.Change },
		"action":        func(a *localCapabilities) { a.action = re.Notify },
		"timezone":      func(a *localCapabilities) { a.zone = nil },
		"field":         func(a *localCapabilities) { delete(a.fields, "temp") },
		"unit":          func(a *localCapabilities) { a.fields["temp"] = re.Field{Type: re.Double, Unit: "℉"} },
		"resource":      func(a *localCapabilities) { a.device = "" },
		"authorization": func(a *localCapabilities) { a.authorized.TenantID = "" },
		"version":       func(a *localCapabilities) { a.version = [32]byte{} },
		"nodes":         func(a *localCapabilities) { a.limits.Nodes = 2 },
		"actions":       func(a *localCapabilities) { a.limits.Actions = 0 },
		"expressions":   func(a *localCapabilities) { a.limits.Expressions = 0 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			h := openFixture(t, c)
			a := availableFor(c)
			mutate(&a)
			require.ErrorIs(t, h.activate(c, a), missingCapability)
			d := delivery{plan: c.Plan, prior: c.Initial, frame: c.Steps[0].Frame, input: c.Steps[0].Stimulus}
			_, _, err := h.apply(t.Context(), d, "")
			require.ErrorIs(t, err, missingCapability)
			require.Empty(t, h.image(t)[seen])
		})
	}
}
