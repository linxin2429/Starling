package ruleengine

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/cronexpr"
)

const (
	maxDefinition = 64 << 10
	maxProjection = 32 << 10
	maxActions    = 16
	maxCandidates = 64
	maxLifetime   = 24 * time.Hour
)

type compiler struct {
	p           *Plan
	schema      Schema
	caps        Capabilities
	diagnostics []Diagnostic
	slots       map[string]Field
	reads       map[string]Read
	outputs     map[string]string
	dominators  map[string]uint64
	numbers     map[string]uint64
	ancestors   map[string]uint64
	prefix      map[string]bool
	costs       map[string]Cost
	ambiguous   map[string]bool
	uses        []expressionUse
}

// Compile 一次性核验声明、图、类型、能力、依赖和最坏预算。
// 返回非空诊断时没有可执行计划，调用方不得将未完成的草稿发布为可用规则。
func Compile(ctx context.Context, def Definition, schema Schema, caps Capabilities) (*Plan, []Diagnostic) {
	return compileGraph(ctx, def, schema, caps, nil)
}

func compileGraph(ctx context.Context, def Definition, schema Schema, caps Capabilities,
	advanced *advancedPlan,
) (*Plan, []Diagnostic) {
	if ctx.Err() != nil {
		return nil, []Diagnostic{{Reason: "CANCELED"}}
	}
	if len(def.Nodes) > 64 || len(def.Parameters) > 32 || len(def.Reads) > 32 {
		return nil, []Diagnostic{{Reason: "RULE_BUDGET_EXCEEDED"}}
	}
	d, err := cloneDefinition(def)
	if err != nil {
		return nil, []Diagnostic{{Reason: "RULE_DEFINITION_INVALID"}}
	}
	applyEnumContracts(&d, schema)
	normalize(&d)
	p := &Plan{
		advanced: advanced,
		def:      d, nodes: make(map[string]Node), expressions: make(map[string]*expression),
		branches:  make(map[branchKey]map[string]string),
		calendars: make(map[string]calendar), children: make(map[string]*Plan), managed: caps.Managed,
	}
	c := compiler{
		p: p, schema: schema, caps: caps, ambiguous: make(map[string]bool),
		slots: make(map[string]Field), reads: make(map[string]Read),
		outputs: make(map[string]string), numbers: make(map[string]uint64), prefix: make(map[string]bool),
		dominators: make(map[string]uint64), costs: make(map[string]Cost),
	}
	c.declarations()
	c.primary()
	c.indexNodes()
	if len(c.diagnostics) == 0 {
		c.validateGraph()
	}
	if len(c.diagnostics) == 0 {
		c.validateNodes(ctx)
	}
	if len(c.diagnostics) != 0 {
		return nil, sortedDiagnostics(c.diagnostics)
	}
	c.lifetimes()
	body := encodeParts(p.def)
	if advanced != nil {
		body = append(body, encodeParts(RuntimeV2, advanced.required)...)
	}
	if len(body) > maxDefinition {
		return nil, []Diagnostic{{Reason: "RULE_BUDGET_EXCEEDED"}}
	}
	p.seal(caps, schema, body)
	return p, nil
}

func (c *compiler) report(id, path, reason string) {
	c.diagnostics = append(c.diagnostics, Diagnostic{NodeID: id, Path: path, Reason: reason})
}

func (c *compiler) declarations() {
	d := c.p.def
	if d.FormatVersion != c.p.format() {
		c.report("", "format_version", "UNSUPPORTED_VERSION")
	}
	if !validName(d.EntryID) || len(d.Nodes) == 0 {
		c.report("", "entry_id", "INVALID_ENTRY")
	}
	if !c.validTrigger(d.Trigger) {
		c.report("", "trigger", "INVALID_TRIGGER")
	}
	if !validDuration(d.Guard.Cooldown, 0, maxWait) || d.Guard.Rate < 0 || d.Guard.Rate > 1000 {
		c.report("", "guard", "INVALID_GUARD")
	}
	cal, ok := makeCalendar(d.Guard.Calendar)
	if !ok {
		c.report("", "guard.calendar", "INVALID_CALENDAR")
	}
	c.p.calendars[""] = cal
	c.parameters(d.Parameters)
	devices := make(map[string]bool)
	for i := range d.Reads {
		r := d.Reads[i]
		c.declareRead(r)
		if r.Kind == Latest {
			devices[r.DeviceID] = true
		}
	}
	if len(devices) > 8 {
		c.report("", "reads", "RULE_BUDGET_EXCEEDED")
	}
}

func (c *compiler) parameters(params []Parameter) {
	for i := range params {
		param := &params[i]
		key := "params." + param.Key
		if _, dup := c.slots[key]; dup || !validParameter(*param) || !c.validDomain(param.Field) {
			c.report("", "parameters."+param.Key, "INVALID_PARAMETER")
		}
		c.slots[key] = param.Field
	}
}

func validFieldPath(path string) bool {
	if path == "" || len(path) > 256 || strings.Contains(path, "..") {
		return false
	}
	for _, r := range path {
		ascii := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9'
		if !ascii && !strings.ContainsRune("_.:[]", r) {
			return false
		}
	}
	return true
}

func (c *compiler) validTrigger(t Trigger) bool {
	if t.Historical && (!c.caps.Historical || t.Kind != Property) {
		return false
	}
	return c.validSource(t)
}

func (c *compiler) validSource(t Trigger) bool {
	switch t.Kind {
	case Property:
		return c.propertyTrigger(t)
	case Event:
		return validEvents(t.EventID, t.Fields)
	case Command:
		return t.Method != "" && validStates(t.States)
	case Raw:
		return t.Topic != "" && len(t.Topic) <= 256
	case Alarm:
		return t.PolicyID != "" && validAlarmChanges(t.States)
	case Status, Webhook, Manual, Child:
		return true
	case Security:
		return c.caps.Managed && validSecurityKind(t.SecurityKind)
	case Cron, Aggregate:
		return validSchedule(t)
	default:
		return false
	}
}

func validEvents(first string, others []string) bool {
	if !validFieldPath(first) || len(others) > 31 {
		return false
	}
	for i, id := range others {
		if id == first || !validFieldPath(id) || i > 0 && others[i-1] == id {
			return false
		}
	}
	return true
}

func validAlarmChanges(states []string) bool {
	if len(states) == 0 {
		return false
	}
	for i, state := range states {
		if i > 0 && states[i-1] == state {
			return false
		}
		switch state {
		case "RAISED", "ACKNOWLEDGED", "HANDLING", "CLEARED", "CLOSED", "RESUMED":
		default:
			return false
		}
	}
	return true
}

func validSecurityKind(kind string) bool {
	switch kind {
	case "AUTH_FAILURE", "CONNECTION_FLAP", "QUOTA_NEAR_LIMIT", "CERT_EXPIRING", "REGISTRATION_ANOMALY":
		return true
	default:
		return false
	}
}

func (c *compiler) primary() {
	d := &c.p.def
	if d.Trigger.Primary == "" {
		return
	}
	f := c.schema.Fields[d.Trigger.Primary]
	if f.Type == "" {
		for i := range d.Reads {
			r := &d.Reads[i]
			if r.Kind == Point && r.Path == d.Trigger.Primary {
				f = r.Field
				break
			}
		}
	}
	f.Members = slices.Sorted(slices.Values(f.Members))
	c.p.primary = f
}

func (c *compiler) propertyTrigger(t Trigger) bool {
	if len(t.Fields) == 0 || len(t.Fields) > 32 || t.Primary != "" && !slices.Contains(t.Fields, t.Primary) {
		return false
	}
	for i, s := range t.Fields {
		if !validFieldPath(s) || i > 0 && s == t.Fields[i-1] {
			return false
		}
		f, ok := c.schema.Fields[s]
		if !ok && (c.schema.Fields != nil || c.caps.RequireSchema) || ok && !c.validDomain(f) {
			return false
		}
	}
	return true
}

func validStates(states []string) bool {
	if len(states) == 0 || len(states) > 5 {
		return false
	}
	for i, s := range states {
		if i > 0 && states[i-1] == s {
			return false
		}
		switch s {
		case "SUCCEEDED", "FAILED", "EXPIRED", "CANCELED", "TIMEOUT":
		default:
			return false
		}
	}
	return true
}

func validSchedule(t Trigger) bool {
	s := t.Cron
	if _, err := cronexpr.Parse(s.Expression, s.TimeZone, s.TZDBVersion); err != nil {
		return false
	}
	if s.MisfirePolicy != "" && s.MisfirePolicy != "SKIP" && s.MisfirePolicy != "LATEST" {
		return false
	}
	if t.Kind == Cron {
		return true
	}
	a := t.Aggregate
	return validFieldPath(a.PropertyID) && validDuration(a.Width, time.Second, 31*24*time.Hour) &&
		a.Width%time.Second == 0 && a.MinSamples > 0 &&
		slices.Contains([]string{"COUNT", "SUM", "AVG", "MIN", "MAX", "FIRST", "LAST"}, a.Function)
}

func (c *compiler) declareRead(r Read) {
	path := "reads." + r.Alias
	if _, dup := c.reads[r.Alias]; dup || !validName(r.Alias) || !c.validDomain(r.Field) ||
		r.Type == Resource || !r.Type.valid() {
		c.report("", path, "INVALID_ALIAS")
		return
	}
	var ok bool
	switch r.Kind {
	case Point:
		ok = c.point(r)
	case Latest:
		c.p.cross = true
		ok = c.latest(r)
	case Output:
		ok = validFieldPath(r.Path)
	case Period:
		var cal calendar
		cal, ok = makeCalendar(r.Calendar)
		ok = ok && r.Type == Bool && len(r.Calendar.Intervals) > 0
		c.p.calendars[r.Alias] = cal
	}
	if !ok {
		c.report("", path, "INCOMPATIBLE_PROJECTION")
	}
	c.reads[r.Alias] = r
	c.slots["obs."+r.Alias] = r.Field
}

func (c *compiler) latest(r Read) bool {
	return !c.p.def.Trigger.Historical && r.DeviceID != "" && validFieldPath(r.Path) &&
		validDuration(r.MaxAge, time.Second, maxLifetime) &&
		c.compatible(r, c.schema.Devices[r.DeviceID], c.schema.Devices != nil)
}

func (c *compiler) point(r Read) bool {
	t := c.p.def.Trigger
	if r.Tolerance != nil && (!validDuration(*r.Tolerance, 0, maxWait) || t.Primary == "") {
		return false
	}
	switch r.Path {
	case "$event":
		return t.Kind == Event && r.Type == Text
	case "$state":
		return r.Type == Text && (t.Kind == Status || t.Kind == Alarm || t.Kind == Command)
	}
	return validFieldPath(r.Path) && c.compatible(r, c.schema.Fields, c.schema.Fields != nil)
}

func (c *compiler) compatible(r Read, fields map[string]Field, closed bool) bool {
	if !c.caps.RequireSchema && !closed {
		return true
	}
	f, ok := fields[r.Path]
	return ok && f.Type == r.Type && r.Unit == f.Unit &&
		(len(r.Members) == 0 || slices.Equal(slices.Sorted(slices.Values(f.Members)), r.Members))
}

func (c *compiler) indexNodes() {
	for _, n := range c.p.def.Nodes {
		if _, dup := c.p.nodes[n.ID]; dup || !validName(n.ID) || n.Version != componentVersion || !oneComponent(n) {
			c.report(n.ID, "nodes", "INVALID_COMPONENT")
			continue
		}
		c.p.nodes[n.ID] = n

		switch {
		case n.Window != nil:
			if c.p.window != nil {
				c.report(n.ID, "window", "MULTIPLE_WINDOWS")
			}
			c.p.window, c.p.windowID = n.Window, n.ID
		case n.Map != nil:
			for _, a := range n.Map.Outputs {
				c.output(n.ID, a.Key, a.Field)
			}
		case n.Transform != nil:
			for name, field := range n.Transform.Outputs {
				c.output(n.ID, name, field)
			}
		}
	}
}

func (c *compiler) output(id, key string, field Field) {
	name := "out." + id + "." + key
	if !validName(key) || !field.Type.valid() || !c.validDomain(field) {
		c.report(id, "outputs", "INVALID_OUTPUT")
	}
	c.slots[name], c.outputs[name] = field, id
}

func oneComponent(n Node) bool {
	total := 0
	for _, present := range []bool{
		n.Branch != nil, n.Fork != nil, n.Join != nil, n.Map != nil, n.Window != nil,
		n.Transform != nil, n.Action != nil, n.Stop != nil,
	} {
		if present {
			total++
		}
	}
	return total == 1
}
