package ruleengine

import (
	"cmp"
	"slices"
	"time"
)

// Match 对已核实的输入二次核对精确触发条件，绝不把只读依赖当成触发器。
func (p *Plan) Match(in Envelope) bool {
	t := p.def.Trigger
	if in.Simulated || t.Kind != in.Source || in.Backfill && !t.Historical {
		return false
	}
	return t.matches(in)
}

func (t Trigger) matches(in Envelope) bool {
	switch t.Kind {
	case Property:
		return propertyMatch(t, in)
	case Event:
		return in.EventID == t.EventID || slices.Contains(t.Fields, in.EventID)
	case Command:
		return in.Method == t.Method && in.provenTerminal() && slices.Contains(t.States, in.State)
	case Alarm:
		return in.PolicyID == t.PolicyID && slices.Contains(t.States, in.State)
	case Raw:
		return in.Topic == t.Topic
	case Security:
		return in.SecurityKind == t.SecurityKind
	case Status:
		return statusRank(in.State) > 0 && in.Epoch > 0
	default:
		return true
	}
}

func (e Envelope) provenTerminal() bool {
	return !e.EventTime.IsZero() && e.Revision > 0 && e.TerminalRevision == e.Revision &&
		e.DeliveryUnconfirmed != nil && !*e.DeliveryUnconfirmed
}

func propertyMatch(t Trigger, in Envelope) bool {
	for _, k := range t.Fields {
		r, ok := in.Fields[k]
		if !ok {
			continue
		}
		if t.Historical || eligible(r, in.ReceiveTime) {
			return true
		}
	}
	return false
}

func eligible(r Reading, recv time.Time) bool {
	return r.Eligible && r.ModelVersion > 0 && !r.SampleTime.IsZero() && !recv.IsZero() &&
		!r.SampleTime.After(recv)
}

func statusRank(state string) int {
	switch state {
	case "ONLINE":
		return 1
	case "SLEEP":
		return 2
	case "OFFLINE":
		return 3
	default:
		return 0
	}
}

func (p *Plan) eventTime(e Envelope) time.Time {
	t := p.def.Trigger
	if t.Kind == Property && t.Primary != "" && (p.window != nil || eligible(e.Fields[t.Primary], e.ReceiveTime)) {
		return e.Fields[t.Primary].SampleTime
	}
	if t.Kind == Raw {
		return e.ReceiveTime
	}
	if t.Kind == Aggregate || t.Kind == Security {
		return e.WindowEnd
	}
	return e.EventTime
}

func (p *Plan) project(f Frame, e Envelope, at time.Time) (map[string]Reading, error) {
	out := make(map[string]Reading, len(p.def.Reads))
	size := 0
	for i := range p.def.Reads {
		r := &p.def.Reads[i]
		var value Reading
		switch r.Kind {
		case Point:
			value = p.pointValue(*r, e, at)
		case Latest:
			value = latestValue(*r, f)
		case Period:
			value.Value = Value{Type: Bool, Bool: p.calendars[r.Alias].open(at)}
		default:
			continue
		}
		if value.Reason == "" && !value.Invalid && (!r.accepts(value.Value) || value.Unit != r.Unit) {
			value = Reading{Reason: "FIELD_TYPE", Invalid: true}
		}
		size += len(value.Value.Text) + len(value.Unit) + len(value.Reason) + 40
		if size > maxProjection {
			return nil, ErrBudget
		}
		out["obs."+r.Alias] = value
	}
	return out, nil
}

func (p *Plan) pointValue(r Read, e Envelope, at time.Time) Reading {
	switch r.Path {
	case "$event":
		return Reading{Value: Value{Type: Text, Text: e.EventID}}
	case "$state":
		return Reading{Value: Value{Type: Text, Text: e.State}}
	}
	v, ok := e.Fields[r.Path]
	if !ok {
		return Reading{Reason: "MISSING_FIELD"}
	}
	if e.Source == Property && !p.def.Trigger.Historical && !eligible(v, e.ReceiveTime) {
		return Reading{Reason: "INELIGIBLE"}
	}
	if v.SampleTime.IsZero() && e.Source != Property {
		v.SampleTime = at
	}
	if r.Tolerance != nil && (v.SampleTime.IsZero() || v.SampleTime.Sub(at).Abs() > *r.Tolerance) {
		return Reading{Reason: "SAMPLE_SKEW"}
	}
	if v.Invalid || v.Reason != "" {
		return Reading{Invalid: v.Invalid, Reason: cmp.Or(v.Reason, "FIELD_TYPE")}
	}
	return v
}

func latestValue(r Read, f Frame) Reading {
	v, ok := f.Latest[r.DeviceID][r.Path]
	switch {
	case !ok:
		return Reading{Reason: "MISSING_FIELD"}
	case v.Invalid || v.Reason != "":
		return Reading{Invalid: v.Invalid, Reason: cmp.Or(v.Reason, "FIELD_TYPE")}
	case !v.Complete:
		return Reading{Reason: "INCOMPLETE"}
	case !v.Proven || !v.Eligible || v.ModelVersion <= 0:
		return Reading{Reason: "UNPROVEN"}
	case f.ReadTime.IsZero() || v.SampleTime.IsZero():
		return Reading{Reason: "MISSING_TIME"}
	case v.SampleTime.After(f.ReadTime):
		return Reading{Reason: "FUTURE"}
	case f.ReadTime.Sub(v.SampleTime) > r.MaxAge:
		return Reading{Reason: "STALE"}
	default:
		return v
	}
}

func (p *Plan) addOutputs(vars map[string]Reading, id string, outputs map[string]Reading) {
	for key := range outputs {
		v := outputs[key]
		vars["out."+id+"."+key] = v
	}
	for i := range p.def.Reads {
		r := &p.def.Reads[i]
		if r.Kind == Output {
			if v, ok := vars["out."+r.Path]; ok {
				vars["obs."+r.Alias] = v
			}
		}
	}
}

func (p *Plan) retain(vars map[string]Reading) map[string]Reading {
	out := make(map[string]Reading, len(p.window.LastReads))
	for _, alias := range p.window.LastReads {
		key := "obs." + alias
		if v, ok := vars[key]; ok {
			out[key] = v
		}
	}
	return out
}

func (e Envelope) cause() Cause {
	return Cause{MID: e.MID, RootMID: cmp.Or(e.RootMID, e.MID), CausationMID: e.CausationMID, Hop: e.Hop}
}

func (p *Plan) renews(e Envelope) bool {
	v := e.Fields[p.def.Trigger.Primary]
	if v.Invalid || v.Reason != "" || !v.Value.Valid() {
		return false
	}
	return p.primary.Type == "" || p.primary.accepts(v.Value) && p.primary.Unit == v.Unit
}
