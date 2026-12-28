package engine

import (
	"slices"
	"strings"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

func (d *decoder) node(v *rulev1.RuleNode) re.Node {
	out := re.Node{ID: v.Id, Version: int(v.Version)}
	switch x := v.Config.(type) {
	case *rulev1.RuleNode_Branch:
		b := x.Branch
		n := &re.Branch{
			Mode: strings.TrimPrefix(b.Mode.String(), "MODE_"), Otherwise: b.Otherwise,
			JoinID: b.JoinId,
		}
		for _, c := range b.Cases {
			n.Cases = append(n.Cases, re.Case{ID: c.Id, When: c.When, Next: c.Next})
		}
		out.Branch = n
	case *rulev1.RuleNode_Fork:
		f := &re.Fork{JoinID: x.Fork.JoinId}
		for _, p := range x.Fork.Paths {
			f.Paths = append(f.Paths, re.Case{ID: p.Id, Next: p.Next})
		}
		out.Fork = f
	case *rulev1.RuleNode_Join:
		j := x.Join
		out.Join = &re.Join{
			SourceID: j.SourceId, Mode: strings.TrimPrefix(j.Mode.String(), "MODE_"),
			Timeout: j.Timeout.AsDuration(), Next: j.Next, OnFailure: j.OnFailure,
		}
	case *rulev1.RuleNode_Map:
		out.Map = &re.Mapping{Outputs: d.assignments(x.Map.Outputs), Next: x.Map.Next}
	case *rulev1.RuleNode_Window:
		out.Window = d.window(x.Window)
	case *rulev1.RuleNode_Transform:
		if x.Transform.Script != v.Id {
			d.invalid()
		}
		out.Transform = d.transform(x.Transform)
	case *rulev1.RuleNode_Action:
		out.Action = d.action(x.Action)
	case *rulev1.RuleNode_Stop:
		out.Stop = &re.Stop{Reason: x.Stop.Reason}
	default:
		d.invalid()
	}
	return out
}

func (d *decoder) assignments(values []*rulev1.RuleAssignment) []re.Assignment {
	out := make([]re.Assignment, 0, len(values))
	for _, v := range values {
		out = append(out, re.Assignment{
			Key: v.Key, Unit: v.Unit, Type: scalar(v.Type),
			Expression: v.GetExpression(), Literal: d.optional(v.GetLiteral()),
		})
	}
	return out
}

func (d *decoder) transform(t *rulev1.RuleTransform) *re.Transform {
	out := &re.Transform{
		Script: t.Script, Digest: t.Digest, Timeout: t.Timeout.AsDuration(),
		Inputs: d.assignments(t.Inputs), Next: t.Next, OnFailure: t.OnFailure,
		Outputs: make(map[string]re.Field, len(t.Outputs)),
	}
	for _, o := range t.Outputs {
		if _, ok := out.Outputs[o.Key]; ok {
			d.invalid()
		}
		out.Outputs[o.Key] = re.Field{Type: scalar(o.Type), Unit: o.Unit}
	}
	return out
}

func (d *decoder) window(v *rulev1.RuleWindow) *re.Window {
	w := &re.Window{
		Lateness: duration(v.Lateness), LastReads: slices.Clone(v.LastReads),
		OnEnter: v.OnEnter, OnExit: v.OnExit,
	}
	switch x := v.Operator.(type) {
	case *rulev1.RuleWindow_Hold:
		h := x.Hold
		w.Kind, w.Enter, w.Exit = re.Hold, h.Enter, h.Exit
		w.EnterFor, w.ExitFor = h.EnterFor.AsDuration(), h.ExitFor.AsDuration()
		w.MaxGap, w.RepeatAfter = h.MaxGap.AsDuration(), h.RepeatInterval.AsDuration()
	case *rulev1.RuleWindow_Quiet:
		q := x.Quiet
		w.Kind, w.When, w.Cancel, w.Width = re.Quiet, q.When, q.Cancel, q.Width.AsDuration()
	case *rulev1.RuleWindow_PeriodLast:
		q := x.PeriodLast
		w.Kind, w.When, w.Cancel, w.Width = re.LastInPeriod, q.When, q.Cancel, q.Width.AsDuration()
	case *rulev1.RuleWindow_Consecutive:
		c := x.Consecutive
		w.Kind, w.When, w.Count, w.MaxGap = re.Consecutive, c.When, int(c.Count), c.MaxGap.AsDuration()
	case *rulev1.RuleWindow_RollingCount:
		c := x.RollingCount
		w.Kind, w.When, w.Count, w.Width = re.CountIn, c.When, int(c.Count), c.Width.AsDuration()
	case *rulev1.RuleWindow_Change:
		c := x.Change
		w.Kind, w.Alias, w.Epsilon = re.Change, c.Alias, c.Epsilon
		w.Direction, w.MaxGap = strings.TrimPrefix(c.Direction.String(), "DIRECTION_"), c.MaxGap.AsDuration()
	case *rulev1.RuleWindow_Missing:
		w.Kind = re.Missing
		w.FirstGrace, w.Width = x.Missing.FirstGrace.AsDuration(), x.Missing.MissingInterval.AsDuration()
	case *rulev1.RuleWindow_Offline:
		w.Kind, w.Width = re.Offline, x.Offline.OfflineDuration.AsDuration()
	case *rulev1.RuleWindow_Security:
		w.Kind = re.SecurityWindow
	default:
		d.invalid()
	}
	return w
}
