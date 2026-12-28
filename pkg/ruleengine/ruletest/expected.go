package ruletest

import (
	"time"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

func (set *examples) expected(c *Case, index int, want *expectation) re.Decision {
	s := c.Initial
	d := re.Decision{Changed: !want.Unchanged, Required: !want.Ignore, Nodes: 1}
	if want.Unchanged || want.Ignore {
		if index > 0 {
			s = c.Steps[index-1].Expected.Next
		}
		d.Changed = false
	} else {
		s.Revision = want.Revision
		s.Generation = want.Generation
		s.FireTime = set.at(want.Fire)
		s.Deadline = set.at(want.Deadline)
		s.Watermark = set.at(want.Watermark)
		s.LastSignal = set.at(want.SignalAt)
		s.Active = want.Active
		s.PossiblyActive = want.Possible
		s.Recovering = want.Recovering
		for _, n := range want.Queue {
			s.Queue = append(s.Queue, c.queued(n))
		}
		if want.First != 0 {
			o := c.queued(want.First)
			s.FirstCause = o.Cause
			s.Start = o.Time
			s.Count = want.Count
			s.Evidence = c.queued(want.Last)
			s.Last = s.Evidence.Time
			s.Evidence.Values = nil
			s.Evidence.Sources = []string{s.Evidence.Cause.MID}
			if want.Signal != "" {
				s.Evidence.Cause = s.FirstCause
			}
		}
	}
	if want.Timer != "" {
		d.Timer = &re.TimerIntent{Generation: s.Generation, FireTime: s.FireTime, Cancel: want.Timer == "CANCEL"}
	}
	d.Next = s
	if want.Ignore || want.Reason == "STALE_TIMER" {
		d.Nodes = 0
	}
	if want.Signal != "" {
		c.expectAction(index, want.Signal, &d)
	}
	want.trace(&d)
	return d
}

func (c *Case) queued(index int) re.Observation {
	e := &c.Steps[index-1].Stimulus.Envelope
	return re.Observation{
		Time: e.EventTime, Received: e.ReceiveTime, Cause: re.Cause{MID: e.MID, RootMID: e.MID},
		Values: map[string]re.Reading{"obs.t": e.Fields["temp"]},
	}
}

func (c *Case) expectAction(i int, signal string, d *re.Decision) {
	in := &c.Steps[i].Stimulus
	mid := in.Envelope.MID
	node := "hot"
	if signal == "CLEAR" {
		node = "cool"
		d.Recovery = true
	}
	deadline := in.Now.Add(24 * time.Hour)
	root := d.Next.FirstCause.RootMID
	cause := re.Cause{MID: mid, RootMID: root, CausationMID: mid}
	d.Nodes++
	d.Outcome = "PENDING"
	d.Cursor = &re.Cursor{
		PlanDigest: c.Plan.Digest(), Cause: cause, EventTime: d.Next.LastSignal, Deadline: deadline, Steps: 1,
		Pending: map[string]re.Pending{node: {NodeID: node, Deadline: deadline}},
	}
	cause.Hop = 1
	d.Actions = []re.Intent{{
		Kind: re.ManagedSignal, Path: node, NodeID: node, Signal: signal, Completion: "ACCEPTED", Cause: cause,
		EventTime: d.Next.LastSignal, Deadline: deadline,
	}}
}

func (want *expectation) trace(d *re.Decision) {
	id := d.Next.Key.NodeID
	if want.Reason != "" {
		d.Diagnostics = append(d.Diagnostics, re.Diagnostic{NodeID: id, Reason: want.Reason})
		d.Trace = append(d.Trace, re.Trace{NodeID: id, Reason: want.Reason})
	}
	for i, v := range want.Eval {
		path := []string{"enter", "exit"}[i]
		r := re.Trace{NodeID: id, Path: path, Truth: v}
		if v == re.Unknown || v == re.Invalid {
			r.Reason = want.Reason
			d.Diagnostics = append(d.Diagnostics, re.Diagnostic{NodeID: id, Path: path, Reason: want.Reason})
		}
		d.Trace = append(d.Trace, r)
	}
}
