package ruleengine

import (
	"cmp"
	"container/heap"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"time"
)

const (
	orderActivate = iota
	orderInput
	orderWake
	orderLateInput
	orderChild
	orderReview
	orderReceipt
	orderTimeout
)

type virtualEvent struct {
	at                  time.Time
	order, seq, ordinal int
	object              string
	sample              *Sample
	timer               TimerIntent
	run                 *virtualRun
	receipt             Receipt
	review              *Decision
	signal              SignalEvidence
}

type calendarQueue []*virtualEvent

func (q calendarQueue) Len() int { return len(q) }
func (q calendarQueue) Less(i, j int) bool {
	a, b := q[i], q[j]
	return cmp.Or(a.at.Compare(b.at), cmp.Compare(a.order, b.order), cmp.Compare(a.seq, b.seq),
		cmp.Compare(a.receipt.Path, b.receipt.Path)) < 0
}
func (q calendarQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *calendarQueue) Push(x any) {
	e, ok := x.(*virtualEvent)
	if !ok {
		panic("ruleengine: 非法的虚拟事件类型")
	}
	*q = append(*q, e)
}

func (q *calendarQueue) Pop() any {
	i := len(*q) - 1
	e := (*q)[i]
	(*q)[i] = nil
	*q = (*q)[:i]
	return e
}

func (s *simulator) push(e *virtualEvent) {
	s.sequence++
	e.seq = s.sequence
	e.at = e.at.UTC()
	heap.Push(&s.queue, e)
}

func (s *simulator) pop() *virtualEvent {
	e, ok := heap.Pop(&s.queue).(*virtualEvent)
	if !ok {
		panic("ruleengine: 非法的虚拟事件类型")
	}
	return e
}

func (s *simulator) dispatch(ctx context.Context, e *virtualEvent) error {
	if e.at.Before(s.start) {
		return ErrInvalid
	}
	switch e.order {
	case orderActivate:
		return s.activate(ctx, e)
	case orderInput, orderLateInput:
		if s.result.Processed == simInputs {
			s.stop("TRUNCATED", "INPUT_COUNT", e)
			return nil
		}
		if e.sample.InputBytes > s.inputLeft {
			s.stop("TRUNCATED", "INPUT_BYTES", e)
			return nil
		}
		s.inputLeft -= e.sample.InputBytes
		if e.sample.Unavailable {
			s.stop("NOT_REPRODUCIBLE", "MISSING_HISTORY", e)
			return nil
		}
		if err := s.sample(ctx, e); err != nil {
			return err
		}
		if s.active() {
			s.result.Processed++
		}
		return nil
	default:
		s.derived++
		if s.derived > simEvents {
			s.stop("TRUNCATED", "DERIVED_EVENTS", e)
			return nil
		}
		switch e.order {
		case orderWake:
			return s.wake(ctx, e)
		case orderChild:
			return s.child(ctx, e)
		case orderReview:
			return s.review(e)
		default:
			return s.receipt(ctx, e)
		}
	}
}

func (s *simulator) activate(ctx context.Context, e *virtualEvent) error {
	obj := s.objects[e.object]
	if err := s.parameters(e, obj); err != nil {
		return err
	}
	if s.plan.window == nil {
		return nil
	}
	if obj.state.Revision > 0 {
		if !obj.state.FireTime.IsZero() {
			s.timer(e, obj)
		}
		return nil
	}
	in := Stimulus{Kind: Activate, Now: e.at, Envelope: obj.envelope(e.object, "activate")}
	return s.step(ctx, e, Frame{Params: obj.params}, in)
}

func (obj *objectSlot) envelope(id, mid string) Envelope {
	k := obj.state.Key
	return Envelope{TenantID: k.TenantID, BindingID: k.BindingID, ObjectID: k.ObjectID, DeviceID: id, MID: mid}
}

func (s *simulator) wake(ctx context.Context, e *virtualEvent) error {
	obj := s.objects[e.object]
	if obj.state.Generation != e.timer.Generation || !obj.state.FireTime.Equal(e.timer.FireTime) {
		return nil
	}
	mid := fmt.Sprintf("wake/%s/%d", e.object, e.timer.Generation)
	in := Stimulus{
		Kind: Wake, Now: e.at, Envelope: obj.envelope(e.object, mid),
		FireTime: e.timer.FireTime, Generation: e.timer.Generation,
	}
	return s.step(ctx, e, Frame{Params: obj.params}, in)
}

func (s *simulator) timer(e *virtualEvent, obj *objectSlot) {
	at := obj.state.FireTime
	if at.Before(e.at) {
		at = e.at
	}
	obj.timerOrdinal = e.ordinal
	timer := TimerIntent{Generation: obj.state.Generation, FireTime: obj.state.FireTime}
	s.push(&virtualEvent{at: at, order: orderWake, ordinal: e.ordinal, object: e.object, timer: timer})
}

func (s *simulator) sample(ctx context.Context, e *virtualEvent) error {
	obj := s.objects[e.object]
	sample := e.sample
	in := sample.Envelope
	in.Source = cmp.Or(in.Source, s.plan.def.Trigger.Kind)
	in.EventID = cmp.Or(in.EventID, sample.Key)
	in.Method = cmp.Or(in.Method, sample.Key)
	in.Topic = cmp.Or(in.Topic, sample.Key)
	in.PolicyID = cmp.Or(in.PolicyID, sample.Key)
	in.SecurityKind = cmp.Or(in.SecurityKind, sample.Key)
	k := obj.state.Key
	in.TenantID, in.BindingID, in.ObjectID = k.TenantID, k.BindingID, k.ObjectID
	digest, err := evidenceDigest(in)
	if err != nil {
		return err
	}
	if prior, ok := s.seen[in.MID]; ok {
		reason := "DUPLICATE"
		if digest != prior {
			reason = "MID_CONFLICT"
		}
		s.record(e, Record{Kind: "INPUT", Reason: reason})
		return nil
	}
	s.seen[in.MID] = digest
	if !s.plan.Match(in) {
		s.record(e, Record{Kind: "INPUT", Reason: "NO_MATCH"})
		return nil
	}
	if e.at.Before(obj.state.ValidFrom) {
		s.record(e, Record{Kind: "INPUT", Reason: "BEFORE_STATE_EPOCH"})
		return nil
	}
	frame := sample.Frame
	frame.Params = obj.params
	frame.ReadTime = cmp.Or(frame.ReadTime, e.at)
	return s.step(ctx, e, frame, Stimulus{Kind: Observe, Now: e.at, Envelope: in})
}

func (s *simulator) step(ctx context.Context, e *virtualEvent, frame Frame, in Stimulus) error {
	obj := s.objects[e.object]
	d, err := s.plan.Step(ctx, frame, obj.state, in)
	if err != nil {
		return err
	}
	if !s.account(e, d) {
		return nil
	}
	if s.plan.managed && len(d.Actions) > 0 {
		e.signal = s.plan.signal(obj.state, d.Next, in.Envelope)
	}
	if d.Changed && s.plan.window != nil {
		obj.state = d.Next
		s.checkReview(e, obj)
		digest, err := evidenceDigest(transition(obj.state))
		if err != nil {
			return err
		}
		state := "INACTIVE"
		if obj.state.Active {
			state = "ACTIVE"
		} else if obj.state.PossiblyActive {
			state = "POSSIBLY_ACTIVE"
		}
		s.record(e, Record{
			Kind: "STATE", Path: s.plan.windowID, State: state, Digest: digest,
			Generation: obj.state.Generation,
		})
	}
	if t := d.Timer; t != nil {
		op := "REGISTER"
		if t.Cancel {
			op = "CANCEL"
		} else {
			s.timer(e, obj)
		}
		s.record(e, Record{
			Kind: "TIMER", EventTime: t.FireTime, Path: s.plan.windowID, State: op,
			Generation: t.Generation,
		})
	}
	run := &virtualRun{plan: s.plan, object: e.object, ordinal: e.ordinal}
	if s.admit(e, run, obj, d) {
		return s.consume(e, run, d)
	}
	return nil
}

// 比较状态内容时不将不同编译版本的固定摘要和运行身份计入差异。
func transition(state Snapshot) Snapshot {
	state.Key = StateKey{}
	state.Semantic = [32]byte{}
	return state
}

func evidenceDigest(value any) ([32]byte, error) {
	data, err := json.Marshal(value, json.Deterministic(true), json.OmitZeroStructFields(true))
	if err != nil {
		return [32]byte{}, fmt.Errorf("ruleengine: 试跑投影摘要: %w", err)
	}
	return sha256.Sum256(data), nil
}

// 信号在原决定时冻结，配额放行后的延迟派发不能引用后来观测。
func (p *Plan) signal(before, after Snapshot, in Envelope) SignalEvidence {
	evidence := SignalEvidence{
		First: cmp.Or(after.Start, before.Start), Last: cmp.Or(after.Last, before.Last),
		Due: cmp.Or(after.Deadline, before.Deadline), Watermark: after.Watermark,
		Received: cmp.Or(in.ReceiveTime, after.Evidence.Received, before.Evidence.Received),
		Epoch:    after.Epoch, Count: cmp.Or(int64(after.Count), in.SampleCount), StateEpoch: after.Key.Epoch,
	}
	if p.window != nil {
		evidence.MaxGapMillis = p.window.MaxGap.Milliseconds()
	}
	if in.Source == Aggregate {
		evidence.First, evidence.Last, evidence.Count = in.WindowStart, in.WindowEnd, in.SampleCount
	}
	return evidence
}
