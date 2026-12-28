package workflow

import (
	"cmp"
	"encoding/json/v2"
	"slices"
	"strconv"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

func (e *Engine) newExecution(in Input, ev ruleengine.Envelope, d *Decision, at time.Time) (*Execution, error) {
	b := d.Binding
	if ev.Hop < 0 || ev.Hop > 8 {
		return nil, invalid("联动跳数无效")
	}
	if len(d.After.Actions) > 0 {
		ev.RootMID = cmp.Or(d.After.Actions[0].Cause.RootMID, ev.RootMID)
	}
	v := ExecutionView{
		ID: e.IDs.New().String(), TenantID: b.TenantID, RuleID: b.RuleID, ReleaseID: b.ReleaseID,
		VersionID: b.VersionID,
		BindingID: b.BindingID, BindingRevision: b.BindingRevision, InputMID: ev.MID, RootMID: ev.RootMID,
		CausationMID: ev.CausationMID, Hop: int32(ev.Hop), SourceKind: string(ev.Source),
		ObjectType: in.ObjectType, ObjectID: ev.ObjectID, Status: Waiting, Revision: 1,
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(24 * time.Hour), Trace: d.After.Trace,
		Restricted: in.ObjectType != "DEVICE" || slices.ContainsFunc(b.Members,
			func(m Member) bool { return m.DeviceID != ev.ObjectID }),
	}
	if in.Parent != nil {
		v.Deadline = earlier(v.Deadline, in.Parent.Deadline)
	}
	if d.After.Cursor != nil {
		v.Deadline = earlier(v.Deadline, d.After.Cursor.Deadline)
	}
	if len(d.After.Actions) == 0 {
		v.Status, v.CompletedAt = Succeeded, at
		if d.After.Outcome == Failed || d.After.Outcome == Unknown {
			v.Status = d.After.Outcome
		}
	}
	x := &Execution{View: v, Cursor: d.After.Cursor}
	for idx := range d.After.Actions {
		intent := d.After.Actions[idx]
		a, err := e.buildAction(in, ev, d, x.View, intent, at)
		if err != nil {
			return nil, err
		}
		x.Actions = append(x.Actions, a)
	}
	x.View.ActionCount = len(x.Actions)
	return x, nil
}

func earlier(a, b time.Time) time.Time {
	if b.IsZero() || !a.IsZero() && a.Before(b) {
		return a
	}
	return b
}

func (e *Engine) buildAction(in Input, ev ruleengine.Envelope, d *Decision, exec ExecutionView,
	it ruleengine.Intent, at time.Time,
) (Action, error) {
	b := d.Binding
	if it.Path == "" || it.NodeID == "" || it.Cause.Hop < 0 || it.Cause.Hop > 8 {
		return Action{}, invalid("动作路径或跳数非法")
	}
	item := Dispatch{
		TenantID: b.TenantID, DispatchID: e.IDs.New().String(), ActionID: e.IDs.New().String(),
		RequestID:   uuid.NewV4().String(),
		ExecutionID: exec.ID, RuleID: b.RuleID, BindingID: b.BindingID, BindingRevision: b.BindingRevision,
		VersionID: b.VersionID, NodeID: it.NodeID, DestinationID: it.Target, TargetRevision: it.Revision,
		RouteRevision: it.Revision, SchemaRevision: it.Revision, Grant: b.Grant, Members: b.Members,
		ScopeRevision:       b.ScopeRevision,
		MembershipSegmentID: b.MembershipSegmentID, ProductID: ev.ProductID, DeviceID: ev.DeviceID,
		ObjectType: exec.ObjectType, ObjectID: exec.ObjectID, InputMID: cmp.Or(it.Cause.MID, exec.InputMID),
		RootMID: cmp.Or(it.Cause.RootMID, exec.RootMID), Hop: int32(it.Cause.Hop), EventTime: it.EventTime,
		Deadline: earlier(exec.Deadline, it.Deadline), Kind: string(it.Kind), SourceKind: exec.SourceKind,
		TopicClass: ev.Topic, ContentType: "application/json",
	}
	item.CausationMID = item.InputMID
	item.SelectedAt = ev.ReceiveTime
	if in.Wake != nil || d.Selected != nil {
		item.SelectedAt = at
	}
	item.SecuritySource, item.SecurityScope = in.SecuritySource, in.SecurityScope
	if in.Parent != nil {
		if err := inherit(&item, *in.Parent); err != nil {
			return Action{}, err
		}
	}
	if item.DestinationID == "current" {
		item.DestinationID = item.DeviceID
	}
	if item.EventTime.IsZero() {
		item.EventTime = ev.EventTime
	}
	if entry := in.Trigger; entry != nil {
		item.ActorID, item.AccessKeyRef, item.AppRevision, item.Initiator = entry.ActorID, entry.AccessKeyRef,
			entry.AppRevision, entry.Grant
	}
	a := Action{
		Dispatch: item, Intent: it, ModelVersion: b.ModelVersion, ScriptVersion: b.ScriptVersion,
		View: ActionView{
			ID: item.ActionID, ExecutionID: exec.ID, NodeID: it.NodeID, Kind: item.Kind, StepPath: it.Path,
			Status: Ready, Revision: 1, CreatedAt: at, UpdatedAt: at, Deadline: item.Deadline,
		},
	}
	if syncCall, ok := b.Synchronous[it.NodeID]; ok && it.Kind == ruleengine.InvokeService {
		a.Synchronous = new(syncCall)
	}
	e.admitAction(&a, d, at)
	if err := e.fillIntent(&a, in, d); err != nil {
		return Action{}, err
	}
	return a, nil
}

func (e *Engine) fillIntent(a *Action, in Input, d *Decision) error {
	if waitsForReceipt(a.Intent.Kind) {
		a.View.Status = Waiting
	}
	switch a.Intent.Kind {
	case ruleengine.ManagedSignal, ruleengine.Signal:
		if a.Intent.Kind == ruleengine.ManagedSignal {
			a.Dispatch.DestinationID = d.Binding.PolicyID
			a.Dispatch.TargetRevision = d.Binding.PolicyRevision
		}
		ev, err := signalEvidence(in, d, a.Intent)
		if err != nil {
			return err
		}
		a.Evidence = ev
	case ruleengine.Sink, ruleengine.Subscription, ruleengine.PublishTopic, ruleengine.M2M, ruleengine.Script:
		if a.Intent.Kind == ruleengine.Subscription && a.Dispatch.SourceKind == string(ruleengine.Raw) {
			a.Dispatch.Payload = in.Raw
			a.Dispatch.ContentType = "application/octet-stream"
			return nil
		}
		payload, err := MarshalValues(a.Intent.Inputs)
		if err != nil {
			return err
		}
		a.Dispatch.Payload = payload
	case ruleengine.Notify:
		a.NotificationID = e.IDs.New().String()
	case ruleengine.Delay:
		if a.Intent.FireTime.IsZero() || a.Intent.FireTime.After(a.Dispatch.Deadline) {
			return invalid("延迟超过执行截止")
		}
		a.View.Status = Waiting
	default:
	}
	return nil
}

func waitsForReceipt(kind ruleengine.ActionKind) bool {
	return kind == ruleengine.Sink || kind == ruleengine.Subscription || kind == ruleengine.Notify
}

// MarshalValues 只编码显式获准的字段。整数以十进制直接编码，避免经过 float64 丢失精度。
func MarshalValues(values map[string]ruleengine.Value) ([]byte, error) {
	out := make(map[string]any, len(values))
	for k, v := range values {
		switch v.Type {
		case ruleengine.Int, ruleengine.Enum, ruleengine.Date, ruleengine.Duration:
			out[k] = v.Int
		case ruleengine.Bool:
			out[k] = v.Bool
		case ruleengine.Double:
			out[k] = v.Double
		case ruleengine.Resource, ruleengine.Text:
			out[k] = v.Text
		default:
			return nil, invalid("动作包含未证实的字段")
		}
	}
	return json.Marshal(out, json.Deterministic(true))
}

func signalEvidence(in Input, d *Decision, it ruleengine.Intent) (Evidence, error) {
	ev := in.Envelope
	s := d.After.Next
	if s.Key.Epoch == "" {
		s = d.Before.Snapshot
	}
	x := Evidence{
		Kind: "SCENE", Identifier: cmp.Or(d.Binding.Definition.Trigger.Primary, ev.EventID),
		Source: in.SecuritySource, Scope: in.SecurityScope, SecurityKind: ev.SecurityKind, Epoch: s.Epoch,
		StateEpoch: s.Key.Epoch, First: s.Start, Last: s.Last, Due: s.Deadline, Watermark: s.Watermark,
		Received: ev.ReceiveTime, Count: int64(s.Count),
	}
	if it.Kind == ruleengine.ManagedSignal {
		x.Kind = managedKind(d.Binding.Definition, &x)
	}
	if x.First.IsZero() {
		x.First = d.Before.Snapshot.Start
	}
	if x.Due.IsZero() {
		x.Due = d.Before.Snapshot.Deadline
	}
	if x.Last.IsZero() {
		x.Last = d.Before.Snapshot.Last
	}
	if x.Count == 0 {
		x.Count = ev.SampleCount
	}
	dimensions := d.Binding.Dimensions
	if it.Kind == ruleengine.Signal {
		dimensions = d.Binding.SignalDimensions[it.NodeID]
	}
	for _, dim := range dimensions {
		value := dim.Constant
		if value == "" {
			v, ok := it.Inputs[dim.Identifier]
			if !ok {
				v = ev.Fields[dim.Identifier].Value
			}
			switch v.Type {
			case ruleengine.Int, ruleengine.Enum:
				value = strconv.FormatInt(v.Int, 10)
			case ruleengine.Bool:
				value = strconv.FormatBool(v.Bool)
			case ruleengine.Text:
				value = v.Text
			default:
				return Evidence{}, invalid("缺少告警去重维度")
			}
		}
		x.DedupValues = append(x.DedupValues, value)
	}
	return x, nil
}

func managedKind(def ruleengine.Definition, x *Evidence) string {
	switch def.Trigger.Kind {
	case ruleengine.Security:
		return "PLATFORM"
	case ruleengine.Event:
		return "EVENT"
	case ruleengine.Aggregate:
		return "AGGREGATE"
	default:
	}
	for idx := range def.Reads {
		r := def.Reads[idx]
		if r.Path == x.Identifier {
			x.Unit = r.Unit
		}
	}
	for _, n := range def.Nodes {
		if n.Window == nil {
			continue
		}
		x.MaxGapMillis = n.Window.MaxGap.Milliseconds()
		switch n.Window.Kind {
		case ruleengine.Offline:
			return "OFFLINE_DURATION"
		case ruleengine.Missing:
			return "MISSING_POINT"
		default:
		}
	}
	return "THRESHOLD"
}

// inherit 冻结完整父链。四层场景最多有三个祖先，禁止在中间层重新签发或重置截止。
func inherit(dst *Dispatch, parent Dispatch) error {
	if len(parent.Ancestors) >= 3 || parent.Kind != string(ruleengine.CallScene) ||
		parent.TenantID != dst.TenantID || parent.RootMID != dst.RootMID || parent.ActionID != dst.InputMID {
		return forbidden()
	}
	dst.Ancestors = slices.Clone(parent.Ancestors)
	parent.Ancestors, parent.Payload = nil, nil
	dst.Ancestors = append(dst.Ancestors, parent)
	dst.ActorID, dst.AccessKeyRef = parent.ActorID, parent.AccessKeyRef
	dst.AppRevision, dst.Initiator = parent.AppRevision, parent.Initiator
	dst.Deadline = earlier(dst.Deadline, parent.Deadline)
	return nil
}
