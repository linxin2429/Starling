package workflow

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

type latestValues = map[string]map[string]LatestObservation

func (e *Engine) readLatest(ctx context.Context, in Input, bs []Binding) (latestValues, error) {
	if in.Wake != nil || in.Activate {
		return nil, nil
	}
	keys := map[string][]string{}
	requested := 0
	for i := range bs {
		for idx := range bs[i].Definition.Reads {
			r := bs[i].Definition.Reads[idx]
			if r.Kind == ruleengine.Latest && !slices.Contains(keys[r.DeviceID], r.Path) {
				keys[r.DeviceID] = append(keys[r.DeviceID], r.Path)
				requested++
			}
		}
	}
	if len(keys) == 0 {
		return nil, nil
	}
	if len(keys) > 32 || requested > 128 {
		return nil, budgetExceeded()
	}
	if e.Latest == nil {
		return nil, unknown("跨设备来源证明未启用")
	}
	return e.Latest.Read(ctx, in.Envelope.TenantID, keys)
}

func freeze(b Binding, all latestValues, at time.Time) ruleengine.Frame {
	f := ruleengine.Frame{Params: b.Parameters, ReadTime: at}
	for idx := range b.Definition.Reads {
		r := b.Definition.Reads[idx]
		if r.Kind != ruleengine.Latest {
			continue
		}
		value, ok := all[r.DeviceID][r.Path]
		if !ok {
			continue
		}
		if f.Latest == nil {
			f.Latest = make(map[string]map[string]ruleengine.Reading)
		}
		if f.Latest[r.DeviceID] == nil {
			f.Latest[r.DeviceID] = make(map[string]ruleengine.Reading)
		}
		f.Latest[r.DeviceID][r.Path] = approvedObservation(b.Members, r, value)
	}
	return f
}

func approvedObservation(members []Member, r ruleengine.Read, v LatestObservation) ruleengine.Reading {
	if v.Reading.Reason != "" {
		return v.Reading
	}
	for i := range members {
		m := &members[i]
		if m.DeviceID == r.DeviceID && m.MembershipSegmentID != "" && m.ProductID == v.ProductID &&
			m.ModelVersion == v.Reading.ModelVersion && m.ModelVersion > 0 {
			return typed(v.Reading, r.Field)
		}
	}
	return ruleengine.Reading{Reason: "MODEL_MISMATCH"}
}

// typed 仅恢复线上传输合并的整数子类型和模型单位，禁止跨数值类型猜测。
func typed(v ruleengine.Reading, field ruleengine.Field) ruleengine.Reading {
	if v.Value.Type == ruleengine.Int && (field.Type == ruleengine.Enum || field.Type == ruleengine.Date) {
		v.Value.Type = field.Type
	}
	if v.Unit == "" {
		v.Unit = field.Unit
	}
	return v
}

func project(in Input, b Binding) ruleengine.Stimulus {
	ev := in.Envelope
	ev.BindingID = b.BindingID
	ev.ProductID = cmp.Or(ev.ProductID, b.ProductID)
	ev.DeviceID = cmp.Or(ev.DeviceID, b.DeviceID)
	ev.ObjectID = cmp.Or(ev.ObjectID, ev.DeviceID, b.BindingID)
	ev.RootMID = cmp.Or(ev.RootMID, ev.MID)
	ev.Fields = maps.Clone(ev.Fields)
	for idx := range b.Definition.Reads {
		r := b.Definition.Reads[idx]
		if v, ok := ev.Fields[r.Path]; ok && r.Kind == ruleengine.Point {
			ev.Fields[r.Path] = typed(v, r.Field)
		}
	}
	// 缺报规则只用主测点判断是否上报，不会出现在 Reads 中，仍须还原类型和单位后再与模型比对。
	primary := b.Definition.Trigger.Primary
	if v, ok := ev.Fields[primary]; ok {
		ev.Fields[primary] = typed(v, b.Plan.Primary())
	}
	st := ruleengine.Stimulus{Envelope: ev, Kind: ruleengine.Observe}
	switch {
	case in.Wake != nil && !in.Activate:
		st.Kind = ruleengine.Wake
		st.Generation = in.Wake.Generation
		st.FireTime = in.Wake.FireAt
	case in.Activate:
		st.Kind = ruleengine.Activate
	}
	return st
}

func (e *Engine) decide(
	ctx context.Context, in Input, b Binding, all latestValues, at time.Time,
) (Decision, bool, error) {
	if !matches(in, b) {
		return Decision{}, false, invalid("目录候选与输入对象不一致")
	}
	st := project(in, b)
	st.Now = at
	if st.Kind == ruleengine.Observe && !b.Plan.Match(st.Envelope) {
		return Decision{}, false, nil
	}
	if b.Retired {
		return Decision{Binding: b}, true, nil
	}
	before, err := e.checkpoint(ctx, in, b)
	if err != nil {
		return Decision{}, false, err
	}
	if !applicable(in, before) {
		return Decision{}, false, nil
	}
	if ready, checkErr := e.ready(ctx, in, st, before); checkErr != nil || !ready {
		return Decision{}, false, checkErr
	}
	frame := freeze(b, all, at)
	after, err := b.Plan.Step(ctx, frame, before.Snapshot, st)
	if err != nil {
		return Decision{}, false, err
	}
	d := Decision{Binding: b, Before: before, After: after, Frame: frame}
	if b.Settlement != nil {
		// 旧图已经完成事件时间裁决。提交状态、等待和信号前只使用仍连续的活动出口。
		d.Selected, d.Binding = &b, *b.Settlement
	}
	if len(after.Actions) == 0 && in.Trigger == nil && in.Parent == nil {
		keep := requiresCommit(&d)
		return d, keep, nil
	}
	d.Execution, err = e.newExecution(in, st.Envelope, &d, at)
	return d, err == nil, err
}

func requiresCommit(d *Decision) bool {
	after := &d.After
	return d.Binding.Diagnostic || after.Required || after.Changed || after.Timer != nil || len(d.Frame.Latest) > 0
}

func applicable(in Input, before Checkpoint) bool {
	if in.Activate {
		return !before.Found && (in.Wake == nil || in.Wake.StateEpoch == before.Snapshot.Key.Epoch)
	}
	if in.Wake == nil {
		return true
	}
	w := in.Wake
	return before.Found && before.WaitID == w.ID && before.Snapshot.Generation == w.Generation &&
		before.Snapshot.Key.Epoch == w.StateEpoch
}

func sameTarget(ev ruleengine.Envelope, b Binding) bool {
	return (b.DeviceID == "" || ev.DeviceID == "" || b.DeviceID == ev.DeviceID) &&
		(b.ProductID == "" || ev.ProductID == "" || b.ProductID == ev.ProductID)
}

func matches(in Input, b Binding) bool {
	ev := in.Envelope
	return b.Plan != nil && ev.TenantID == b.TenantID && validID(b.BindingID) && validID(b.RuleID) &&
		validID(b.VersionID) && b.BindingRevision > 0 &&
		sameTarget(ev, b) &&
		(ev.BindingID == "" || b.BindingID == ev.BindingID) && (in.RuleID == "" || b.RuleID == in.RuleID) &&
		(in.VersionID == "" || b.VersionID == in.VersionID) && (in.Revision == 0 || in.Revision == b.BindingRevision)
}

func (e *Engine) checkpoint(ctx context.Context, in Input, b Binding) (Checkpoint, error) {
	for _, n := range b.Definition.Nodes {
		if n.Window == nil {
			continue
		}
		ev := in.Envelope
		key := ruleengine.StateKey{
			TenantID: b.TenantID, BindingID: b.BindingID, ObjectType: in.ObjectType,
			ObjectID: cmp.Or(ev.ObjectID, ev.DeviceID, b.DeviceID, b.BindingID), NodeID: n.ID, Epoch: b.StateEpoch,
		}
		semantic := b.Plan.StateDigest(b.Parameters)
		rec, err := e.Store.LoadState(ctx, key, b.ValidFrom, semantic)
		if err != nil || rec.Found {
			return rec, err
		}
		if key.Epoch == "" {
			key.Epoch = e.IDs.New().String()
		}
		return Checkpoint{
			PreviousID: rec.PreviousID, PreviousRevision: rec.PreviousRevision,
			ID: e.IDs.New().String(), WaitID: e.IDs.New().String(),
			Snapshot: ruleengine.Snapshot{
				Key: key, ValidFrom: b.ValidFrom, Semantic: semantic,
				PossiblyActive: b.PolicyID != "" && rec.Snapshot.PossiblyActive,
			},
		}, nil
	}
	return Checkpoint{}, nil
}
