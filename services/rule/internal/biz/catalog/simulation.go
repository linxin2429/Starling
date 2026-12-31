package catalog

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// Test 对编辑态或不可变版本执行隔离试跑，输入只有调用者提供的一次性材料。
func (c *Catalog) Test(ctx context.Context, p Publish, in ruleengine.Simulation) (ruleengine.Result, error) {
	release, err := c.admitTrial(ctx, p.Change, p.RuleID, in)
	if err != nil {
		return ruleengine.Result{}, err
	}
	defer release()
	plan, ds, err := c.trialPlan(ctx, p)
	if err != nil {
		return ruleengine.Result{}, err
	}
	if err := c.applyBindings(ctx, p, &in); err != nil {
		return ruleengine.Result{}, err
	}
	if len(ds) > 0 {
		return ruleengine.Result{Status: "NOT_REPRODUCIBLE", Reason: ds[0].Reason}, nil
	}
	return simulate(ctx, plan, in)
}

// 已发布版本使用当时的模型与子场景快照。试跑过程不得解密脚本或实时访问外部目标。
func (c *Catalog) trialPlan(ctx context.Context, p Publish) (*ruleengine.Plan, []ruleengine.Diagnostic, error) {
	if p.VersionID != "" {
		v, err := one(c.Versions(ctx, Query{Actor: p.Actor, RuleID: p.RuleID, ID: p.VersionID, Limit: 1}))
		if err != nil {
			return nil, nil, err
		}
		if v.Spec.Draft.Managed.PolicyID != "" {
			return nil, nil, ErrManaged
		}
		fixed, ds := compile(ctx, p.RuleID, v.Spec, c.engine)
		return fixed.main, ds, nil
	}
	r, err := c.source(ctx, p)
	if err != nil {
		return nil, nil, err
	}
	d := r.Draft.Definition
	plan, ds := r.Draft.compile(ctx, ruleengine.Capabilities{Historical: d.Trigger.Historical}, c.engine)
	return plan, ds, nil
}

func simulate(ctx context.Context, plan *ruleengine.Plan, in ruleengine.Simulation) (ruleengine.Result, error) {
	out, err := plan.Simulate(ctx, in)
	return out, simulationError(err)
}

func (c *Catalog) admitTrial(ctx context.Context, ch Change, rule string, in ruleengine.Simulation) (func(), error) {
	ids := map[string]bool{}
	for sIndex := range in.Samples {
		s := &in.Samples[sIndex]
		ids[s.Envelope.DeviceID] = true
		for key := range s.Frame.Latest {
			ids[key] = true
		}
	}
	for key := range in.Objects {
		ids[key] = true
	}
	delete(ids, "")
	if err := c.allVisible(ctx, ch.Actor, slices.Sorted(maps.Keys(ids))); err != nil {
		return nil, err
	}
	if err := c.Audit(ctx, ch, rule); err != nil {
		return nil, err
	}
	return c.slot(ch.TenantID).limits.reserve(c.now())
}

func (c *Catalog) trialBindings(ctx context.Context, p Publish) ([]Binding, error) {
	if p.VersionID == "" {
		return c.Bindings(ctx, Query{Actor: p.Actor, RuleID: p.RuleID, Limit: 101})
	}
	// 历史覆盖与版本共同冻结，不能回填最新草稿的设备参数。
	r, err := one(c.Releases(ctx, Query{Actor: p.Actor, RuleID: p.RuleID, VersionID: p.VersionID, Limit: 1}))
	if err != nil {
		return nil, err
	}
	bindings := make([]Binding, len(r.Items))
	for i := range r.Items {
		bindings[i] = r.Items[i].Binding
	}
	return bindings, nil
}

func (c *Catalog) applyBindings(ctx context.Context, p Publish, in *ruleengine.Simulation) error {
	in.Objects = maps.Clone(in.Objects)
	bs, err := c.trialBindings(ctx, p)
	if err != nil {
		return err
	}
	if len(bs) > 0 || len(p.BindingRevisions) != 0 {
		bs, err = pick(bs, p.BindingRevisions)
		if err != nil {
			return err
		}
	}
	if in.Objects == nil {
		in.Objects = make(map[string]ruleengine.SampleObject)
	}
	for sIndex := range in.Samples {
		s := &in.Samples[sIndex]
		id := s.Envelope.DeviceID
		if _, ok := in.Objects[id]; !ok {
			in.Objects[id] = ruleengine.SampleObject{}
		}
	}
	for id, o := range in.Objects {
		for bIndex := range bs {
			b := &bs[bIndex]
			sel := b.Selector
			if sel.bound() != (id == "") || len(sel.Devices) > 0 && !slices.Contains(sel.Devices, id) {
				continue
			}
			o.Product = mergeParams(sel.Values, o.Product)
			o.Device = mergeParams(sel.Overrides[id], o.Device)
			in.Objects[id] = o
			break
		}
	}
	return nil
}

func mergeParams(a, b map[string]ruleengine.Value) map[string]ruleengine.Value {
	if len(b) == 0 {
		return a
	}
	out := maps.Clone(b)
	for k, v := range a {
		if _, ok := out[k]; !ok {
			out[k] = v
		}
	}
	return out
}

// Compare 在同一组只读材料上运行两个已固定版本，包含子场景的固化执行计划。
func (c *Catalog) Compare(
	ctx context.Context,
	ch Change,
	rule, base, candidateID string,
	in ruleengine.Simulation,
) (ruleengine.Result, ruleengine.Result, error) {
	var zero ruleengine.Result
	release, err := c.admitTrial(ctx, ch, rule, in)
	if err != nil {
		return zero, zero, err
	}
	defer release()
	plans := make([]*ruleengine.Plan, 2)
	materials := [2]ruleengine.Simulation{in, in}
	for i, id := range []string{base, candidateID} {
		if id == "" && i == 0 {
			return zero, zero, ErrMissing
		}
		p := Publish{Change: ch, RuleID: rule, VersionID: id}
		plan, ds, err := c.trialPlan(ctx, p)
		if err != nil {
			return zero, zero, err
		}
		if len(ds) > 0 {
			return zero, zero, ErrIncomplete
		}
		if err := c.applyBindings(ctx, p, &materials[i]); err != nil {
			return zero, zero, err
		}
		plans[i] = plan
	}
	a, b, err := ruleengine.CompareBindings(ctx, plans[0], plans[1], materials[0], materials[1].Objects)
	return a, b, simulationError(err)
}

// ManagedSample 封装已验证的托管样本。数值和事件枚举在物模型下重新类型化。
type ManagedSample struct {
	ID, Identifier, DeviceID, Event, Status string
	Value                                   float64
	EventTime, ReceiveTime                  time.Time
	Epoch, Limit                            int64
	Simulated, Backfill                     bool
	Parameters                              map[string]string
	Platform                                Platform
}

// ManagedTest 按对象隔离时长例外和窗口，按逻辑时刻合并动作轨迹。无需访问正式状态。
func (c *Catalog) ManagedTest(
	ctx context.Context,
	p Policy,
	samples []ManagedSample,
	in ruleengine.Simulation,
) (ruleengine.Result, error) {
	var out ruleengine.Result
	if len(samples) == 0 || len(samples) > 100 || in.InputBytes > 256<<10 {
		return out, ErrBudget
	}
	release, err := c.slot(p.TenantID).limits.reserve(c.now())
	if err != nil {
		return out, err
	}
	defer release()
	if err := c.buildTemplate(ctx, &p); err != nil {
		return out, err
	}
	byObject := map[string][]ruleengine.Sample{}
	for rawIndex := range samples {
		raw := &samples[rawIndex]
		sample, err := p.sample(*raw)
		if err != nil {
			return out, err
		}
		id := raw.DeviceID
		if raw.Platform.SubjectID != "" {
			id = raw.Platform.SubjectID
		}
		byObject[id] = append(byObject[id], sample)
	}
	if len(byObject) > 2 {
		return out, ErrBudget
	}
	if err := c.sampleScope(ctx, p, slices.Sorted(maps.Keys(byObject))); err != nil {
		return out, err
	}
	if err := c.Audit(ctx, p.Change, p.PolicyID); err != nil {
		return out, err
	}
	out.Status = "COMPLETE"
	for _, id := range slices.Sorted(maps.Keys(byObject)) {
		run, err := p.objectRun(ctx, id, byObject[id], in)
		if err != nil {
			return out, err
		}
		out.Trace = append(out.Trace, run.Trace...)
		out.Processed += run.Processed
		if run.Status != "COMPLETE" {
			out.Status, out.Reason = run.Status, run.Reason
		}
	}
	slices.SortStableFunc(out.Trace, func(a, b ruleengine.Record) int { return a.EventTime.Compare(b.EventTime) })
	return out, nil
}

func (c *Catalog) sampleScope(ctx context.Context, p Policy, ids []string) error {
	if p.Template.Kind == "PLATFORM" {
		return nil
	}
	proof, err := c.access.Verify(ctx, p.TenantID, ids, p.Selector.Groups)
	if err != nil {
		return err
	}
	for _, id := range ids {
		d, ok := proof.Active[id]
		if !ok || d.Disabled || !proof.matches(p.Selector, id, d) {
			return ErrDenied
		}
	}
	return nil
}

func (p Policy) objectRun(
	ctx context.Context,
	id string,
	samples []ruleengine.Sample,
	in ruleengine.Simulation,
) (ruleengine.Result, error) {
	d, ok := p.Draft.Managed.Variants[id]
	if !ok {
		d = p.Draft.Definition
	}
	plan, ds := ruleengine.Compile(ctx, d, ruleengine.Schema{}, ruleengine.Capabilities{Managed: true})
	if len(ds) > 0 {
		return ruleengine.Result{Status: "NOT_REPRODUCIBLE", Reason: ds[0].Reason}, nil
	}
	key := samples[0].Envelope.DeviceID
	obj := in.Objects[key]
	// 平台桶按窗口终点判定。首桶送达时已经闭合，只提前缺省状态下界，虚拟时钟仍按接收时间推进。
	if p.Template.Kind == "PLATFORM" && obj.EffectiveTime.IsZero() {
		if end := samples[0].Envelope.WindowEnd; end.Before(cmp.Or(in.Start, samples[0].Arrival)) {
			obj.EffectiveTime = end
		}
	}
	obj.Product, obj.Device = p.Selector.Values, p.Selector.Overrides[key]
	in.Samples = samples
	in.Objects = map[string]ruleengine.SampleObject{key: obj}
	out, err := simulate(ctx, plan, in)
	if err != nil {
		return out, err
	}
	if key == "" {
		for i := range out.Trace {
			out.Trace[i].Object = id
		}
	}
	return out, nil
}

func (s ManagedSample) validateObject(kind string) error {
	if kind == "PLATFORM" {
		if s.DeviceID != "" || float64(int64(s.Value)) != s.Value {
			return invalid("平台试跑样例只接受平台对象和整数统计量")
		}
	} else if s.DeviceID == "" || s.Platform != (Platform{}) {
		return invalid("设备试跑样例不可混用平台对象")
	}
	return nil
}

func (m Platform) accepts(sample Platform) bool {
	return m.Source == sample.Source && m.Kind == sample.Kind && m.Scope == sample.Scope &&
		sample.SubjectID != "" && (m.SubjectID == "" || m.SubjectID == sample.SubjectID)
}

func (p Policy) sample(s ManagedSample) (ruleengine.Sample, error) {
	t := p.Template
	if err := s.validateObject(t.Kind); err != nil {
		return ruleengine.Sample{}, err
	}
	e := ruleengine.Envelope{
		TenantID:    p.TenantID,
		ProductID:   p.Selector.ProductID,
		DeviceID:    s.DeviceID,
		Source:      p.Draft.Definition.Trigger.Kind,
		MID:         s.ID,
		EventTime:   s.EventTime,
		ReceiveTime: s.ReceiveTime,
		EventID:     s.Event,
		State:       s.Status,
		Epoch:       s.Epoch,
		Backfill:    s.Backfill,
		Simulated:   s.Simulated,
		Fields:      map[string]ruleengine.Reading{},
	}
	switch t.Kind {
	case "PLATFORM":
		m := p.Draft.Managed.Platform
		if !m.accepts(s.Platform) || m.Source != "pki" && s.Platform.SubjectID != p.TenantID {
			return ruleengine.Sample{}, ErrDenied
		}
		e.SecurityKind, e.ObjectID, e.Complete = m.Kind, s.Platform.SubjectID, true
		width := time.Minute
		switch m.Kind {
		case "CERT_EXPIRING":
			width = 24 * time.Hour
		case "QUOTA_NEAR_LIMIT", "REGISTRATION_ANOMALY":
			width = 5 * time.Minute
		}
		e.WindowEnd, e.WindowStart = s.EventTime, s.EventTime.Add(-width)
		e.Value, e.Resolved, e.Limit = int64(s.Value), s.Status == "RESOLVED", s.Limit
	case "EVENT":
		for key, text := range s.Parameters {
			field := p.product.EventFields[s.Event][key]
			v, err := eventValue(field, text)
			if err != nil {
				return ruleengine.Sample{}, err
			}
			e.Fields[key] = ruleengine.Reading{Value: v, Unit: field.Unit, SampleTime: s.EventTime, Eligible: true}
		}
	case "THRESHOLD", "MISSING_POINT", "AGGREGATE":
		if s.Identifier != "" && s.Identifier != t.Identifier {
			return ruleengine.Sample{}, ErrDenied
		}
		if err := p.numeric(&e, s.Value); err != nil {
			return ruleengine.Sample{}, err
		}
	}
	return ruleengine.Sample{Arrival: s.ReceiveTime, Envelope: e}, nil
}

func (p Policy) numeric(e *ruleengine.Envelope, n float64) error {
	t := p.Template
	field := p.product.Fields[t.Identifier]
	if len(p.Draft.Definition.Reads) > 0 {
		field = p.Draft.Definition.Reads[0].Field
	}
	v := ruleengine.Value{Type: field.Type}
	switch field.Type {
	case ruleengine.Int, ruleengine.Enum, ruleengine.Date:
		v.Int = int64(n)
		if float64(v.Int) != n {
			return invalid("整数样例不可无损表示")
		}
	case ruleengine.Double:
		v.Double = n
	case ruleengine.Bool:
		v.Bool = n != 0
	default:
		return invalid("该样本需要数值型标量")
	}
	e.Fields[t.Identifier] = ruleengine.Reading{
		Value:        v,
		Unit:         field.Unit,
		SampleTime:   e.EventTime,
		Eligible:     true,
		ModelVersion: p.product.Version,
	}
	if e.Source == ruleengine.Aggregate {
		e.WindowStart, e.WindowEnd = e.EventTime.Add(-t.Aggregate.Width), e.EventTime
		e.Complete, e.Quality, e.SampleCount = true, "OK", t.Aggregate.MinSamples
	}
	return nil
}
