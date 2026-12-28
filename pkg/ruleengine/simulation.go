package ruleengine

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"maps"
	"slices"
	"time"
)

// Simulation 只接收值和已获准使用的冻结证据。没有任何线上读取、定时或派发端口。
// InputBytes 是传输层校验后的实际材料字节数，纯内存调用可留零按 JSON 大小计算。
type Simulation struct {
	Start, End  time.Time
	Samples     []Sample
	Objects     map[string]SampleObject
	Receipts    []Fixture
	Unavailable bool
	Budget      Budget
	InputBytes  int
}

// Sample 记录外部输入和只对此次输入可见的冻结依赖，列表下标决定同刻顺序。
type Sample struct {
	// InputBytes 是总材料中可归属到该样例的字节数，供按到达顺序截断超额序列。
	InputBytes int `json:"-"`

	Arrival                time.Time
	Envelope               Envelope
	Frame                  Frame
	Key                    string
	WakeFirst, Unavailable bool
}

// SampleObject 提供从生效点重建或从某一历史检查点续接所需的资料。
type SampleObject struct {
	EffectiveTime   time.Time
	Product, Device map[string]Value
	Active          bool
	Initial         *Snapshot
	LastAdmission   time.Time
}

// Fixture 是指定路径第几次出现时可见的一份模拟回执，允许多次推进同一路径。
type Fixture struct {
	Occurrence int
	Receipt    Receipt
}

// Result 只在完整处理指定时间范围后置 COMPLETE；Pending 中的项仍然没有业务结论。
type Result struct {
	Status, Reason             string
	Trace, Pending             []Record
	Processed, FirstDifference int
}

// SignalEvidence 是托管策略预演的时间证据，省略读数、身份令牌与原始事件。
type SignalEvidence struct {
	First, Last, Due, Watermark, Received time.Time
	Count, Epoch, MaxGapMillis            int64
	StateEpoch                            string
}

// Record 仅保留逻辑身份、判定和投影摘要，不回传字段、收件人和脚本正文。
type Record struct {
	Evidence                                  SignalEvidence
	EventTime                                 time.Time
	Ordinal                                   int
	Object, Path, Kind, State, Reason, Action string
	Digest                                    [32]byte
	Generation                                int64
}

const (
	simBytes       = 1 << 20
	simInputs      = 256
	simSpan        = 24 * time.Hour
	simEvents      = 4096
	simActions     = 4096
	simNodes       = 32768
	virtualBinding = "binding"
)

type objectSlot struct {
	plan         *Plan
	state        Snapshot
	params       Parameters
	last         time.Time
	timerOrdinal int
	held         *virtualEvent
}

type fixtureKey struct {
	path string
	n    int
}

type simulator struct {
	start, end                               time.Time
	plan                                     *Plan
	result                                   Result
	queue                                    calendarQueue
	sequence, nodes, actions, derived, bytes int
	seen                                     map[string][32]byte
	objects                                  map[string]*objectSlot
	children                                 map[childKey]*objectSlot
	runs                                     []*virtualRun
	budgets                                  map[*Plan]Budget
	fixtures                                 map[fixtureKey][]Receipt
	occurrences                              map[string]int
	tail                                     string
	inputLeft                                int
}

// Simulate 启动一次封闭的内存试跑，所有子调用继承同一虚拟时钟、端口和预算。
func (p *Plan) Simulate(ctx context.Context, in Simulation) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if in.Unavailable {
		return Result{Status: "NOT_REPRODUCIBLE", Reason: "MISSING_HISTORY"}, nil
	}
	s := &simulator{
		plan: p, result: Result{Status: "COMPLETE"}, seen: make(map[string][32]byte),
		objects: make(map[string]*objectSlot), children: make(map[childKey]*objectSlot),
		budgets:  map[*Plan]Budget{p: in.Budget},
		fixtures: make(map[fixtureKey][]Receipt), occurrences: make(map[string]int),
	}
	if err := s.load(in); err != nil {
		return Result{}, err
	}
	for s.active() && len(s.queue) > 0 {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		e := s.pop()
		if e.at.After(s.end) {
			break
		}
		err := s.dispatch(ctx, e)
		if errors.Is(err, ErrBudget) {
			s.stop("TRUNCATED", "STEP_BUDGET", e)
			break
		}
		if err != nil {
			return Result{}, err
		}
	}
	if s.active() {
		s.pending()
		if s.active() && s.tail != "" {
			s.stop("TRUNCATED", s.tail, &virtualEvent{at: s.end, ordinal: s.result.Processed + 1})
		}
	}
	return s.result, ctx.Err()
}

func (s *simulator) active() bool { return s.result.Status == "COMPLETE" }

func (s *simulator) load(in Simulation) error {
	if in.InputBytes < 0 || s.plan == nil {
		return ErrInvalid
	}
	if !s.material(&in) {
		return nil
	}
	if err := s.samples(in); err != nil {
		return err
	}
	if !s.active() {
		return nil
	}
	if len(s.objects) == 0 {
		if err := s.object("", SampleObject{}); err != nil {
			return err
		}
	}
	for i := range in.Receipts {
		fixture := &in.Receipts[i]
		r := fixture.Receipt
		if !r.valid() || fixture.Occurrence <= 0 || r.Time.Before(s.start) {
			return ErrInvalid
		}
		k := fixtureKey{r.Path, fixture.Occurrence}
		s.fixtures[k] = append(s.fixtures[k], r)
	}
	return nil
}

// 固定材料（初态、依赖和回执）必须整批装入，外部输入则按虚拟到达顺序计费。
// 大小未知的纯内存试跑只为超限材料分摊样例字节，避免修改调用者的数据。
func (s *simulator) material(in *Simulation) bool {
	if in.InputBytes == 0 && !measure(in) {
		s.result = Result{Status: "NOT_REPRODUCIBLE", Reason: "INVALID_FIXTURE"}
		return false
	}
	fixed := in.InputBytes
	for i := range in.Samples {
		n := in.Samples[i].InputBytes
		if n < 0 || n > fixed {
			s.result = Result{Status: "NOT_REPRODUCIBLE", Reason: "INVALID_FIXTURE"}
			return false
		}
		fixed -= n
	}
	s.inputLeft = simBytes - fixed
	if s.inputLeft < 0 || len(in.Receipts) > simEvents || len(in.Objects) > simInputs {
		e := virtualEvent{at: in.Start, ordinal: 1}
		for i := range in.Samples {
			x := &in.Samples[i]
			if i == 0 || x.Arrival.Before(e.at) {
				e.at, e.ordinal, e.object = x.Arrival, i+1, x.Envelope.DeviceID
			}
		}
		s.stop("TRUNCATED", "INPUT_BYTES", &e)
		return false
	}
	return true
}

func measure(in *Simulation) bool {
	data, err := json.Marshal(in)
	if err != nil {
		return false
	}
	in.InputBytes = len(data)
	if in.InputBytes <= simBytes {
		return true
	}
	in.Samples = slices.Clone(in.Samples)
	for i := range in.Samples {
		sample, err := json.Marshal(in.Samples[i])
		if err != nil {
			return false
		}
		in.Samples[i].InputBytes = len(sample)
	}
	return true
}

func (s *simulator) samples(in Simulation) error {
	s.start, s.end = in.Start, in.End
	in.Objects = maps.Clone(in.Objects)
	if in.Objects == nil {
		in.Objects = make(map[string]SampleObject)
	}
	for i := range in.Samples {
		sample := &in.Samples[i]
		if sample.Arrival.IsZero() || sample.Envelope.MID == "" {
			return ErrInvalid
		}
		if in.Start.IsZero() {
			s.start = earlier(s.start, sample.Arrival)
		}
		if in.End.IsZero() && sample.Arrival.After(s.end) {
			s.end = sample.Arrival
		}
		id := sample.Envelope.DeviceID
		if _, ok := in.Objects[id]; !ok {
			in.Objects[id] = SampleObject{}
		}
		order := orderInput
		if sample.WakeFirst {
			order = orderLateInput
		}
		s.push(&virtualEvent{at: sample.Arrival, order: order, ordinal: i + 1, object: id, sample: sample})
	}
	if s.start.IsZero() || s.end.Before(s.start) {
		return ErrInvalid
	}
	if s.end.Sub(s.start) > simSpan {
		s.end = s.start.Add(simSpan)
		s.tail = "TIME_SPAN"
	}
	return s.addObjects(in.Objects)
}

func (s *simulator) addObjects(objects map[string]SampleObject) error {
	for _, id := range slices.Sorted(maps.Keys(objects)) {
		if err := s.object(id, objects[id]); err != nil {
			return err
		}
		if !s.active() {
			return nil
		}
	}
	return nil
}

func (s *simulator) object(id string, o SampleObject) error {
	if _, ok := s.objects[id]; ok {
		return nil
	}
	p := s.plan
	params, ds := p.Bind(o.Product, o.Device)
	if len(ds) > 0 {
		s.stop("NOT_REPRODUCIBLE", ds[0].Reason, &virtualEvent{at: s.start, object: id})
		return nil
	}
	kind := "DEVICE"
	if id == "" {
		kind = "BINDING"
	}
	state := Snapshot{
		Key: StateKey{
			TenantID: "virtual", BindingID: virtualBinding, ObjectType: kind, ObjectID: cmp.Or(id, virtualBinding),
			NodeID: p.windowID, Epoch: "1",
		}, Semantic: p.StateDigest(params), PossiblyActive: o.Active, ValidFrom: cmp.Or(o.EffectiveTime, s.start),
	}
	if o.Initial != nil {
		if !o.Initial.valid() || o.Initial.Semantic != state.Semantic || o.Initial.Key.ObjectID != state.Key.ObjectID ||
			o.Initial.Key.NodeID != p.windowID {
			s.stop("NOT_REPRODUCIBLE", "INCOMPATIBLE_STATE", &virtualEvent{at: s.start, object: id})
			return nil
		}
		state = o.Initial.clone()
	}
	slot := &objectSlot{plan: p, state: state, params: params, last: o.LastAdmission}
	s.objects[id] = slot
	if p.window != nil || len(params.Values) > 0 {
		at := s.start
		if state.ValidFrom.After(at) {
			at = state.ValidFrom
		}
		s.push(&virtualEvent{at: at, order: orderActivate, object: id})
	}
	return nil
}

// Compare 用两份隔离的状态和时钟重放同一批材料。缺证或截断时不声明两者等价。
func Compare(ctx context.Context, before, after *Plan, in Simulation) (Result, Result, error) {
	return CompareBindings(ctx, before, after, in, in.Objects)
}

// CompareBindings 在同一组样例、初态及回执上比较两个绑定修订。
// 候选绑定只提供对应对象的参数，不能更换初态、准入余额或生效时刻。
func CompareBindings(ctx context.Context, before, after *Plan, in Simulation,
	candidate map[string]SampleObject,
) (Result, Result, error) {
	a, err := before.Simulate(ctx, in)
	if err != nil {
		return Result{}, Result{}, err
	}
	objects := make(map[string]SampleObject, len(in.Objects))
	for id, state := range in.Objects {
		params := candidate[id]
		state.Product, state.Device = params.Product, params.Device
		objects[id] = state
	}
	in.Objects = objects
	b, err := after.Simulate(ctx, in)
	if err != nil {
		return Result{}, Result{}, err
	}
	first := difference(a.Trace, b.Trace)
	if first == 0 {
		if n := difference(a.Pending, b.Pending); n > 0 {
			first = len(a.Trace) + n
		}
	}
	a.FirstDifference, b.FirstDifference = first, first
	return a, b, nil
}

func difference(a, b []Record) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return i + 1
		}
	}
	if len(a) != len(b) {
		return min(len(a), len(b)) + 1
	}
	return 0
}
