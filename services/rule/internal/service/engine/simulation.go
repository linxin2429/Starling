package engine

import (
	"math"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

// Simulation 把一组样例、依赖和回执转成与传输层内存互不共享的试跑资料。
func Simulation(samples []*rulev1.RuleSample, in *rulev1.RuleSimulationInputs) (re.Simulation, error) {
	out := re.Simulation{InputBytes: proto.Size(in), Objects: make(map[string]re.SampleObject)}
	var d decoder
	if in != nil {
		if !valid(in) {
			return re.Simulation{}, re.ErrInvalid
		}
		out.Start, out.End = instant(in.StartTime), instant(in.EndTime)
		out.Unavailable = in.Unavailable
		for _, o := range in.Objects {
			id := d.object(o.Device)
			if _, ok := out.Objects[id]; ok {
				return re.Simulation{}, re.ErrInvalid
			}
			out.Objects[id] = re.SampleObject{
				EffectiveTime: instant(o.EffectiveTime), Product: d.parameters(o.ProductParameters),
				Device: d.parameters(o.Parameters),
				Active: o.Active,
			}
		}
		for _, fixture := range in.Receipts {
			out.Receipts = append(out.Receipts, re.Fixture{
				Occurrence: int(fixture.Occurrence),
				Receipt: re.Receipt{
					Path: fixture.Path, Revision: fixture.Revision, Time: instant(fixture.ArrivalTime),
					Status:  fixture.Status,
					Outputs: d.parameters(fixture.Outputs),
				},
			})
		}
	}
	for _, sample := range samples {
		n := proto.Size(sample)
		out.InputBytes += n
		if !valid(sample) {
			return re.Simulation{}, re.ErrInvalid
		}
		item := d.sample(sample)
		item.InputBytes = n
		out.Samples = append(out.Samples, item)
	}
	if d.err != nil {
		return re.Simulation{}, d.err
	}
	return out, nil
}

func (d *decoder) object(device string) string {
	if device == "" {
		return ""
	}
	return d.id("devices", device)
}

func (d *decoder) sample(v *rulev1.RuleSample) re.Sample {
	key := v.Key
	if strings.HasPrefix(key, "alarmPolicies/") {
		key = d.id("alarmPolicies", key)
	}
	e := re.Envelope{
		MID: v.Mid, DeviceID: d.object(v.Device), EventTime: instant(v.EventTime),
		ReceiveTime: instant(v.ReceiveTime),
		State:       v.State, Epoch: v.Epoch, Simulated: v.Simulated, Backfill: v.Backfill, Revision: v.Revision,
		TerminalRevision: v.TerminalRevision, Fields: make(map[string]re.Reading, len(v.Fields)),
	}
	if v.DeliveryUnconfirmed != nil {
		e.DeliveryUnconfirmed = new(v.GetDeliveryUnconfirmed())
	}
	for _, f := range v.Fields {
		d.put(e.Fields, f, false, false)
	}
	if w := v.Window; w != nil {
		e.WindowStart, e.WindowEnd = instant(w.StartTime), instant(w.EndTime)
		e.Quality, e.SampleCount, e.Correction = w.Quality, w.SampleCount, w.Correction
		e.Complete, e.Resolved, e.Value, e.Limit = w.Complete, w.Resolved, w.Value, w.Limit
	}
	f := re.Frame{ReadTime: instant(v.ArrivalTime), Latest: make(map[string]map[string]re.Reading)}
	for _, dep := range v.Dependencies {
		id := d.id("devices", dep.Device)
		if f.Latest[id] == nil {
			f.Latest[id] = make(map[string]re.Reading)
		}
		d.put(f.Latest[id], dep.Field, dep.Complete, dep.Proven)
	}
	return re.Sample{
		Arrival: f.ReadTime, Key: key, Envelope: e, Frame: f,
		WakeFirst: v.WakeFirst, Unavailable: v.Unavailable,
	}
}

func (d *decoder) put(fields map[string]re.Reading, f *rulev1.RuleSampleField, complete, proven bool) {
	if _, ok := fields[f.Path]; ok {
		d.invalid()
		return
	}
	r := re.Reading{
		Unit: f.Unit, SampleTime: instant(f.SampleTime), Eligible: f.Eligible,
		ModelVersion: f.ModelVersion, Complete: complete, Proven: proven,
	}
	if f.Value == nil {
		r.Reason = "MISSING_FIELD"
	} else {
		r.Value = d.value(f.Value)
	}
	fields[f.Path] = r
}

func ordinal(n int) int32 { return int32(max(0, min(math.MaxInt32, n))) }

// Result 返回脱敏的节点轨迹、动作意图以及尚无结论的等待项。
func Result(out re.Result) *rulev1.RuleSimulationResult {
	return &rulev1.RuleSimulationResult{
		Status: out.Status, Processed: ordinal(out.Processed), Reason: out.Reason,
		FirstDifference: ordinal(out.FirstDifference), Trace: trace(out.Trace), Pending: trace(out.Pending),
	}
}

func trace(rs []re.Record) []*rulev1.RuleTrace {
	out := make([]*rulev1.RuleTrace, len(rs))
	for i := range rs {
		r := &rs[i]
		v := &rulev1.RuleTrace{
			Ordinal: ordinal(r.Ordinal), Path: r.Path, Kind: r.Kind, State: r.State,
			Reason: r.Reason, Action: r.Action, Generation: r.Generation,
		}
		if !r.EventTime.IsZero() {
			v.EventTime = timestamppb.New(r.EventTime)
		}
		if r.Digest != [32]byte{} {
			v.Digest = append([]byte(nil), r.Digest[:]...)
		}
		if r.Object != "" {
			v.Object = "devices/" + r.Object
		}
		out[i] = v
	}
	return out
}

// Diagnostics 保留内核原因、节点位置以及截断标志，不拼接原始用户输入。
func Diagnostics(ds []re.Diagnostic) []*rulev1.RuleNodeDiagnostic {
	out := make([]*rulev1.RuleNodeDiagnostic, len(ds))
	for i, d := range ds {
		out[i] = &rulev1.RuleNodeDiagnostic{
			NodeId: d.NodeID, Path: d.Path, Reason: d.Reason, Offset: ordinal(d.Offset),
			Truncated: d.Truncated,
		}
	}
	return out
}
