package verify

import (
	"context"
	"errors"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

// Measurement 为普通行与合格行的两列和归属；后者额外保存资格来源。
type Measurement struct {
	Tenant, Product, Device string
	MS, Seq                 int64
	Temperature             float64
	Complete                bool
	Mid                     string
	ReceivedMS, SourceSeq   int64
	Partition               int
}

// MeasurementStore 为双属性核对提供按原始行读取的只读接口。
type MeasurementStore interface {
	Measurements(ctx context.Context, s Series, mirror bool) ([]Measurement, error)
}

type stamp struct {
	device string
	ms     int64
}

type evidence struct {
	sample *ledger.Sample
	mid    string
}

type reading struct {
	seq, sent, reply int64
	temp             float64
	total            *SampleTotals
	mid              string
	property, mirror bool
}

type sampleDevice struct {
	u         *ledger.Uplink
	slot      scenario.SampleSlot
	seq, next int64
	acked     []uint16
}

func (e *Engine) sampling(all map[key]table, samples []ledger.Sample) (checker, error) {
	store, ok := e.TD.(MeasurementStore)
	if !ok {
		return nil, errors.New("双属性核对需要支持合格镜像的只读查询")
	}
	return func(ctx context.Context, r *Result) error {
		if e.unassigned > 0 || len(samples) == 0 {
			r.wrong(Issue{Kind: "sample", Diagnosis: "双属性应答未归属或缺少抽样证据"})
		}
		proof, err := e.proofs(ctx, r, samples)
		if err != nil {
			return err
		}
		for phase := range e.phases {
			r.Sampling = append(r.Sampling, e.totals(phase)...)
		}
		populated := map[string]bool{}
		for _, p := range e.products {
			before := r.Actual
			if err := e.compareDeviceRows(ctx, r, store, p, all, proof); err != nil {
				return err
			}
			if r.Actual != before {
				populated[p.TenantID] = true
			}
		}
		if len(proof) != 0 {
			r.wrong(Issue{Kind: "sample", Diagnosis: "抽样记录未命中计划中的采样时刻"})
		}
		r.requireRows("property", "mirror")
		return e.detectStorage(ctx, all, populated)
	}, nil
}

func (e *Engine) proofs(ctx context.Context, r *Result, samples []ledger.Sample) (map[stamp]evidence, error) {
	out := map[stamp]evidence{}
	for i := range samples {
		s := &samples[i]
		p := e.devices[s.DeviceID]
		if p == nil || s.ID == "" || len(s.PropertyTimes) != 1 || len(s.EventTimes) != 0 ||
			s.Method != "thing.property.post" || s.Result != "ok" || s.Code != 200 || s.AckedMS < s.SentMS {
			return nil, errors.New("双属性抽样记录缺少成功应答或设备信息")
		}
		at := stamp{s.DeviceID, s.PropertyTimes[0]}
		if _, dup := out[at]; dup {
			return nil, errors.New("双属性抽样记录重复")
		}
		traces, err := e.TD.Traces(ctx, e.series(p, e.span), s.DeviceID, s.ID)
		if err != nil {
			return nil, err
		}
		mid, err := propertyMid(s, traces)
		if err != nil {
			return nil, err
		}
		// 默认产品的成功报文不留追踪（ADR-0054），此时镜像仍按时刻、列值、收发时钟和来源核对，只是不能核对 mid。
		r.Samples++
		out[at] = evidence{s, mid}
	}
	return out, nil
}

// 每次只保留一个产品的有限时间片。查询覆盖建连到排空末尾，计划以外的行也须报错。
func (e *Engine) checkPhase(ctx context.Context, r *Result, store MeasurementStore, p *ledger.Product, phase int,
	devices []sampleDevice, proof map[stamp]evidence,
) error {
	period := e.phases[phase]
	cycle := e.plan.CyclesMS[phase]
	timing := e.plan.Timings(phase)
	totals := r.Sampling[phase*len(timing):]
	span := Span{period.StartMS - scenario.SampleLeadMS, period.EndMS - scenario.SampleLeadMS}
	for j := range devices {
		d := &devices[j]
		d.next = span.Start + timing[d.slot.Lane].OffsetMS(d.slot.Index)
	}
	cutoff := span.End
	if phase == 0 {
		span.Start = e.span.Start
	}
	if phase == len(e.phases)-1 {
		span.End = e.span.End
	}
	step := ledger.Window
	if cycle > 0 {
		step = min(step, cycle*int64(max(1, 4000/len(devices))))
	}
	for start := span.Start; start < span.End; start += step {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(span.End, start+step)
		expected := map[stamp]*reading{}
		e.addWindow(r, devices, cycle, min(end, cutoff), totals, expected, proof)
		for _, mirror := range []bool{false, true} {
			rows, err := store.Measurements(ctx, e.series(p, Span{start, end}), mirror)
			if err != nil {
				return err
			}
			checkReadings(r, p, expected, rows, mirror)
		}
	}
	return nil
}

func (d *sampleDevice) plan(r *Result, expected map[stamp]*reading, proof map[stamp]evidence,
	total *SampleTotals, temp float64,
) {
	d.seq++
	d.acked[(d.next-d.u.BaseMS)/ledger.Window]++
	at := stamp{d.u.DeviceID, d.next}
	x := &reading{seq: d.seq, total: total, temp: temp}
	expected[at] = x
	total.Planned++
	if d.seq <= int64(len(d.u.SentMS)) && d.seq <= int64(len(d.u.RepliedMS)) {
		x.sent, x.reply = d.u.SentMS[d.seq-1], d.u.RepliedMS[d.seq-1]
	}
	lag := x.sent - d.next - scenario.SampleLeadMS
	if lag < 0 || x.reply < x.sent {
		r.wrong(Issue{Device: at.device, Kind: "send", At: at.ms, Seq: d.seq, Diagnosis: "缺发、早发或应答时间无效"})
	} else {
		total.Sent++
		total.Replied++
		total.MaxLagMS = max(total.MaxLagMS, lag)
	}
	if witness, ok := proof[at]; ok {
		delete(proof, at)
		id, found := d.u.MessageID(d.seq)
		s := witness.sample
		if !found || id != s.ID || s.SentMS != x.sent || s.RepliedMS != x.reply {
			r.wrong(Issue{Device: at.device, Kind: "sample", At: at.ms, Seq: d.seq, Diagnosis: "抽样与设备报文标识或收发时间不符"})
		}
		x.mid = witness.mid
	}
}

func checkBook(r *Result, u *ledger.Uplink, acked []uint16, seq int64) {
	ok := validSequences(u, seq)
	for i, n := range u.Acked {
		want := uint16(0)
		if acked != nil {
			want = acked[i]
		}
		ok = ok && n == want && u.Unresolved[i] == 0 && u.Rejected[i] == 0 && u.Replayed[i] == 0
		r.Unresolved += int64(u.Unresolved[i])
		r.Rejected += int64(u.Rejected[i])
		r.Replayed += int64(u.Replayed[i])
		r.Resent += int64(u.Resent[i])
	}
	r.Excluded += int64(len(u.Excluded))
	if !ok || len(u.Excluded) > 0 {
		r.wrong(Issue{
			Kind: "ledger", Device: u.DeviceID, Expected: seq, Actual: u.MaxAckedSeq,
			Diagnosis: "设备序号、确认或分钟向量与计划不符",
		})
	}
}

func checkReadings(r *Result, p *ledger.Product, expected map[stamp]*reading, rows []Measurement, mirror bool) {
	kind := "property"
	if mirror {
		kind = "mirror"
	}
	r.recordRows(kind, int64(len(expected)), int64(len(rows)))
	r.Expected += int64(len(expected))
	r.Actual += int64(len(rows))
	for j := range rows {
		row := &rows[j]
		x := expected[stamp{row.Device, row.MS}]
		issue := Issue{Kind: kind, Device: row.Device, At: row.MS, Mid: row.Mid, Actual: row.Seq}
		if x == nil || x.found(mirror) {
			issue.Diagnosis = "出现重复、错时或未计划的行"
			r.Extra++
			r.issue(issue)
			continue
		}
		if mirror {
			x.mirror = true
		} else {
			x.property = true
		}
		r.Compared++
		issue.Expected = x.seq
		issue.Diagnosis = x.compare(p, row, mirror)
		if issue.Diagnosis == "" {
			continue
		}
		r.wrong(issue)
	}
	for at, x := range expected {
		if x.found(mirror) {
			continue
		}
		r.retry = true
		r.Missing++
		r.issue(Issue{Kind: kind, Device: at.device, At: at.ms, Seq: x.seq, Expected: 1, Diagnosis: "计划行缺失"})
	}
}

func (x *reading) eligible(row *Measurement) bool {
	return validID(row.Mid) && row.Mid != "00000000-0000-0000-0000-000000000000" &&
		(x.mid == "" || x.mid == row.Mid) && row.Partition >= 0 && row.Partition < 8 && row.SourceSeq > 0 &&
		row.ReceivedMS >= row.MS && row.ReceivedMS <= row.MS+scenario.SampleThreshold.Milliseconds() &&
		row.ReceivedMS >= x.sent-scenario.ClockToleranceMS && row.ReceivedMS <= x.reply+scenario.ClockToleranceMS
}

func (e *Engine) compareDeviceRows(ctx context.Context, r *Result, store MeasurementStore, p *ledger.Product,
	all map[key]table, proof map[stamp]evidence,
) error {
	devices := make([]sampleDevice, len(p.Devices))
	for j, id := range p.Devices {
		u := all[key{p.ProductID, "property"}][id]
		devices[j] = sampleDevice{u: u, slot: p.Slots[j], acked: make([]uint16, len(u.Acked))}
		checkBook(r, all[key{p.ProductID, "event"}][id], nil, 0)
	}
	for phase := range e.phases {
		if err := e.checkPhase(ctx, r, store, p, phase, devices, proof); err != nil {
			return err
		}
	}
	for j := range devices {
		d := &devices[j]
		checkBook(r, d.u, d.acked, d.seq)
	}
	return nil
}

// propertyMid 由首次处理的追踪推导镜像标识。没有追踪时返回空值，异常或矛盾的追踪直接报错。
func propertyMid(s *ledger.Sample, traces []Trace) (string, error) {
	mid := ""
	for _, trace := range traces {
		if trace.Duplicate || trace.ID != s.ID {
			continue
		}
		if mid != "" || trace.abnormal() || trace.Events != 1 || trace.Method != s.Method {
			return "", errors.New("双属性抽样处理结果不唯一或不匹配")
		}
		mids, err := derive(trace.Mid, 0, 1)
		if err != nil {
			return "", err
		}
		mid = mids[0]
	}
	return mid, nil
}

func (e *Engine) addWindow(r *Result, devices []sampleDevice, cycle, limit int64, totals []SampleTotals,
	expected map[stamp]*reading, proof map[stamp]evidence,
) {
	if cycle > 0 {
		for j := range devices {
			d := &devices[j]
			for d.next < limit {
				d.plan(r, expected, proof, &totals[d.slot.Lane], e.plan.Lanes[d.slot.Lane].Temperature)
				d.next += cycle
			}
		}
	}
}

func validSequences(u *ledger.Uplink, seq int64) bool {
	ok := u.MaxAckedSeq == seq && u.MaxSentSeq == seq && int64(len(u.SentMS)) == seq &&
		int64(len(u.RepliedMS)) == seq && int64(len(u.IDSteps)) == seq && (seq == 0 || u.IDPrefix != "")
	for i := range u.IDSteps {
		ok = ok && u.IDSteps[i] != 0 && u.IDRows[i] == 1
	}
	return ok
}

func (x *reading) found(mirror bool) bool { return mirror && x.mirror || !mirror && x.property }

func (x *reading) compare(p *ledger.Product, row *Measurement, mirror bool) string {
	switch {
	case row.Tenant != p.TenantID || row.Product != p.ProductID:
		return "数据的租户或产品与计划不符"
	case !row.Complete || row.Temperature != x.temp || row.Seq != x.seq:
		return "温度或序号缺失或值不符"
	case mirror && !x.eligible(row):
		return "镜像资格、来源或收发时钟超界"
	case mirror:
		x.total.Mirror++
		return ""
	default:
		x.total.Properties++
		return ""
	}
}
