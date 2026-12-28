package verify

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type sampleFixture struct {
	*fixture
	ordinary, mirrors []Measurement
	readErr           error
}

func (f *sampleFixture) Measurements(_ context.Context, s Series, mirror bool) ([]Measurement, error) {
	rows := f.ordinary
	if mirror {
		rows = f.mirrors
	}
	var found []Measurement
	for _, row := range rows {
		if row.Product == s.Product && row.MS >= s.Start && row.MS < s.End {
			found = append(found, row)
		}
	}
	return found, f.readErr
}

func sampled(t *testing.T) *sampleFixture {
	t.Helper()
	f := &sampleFixture{fixture: &fixture{plan: map[string]string{}}}
	f.counts = func(Series, string) ([]Cell, error) { return nil, nil }
	f.run = ledger.Run{
		Devices: 2, StartMS: 58000, EndMS: 65000, Scenario: "planned", Valid: new(true), Samples: 1,
		Checks: map[string]bool{"clock": true, "sampling": true},
		Phases: []scenario.Period{
			{Name: "before", StartMS: 60000, EndMS: 62000},
			{Name: "steady", StartMS: 62000, EndMS: 64000, Measure: true},
			{Name: "drain", StartMS: 64000, EndMS: 65000},
		},
		Clock:    []ledger.ClockObservation{{AtMS: 58000}, {AtMS: 65000, ElapsedMS: 7000}},
		Sampling: &scenario.Sampling{Seed: 176, LeadMS: 100, ThresholdMS: 60000, CyclesMS: []int64{2000, 1000, 0}},
	}
	for i := range 2 {
		tenant, product, device := idgen.NewString(), idgen.NewString(), idgen.NewString()
		f.plan[tenant] = "iot_d90"
		f.run.Products = append(f.run.Products, ledger.Product{
			TenantID: tenant, ProductID: product, ProductKey: fmt.Sprintf("product%04d", i),
			Devices: []string{device}, Slots: []scenario.SampleSlot{{Lane: i}},
		})
		f.run.Sampling.Lanes = append(f.run.Sampling.Lanes, scenario.SampleLane{
			TenantID: tenant, ProductID: product, Group: "sensors", Count: 1, Temperature: float64(i) + 20.5,
		})
		f.addDevice(t, i)
	}
	f.initEngine(t)
	f.engine.TD = f
	return f
}

func (f *sampleFixture) addDevice(t *testing.T, i int) {
	t.Helper()
	p := f.run.Products[i]
	book := ledger.NewDevice(p.Devices[0], p.TenantID, p.ProductID, f.run.StartMS, f.run.EndMS, false)
	plan := f.run.Sampling
	warm := int64(60000) + plan.Timings(0)[i].OffsetMS(0)
	steady := int64(62000) + plan.Timings(1)[i].OffsetMS(0)
	for n, ms := range []int64{warm, steady, steady + 1000} {
		envelope := idgen.New()
		seq := int64(n + 1)
		m := load.Message{
			Kind: load.Property, Properties: 1, Width: 2, Seq: seq, PlannedMS: ms, Timestamp: ms - 100,
			Temperature: plan.Lanes[i].Temperature,
		}
		o := ledger.Outcome{
			ID: fmt.Sprintf("dev%d-%d", i, seq), Result: "ok", Code: 200, Committed: true, Attempts: 1,
			SentMS: ms + 1, AckedMS: ms + 2, RepliedMS: ms + 3,
		}
		if n == 0 {
			o.RepliedMS = 62005
		}
		book.Enqueued(m, o.ID)
		book.Finish(m, o)
		if n == 0 && i == 0 {
			f.samples = append(f.samples, book.Trace(m, o))
			f.traces = append(f.traces, Trace{ID: o.ID, Mid: envelope.String(), Code: 200, Events: 1, Method: m.Method()})
		}
		row := Measurement{
			Tenant: p.TenantID, Product: p.ProductID, Device: p.Devices[0], MS: ms - 100,
			Temperature: m.Temperature, Seq: seq, Complete: true,
		}
		f.ordinary = append(f.ordinary, row)
		row.Mid = idgen.Derive(envelope, 0).String()
		row.ReceivedMS, row.Partition, row.SourceSeq = ms+2, i, seq
		f.mirrors = append(f.mirrors, row)
	}
	require.True(t, book.Valid())
	f.rows = append(f.rows, book.Uplinks...)
}

func TestSampledVerification(t *testing.T) {
	f := sampled(t)
	slices.Reverse(f.mirrors)
	f.traces = append(f.traces, Trace{Duplicate: true, ID: f.samples[0].ID})
	r := f.check(t, Options{Kind: "uplink"}, 0)
	require.Equal(t, 1, r.Samples)
	require.Equal(t, int64(12), r.Compared)
	require.Equal(t, RowCounts{Expected: 6, Actual: 6}, r.RowsByKind["mirror"])
	require.Equal(t, r.RowsByKind["mirror"], r.RowsByKind["property"])
	require.Len(t, r.Sampling, 6)
	for i, total := range r.Sampling {
		n := []int64{1, 1, 2, 2, 0, 0}[i]
		require.Equal(t, n, total.Planned)
		require.Equal(t, n, total.Properties)
		require.Equal(t, n, total.Mirror)
		require.Equal(t, n, total.Replied)
		require.Equal(t, n, total.Sent)
		require.Equal(t, f.run.Products[i%2].TenantID, total.Tenant)
		require.Equal(t, f.run.Phases[i/2].Name, total.Phase)
	}
}

// 默认产品的成功报文没有追踪。镜像的行数、来源和收发时钟照常核对。
func TestSampledWithoutTraces(t *testing.T) {
	f := sampled(t)
	f.traces = nil
	r := f.check(t, Options{Kind: "uplink"}, 0)
	require.Equal(t, 1, r.Samples)
	require.Equal(t, RowCounts{Expected: 6, Actual: 6}, r.RowsByKind["mirror"])

	for name, alter := range map[string]func(*sampleFixture){
		"missing": func(f *sampleFixture) { f.mirrors = f.mirrors[1:] },
		"source":  func(f *sampleFixture) { f.mirrors[0].SourceSeq = 0 },
		"clock":   func(f *sampleFixture) { f.mirrors[0].ReceivedMS = f.rows[0].RepliedMS[0] + 11 },
	} {
		t.Run(name, func(t *testing.T) {
			f := sampled(t)
			f.traces = nil
			alter(f)
			require.NotEmpty(t, f.check(t, Options{Kind: "uplink"}, 3).Issues)
		})
	}
}

func TestSampledStorageMismatch(t *testing.T) {
	f := sampled(t)
	f.ordinary, f.mirrors = nil, nil
	f.counts = func(s Series, kind string) ([]Cell, error) {
		require.Equal(t, "iot_d30", s.DB)
		require.Equal(t, "property", kind)
		return []Cell{{Rows: 1}}, nil
	}
	_, err := f.engine.Check(t.Context(), Options{Kind: "uplink"})
	require.ErrorIs(t, err, ErrConfiguration)
}

func TestSampledAcrossTwoShards(t *testing.T) {
	f := sampled(t)
	shards := []ledger.Run{f.run, f.run}
	for i := range shards {
		shards[i].Devices = 1
		shards[i].Products = f.run.Products[i : i+1]
	}
	merged, err := New(shards, f.plan, clock.Real())
	require.NoError(t, err)
	require.False(t, merged.HasInvalidShard())
	require.Len(t, merged.devices, 2)
	require.Equal(t, 2, merged.samples)
	changed := *shards[1].Sampling
	changed.Seed++
	shards[1].Sampling = &changed
	_, err = New(shards, f.plan, clock.Real())
	require.Error(t, err)
	_, err = New(shards[:1], f.plan, clock.Real())
	require.Error(t, err)
}

func TestSampledAnomalies(t *testing.T) {
	for name, alter := range map[string]func(*sampleFixture){
		"missing-property": func(f *sampleFixture) { f.ordinary = f.ordinary[1:] },
		"missing-mirror":   func(f *sampleFixture) { f.mirrors = f.mirrors[:5] },
		"extra":            func(f *sampleFixture) { f.ordinary = append(f.ordinary, f.ordinary[2]) },
		"duplicate": func(f *sampleFixture) {
			m := f.mirrors[3]
			m.Mid = idgen.NewString()
			f.mirrors = append(f.mirrors, m)
		},
		"wrong-time":    func(f *sampleFixture) { f.ordinary[0].MS++ },
		"wrong-tenant":  func(f *sampleFixture) { f.mirrors[0].Tenant = f.mirrors[4].Tenant },
		"wrong-device":  func(f *sampleFixture) { f.ordinary[0].Device = f.ordinary[3].Device },
		"wrong-product": func(f *sampleFixture) { f.mirrors[3].Product = f.mirrors[0].Product },
		"drain-extra": func(f *sampleFixture) {
			extra := f.ordinary[0]
			extra.MS = 64999
			f.ordinary = append(f.ordinary, extra)
		},
		"wrong-temp":      func(f *sampleFixture) { f.mirrors[1].Temperature = 0 },
		"wrong-seq":       func(f *sampleFixture) { f.ordinary[5].Seq = 1 },
		"null-column":     func(f *sampleFixture) { f.mirrors[3].Complete = false },
		"wrong-sample-id": func(f *sampleFixture) { f.rows[0].IDPrefix = "alternate-" },
		"sample-time":     func(f *sampleFixture) { f.samples[0].PropertyTimes[0]++ },
		"wrong-mid":       func(f *sampleFixture) { f.mirrors[0].Mid = idgen.NewString() },
		"source":          func(f *sampleFixture) { f.mirrors[1].SourceSeq = 0 },
		"partition":       func(f *sampleFixture) { f.mirrors[1].Partition = 8 },
		"clock-behind":    func(f *sampleFixture) { f.mirrors[1].ReceivedMS = f.rows[0].SentMS[1] - 11 },
		"clock-ahead":     func(f *sampleFixture) { f.mirrors[1].ReceivedMS = f.rows[0].RepliedMS[1] + 11 },
		"late":            func(f *sampleFixture) { f.mirrors[1].ReceivedMS = f.mirrors[1].MS + 60001 },
		"future":          func(f *sampleFixture) { f.mirrors[0].ReceivedMS = f.mirrors[0].MS - 1 },
		"early-send":      func(f *sampleFixture) { f.rows[0].SentMS[1] -= 2 },
		"unacknowledged":  func(f *sampleFixture) { f.rows[0].RepliedMS = nil },
		"missing-both-and-ledger": func(f *sampleFixture) {
			f.rows[0].SentMS = nil
			f.rows[0].RepliedMS = nil
			f.ordinary = f.ordinary[3:]
			f.mirrors = f.mirrors[3:]
		},
		"ack-holes":        func(f *sampleFixture) { f.rows[0].Acked[1]-- },
		"unknown":          func(f *sampleFixture) { f.rows[0].Unresolved[0]++ },
		"unexpected-event": func(f *sampleFixture) { f.rows[1].Acked[0]++ },
	} {
		t.Run(name, func(t *testing.T) {
			f := sampled(t)
			alter(f)
			r := f.check(t, Options{Kind: "uplink"}, 3)
			require.NotEmpty(t, r.Issues)
		})
	}
}

func TestSampledInvalidRun(t *testing.T) {
	for name, alter := range map[string]func(*ledger.Run){
		"drift":         func(r *ledger.Run) { r.Clock[1].ElapsedMS += 11 },
		"missing-clock": func(r *ledger.Run) { r.Clock = nil },
		"clock":         func(r *ledger.Run) { r.Checks["clock"] = false },
		"empty-sample":  func(r *ledger.Run) { r.Samples = 0 },
		"sample-count":  func(r *ledger.Run) { r.Samples = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			f := sampled(t)
			alter(&f.run)
			f.initEngine(t)
			f.check(t, Options{Kind: "uplink"}, 4)
		})
	}
}

func TestSampledInvalidPlan(t *testing.T) {
	for name, alter := range map[string]func(*ledger.Run){
		"missing":         func(r *ledger.Run) { r.Sampling = nil },
		"absent-slots":    func(r *ledger.Run) { r.Products[0].Slots = nil },
		"lane-ownership":  func(r *ledger.Run) { r.Sampling.Lanes[1].TenantID = r.Products[0].TenantID },
		"lane-duplicates": func(r *ledger.Run) { r.Products[1].Slots = r.Products[0].Slots },
		"invalid-slot":    func(r *ledger.Run) { r.Products[0].Slots[0].Index = 1 },
		"invalid-count":   func(r *ledger.Run) { r.Sampling.Lanes = r.Sampling.Lanes[:1] },
		"invalid-cycle":   func(r *ledger.Run) { r.Sampling.CyclesMS[1] = 51 },
		"missing-period":  func(r *ledger.Run) { r.Sampling.CyclesMS = nil },
		"empty-measure":   func(r *ledger.Run) { r.Phases[1].Measure = false },
		"period-gap":      func(r *ledger.Run) { r.Phases[1].StartMS += 10 },
	} {
		t.Run(name, func(t *testing.T) {
			f := sampled(t)
			alter(&f.run)
			_, err := New([]ledger.Run{f.run}, f.plan, clock.Real())
			require.Error(t, err)
		})
	}
}

func TestSampledEvidenceErrors(t *testing.T) {
	for name, alter := range map[string]func(*sampleFixture){
		"no-adapter":        func(f *sampleFixture) { f.engine.TD = f.fixture },
		"no-db":             func(f *sampleFixture) { f.readErr = ErrDatabaseMissing },
		"trace-read":        func(f *sampleFixture) { f.errorTD = errors.New("unavailable") },
		"missing-id":        func(f *sampleFixture) { f.samples[0].ID = "" },
		"missing-sample":    func(f *sampleFixture) { f.samples = nil },
		"processing-failed": func(f *sampleFixture) { f.traces[0].Code = 400 },
		"partly-dropped":    func(f *sampleFixture) { f.traces[0].Dropped = true },
		"trace-duplicate":   func(f *sampleFixture) { f.traces = append(f.traces, f.traces[0]) },
		"bad-trace-mid":     func(f *sampleFixture) { f.traces[0].Mid = "broken" },
	} {
		t.Run(name, func(t *testing.T) {
			f := sampled(t)
			alter(f)
			_, err := f.engine.Check(t.Context(), Options{Kind: "uplink"})
			require.Error(t, err)
		})
	}
}
