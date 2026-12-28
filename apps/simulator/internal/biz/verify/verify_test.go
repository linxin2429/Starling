package verify

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type fixture struct {
	engine                       *Engine
	run                          ledger.Run
	plan                         map[string]string
	rows                         []ledger.Uplink
	samples                      []ledger.Sample
	connections                  []ledger.Connection
	down                         []ledger.Downlink
	latest                       map[string]int64
	list                         []Command
	previous                     *Command
	online                       func(string, int) ([]string, int, string, error)
	counts                       func(Series, string) ([]Cell, error)
	points                       []Point
	traces                       []Trace
	events                       map[string]int
	eventTimes                   []int64
	archive                      []Command
	archiveCalls                 int
	offline                      []Status
	readerErr, errorTD, errorAPI error
}

func newFixture(t *testing.T, n int) *fixture {
	t.Helper()
	now := clock.Real().Now().UTC().Truncate(time.Minute).UnixMilli()
	product := ledger.Product{
		TenantID: idgen.NewString(), ProductID: idgen.NewString(),
		ProductKey: "testproduct00001", DebounceMS: 5000, NeedsExt: true,
	}
	f := &fixture{plan: map[string]string{product.TenantID: "iot_d90"}, latest: map[string]int64{}, events: map[string]int{}}
	f.run = ledger.Run{Devices: n, StartMS: now - 60000, EndMS: now + 60000, Valid: new(true)}
	for range n {
		id := idgen.NewString()
		product.Devices = append(product.Devices, id)
		book := ledger.NewDevice(id, product.TenantID, product.ProductID, f.run.StartMS, f.run.EndMS, true)
		f.rows = append(f.rows, book.Uplinks...)
		f.connections = append(f.connections, ledger.Connection{DeviceID: id, Event: "up", MS: f.run.StartMS + 100})
	}
	f.run.Products = []ledger.Product{product}
	f.online = func(_ string, _ int) ([]string, int, string, error) {
		return product.Devices, len(product.Devices), "", f.errorAPI
	}
	f.counts = func(s Series, kind string) ([]Cell, error) {
		if s.DB != "iot_d90" {
			return nil, f.errorTD
		}
		var list []Cell
		for j := range f.rows {
			u := &f.rows[j]
			if u.Kind != kind {
				continue
			}
			for i, n := range u.Acked {
				if n != 0 {
					list = append(list, Cell{u.DeviceID, u.BaseMS + int64(i)*ledger.Window, int64(n)})
				}
			}
		}
		return list, f.errorTD
	}
	f.initEngine(t)
	return f
}

func (f *fixture) initEngine(t *testing.T) {
	t.Helper()
	e, err := New([]ledger.Run{f.run}, f.plan, clock.Real())
	require.NoError(t, err)
	e.Records = f
	e.API = f
	e.TD = f
	f.engine = e
}

func (f *fixture) check(t *testing.T, o Options, exit int) *Result {
	t.Helper()
	r, err := f.engine.Check(t.Context(), o)
	require.NoError(t, err)
	require.Equal(t, exit, r.ExitCode, "%+v", r)
	return r
}

func (f *fixture) id(i int) string                           { return f.run.Products[0].Devices[i] }
func (f *fixture) Uplinks() ([]ledger.Uplink, error)         { return f.rows, f.readerErr }
func (f *fixture) Samples() ([]ledger.Sample, error)         { return f.samples, f.readerErr }
func (f *fixture) Connections() ([]ledger.Connection, error) { return f.connections, f.readerErr }
func (f *fixture) Downlinks() ([]ledger.Downlink, error)     { return f.down, f.readerErr }
func (f *fixture) Latest(_ context.Context, _ string, ids []string) (map[string]int64, error) {
	if len(ids) > 100 {
		return nil, errors.New("每次只允许 100 台")
	}
	return f.latest, f.errorAPI
}

func (f *fixture) Commands(_ context.Context, _ string, _ Span, token string) ([]Command, string, error) {
	if token == "" && len(f.list) > 1 {
		return f.list[:1], "second", f.errorAPI
	}
	if token == "second" {
		return f.list[1:], "", f.errorAPI
	}
	return f.list, "", f.errorAPI
}

func (f *fixture) Command(context.Context, string, string) (*Command, error) {
	return f.previous, f.errorAPI
}

func (f *fixture) Online(_ context.Context, _ string, _ []string, token string, size int) ([]string, int, string, error) {
	return f.online(token, size)
}

func (*fixture) Databases() []string { return []string{"iot_d30", "iot_d90", "iot_d365"} }
func (f *fixture) Counts(_ context.Context, s Series, kind string) ([]Cell, error) {
	return f.counts(s, kind)
}

func (f *fixture) Points(context.Context, Series, string) ([]Point, error) {
	return f.points, f.errorTD
}

func (f *fixture) Traces(_ context.Context, _ Series, _, message string) ([]Trace, error) {
	if message == "" {
		return f.traces, f.errorTD
	}
	return slices.DeleteFunc(slices.Clone(f.traces), func(v Trace) bool { return v.ID != message }), f.errorTD
}

func (f *fixture) Events(context.Context, Series, string, []string) (map[string]int, error) {
	return f.events, f.errorTD
}

func (f *fixture) EventTimes(_ context.Context, s Series, _ string) ([]int64, error) {
	outside := func(ms int64) bool { return ms < s.Start || ms >= s.End }
	return slices.DeleteFunc(slices.Clone(f.eventTimes), outside), f.errorTD
}

func (f *fixture) Archive(context.Context, Series) ([]Command, error) {
	f.archiveCalls++
	return f.archive, f.errorTD
}

func (f *fixture) Statuses(context.Context, Series, bool) ([]Status, error) {
	return f.offline, f.errorTD
}

func TestVerifyConfiguration(t *testing.T) {
	f := newFixture(t, 1)
	_, err := New(nil, nil, nil)
	require.Error(t, err)
	_, err = New([]ledger.Run{f.run, f.run}, f.plan, nil)
	require.Error(t, err)
	_, err = New([]ledger.Run{f.run}, nil, nil)
	require.ErrorIs(t, err, ErrConfiguration)
	_, err = f.engine.Check(t.Context(), Options{Kind: "invalid"})
	require.ErrorIs(t, err, ErrConfiguration)
	f.run.Valid = new(false)
	f.initEngine(t)
	f.check(t, Options{Kind: "uplink"}, 4)
	f.run.Valid = nil
	f.initEngine(t)
	f.readerErr = errors.New("read")
	for _, kind := range []string{"downlink", "latest", "uplink"} {
		_, err = f.engine.Check(t.Context(), Options{Kind: kind})
		require.ErrorIs(t, err, f.readerErr)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = f.engine.Check(ctx, Options{Kind: "offline", At: clock.Real().Now().Add(time.Minute)})
	require.ErrorIs(t, err, context.Canceled)
}

func TestLatest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, 101)
		f.rows[0].MaxAckedSeq = 12
		f.rows[0].MaxSentSeq = 15
		opts := Options{Kind: "latest", Wait: time.Second}
		start := f.engine.Clock.Now()
		f.check(t, opts, 3)
		require.Equal(t, time.Second, f.engine.Clock.Now().Sub(start))
		for _, n := range []int64{12, 13, 14, 15} {
			f.latest[f.id(0)] = n
			require.EqualValues(t, 101, f.check(t, opts, 0).Compared)
		}
		f.latest[f.id(0)] = 16
		f.check(t, opts, 3)
		f.errorAPI = errors.New("api")
		_, err := f.engine.Check(t.Context(), opts)
		require.ErrorIs(t, err, f.errorAPI)
	})
}
