package query

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type storage struct {
	actor                     Actor
	devices                   map[uuid.UUID]uuid.UUID
	dir                       map[uuid.UUID]schema.Directory
	dbs                       []route.Database
	cache                     map[uuid.UUID]Snapshot
	cacheErr, catErr, errorTD error
	history                   map[uuid.UUID]map[string]Samples
	records                   map[string][]Record
	logs                      map[string][]Entry
	buckets                   map[string][]Bucket
	queries                   atomic.Int32
}

func (f *storage) Lookup(_ context.Context, a Actor, _ []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	if a.TenantID != f.actor.TenantID {
		return nil, nil
	}
	return f.devices, nil
}

func (f *storage) Directory(_ context.Context, _, id uuid.UUID) (schema.Directory, error) {
	return f.dir[id], f.catErr
}

func (f *storage) Databases(context.Context, uuid.UUID) ([]route.Database, error) { return f.dbs, nil }

func (f *storage) Get(context.Context, uuid.UUID, []uuid.UUID, []string) (map[uuid.UUID]Snapshot, error) {
	return f.cache, f.cacheErr
}

func (f *storage) Latest(_ context.Context, r Origin, dir schema.Directory, _ time.Time, _ Pending) (Samples, error) {
	f.queries.Add(1)
	vals := f.history[r.DeviceID][r.Database.Name]
	if vals == nil {
		return nil, f.errorTD
	}
	out := make(Samples)
	for id, v := range vals {
		if _, ok := dir[id]; ok {
			out[id] = v
		}
	}
	return out, nil
}

func (f *storage) Properties(_ context.Context, r PropertyRead, _ Pending) ([]Record, error) {
	f.queries.Add(1)
	db := r.Database.Name
	if r.Extended {
		db += "-ext"
	}
	rows := slices.Clone(f.records[db])
	if !r.Ascending {
		slices.Reverse(rows)
	}
	var out []Record
	for _, row := range rows {
		if !r.After.TS.IsZero() {
			last := r.After.TS.UnixMilli()
			if before(row.TS, last, r.Ascending) {
				continue
			}
			if row.TS == last {
				cmp := bytes.Compare(row.MID[:], r.After.MID[:])
				if r.After.MID == uuid.Nil || cmp == 0 || cmp < 0 == r.Ascending {
					continue
				}
			}
		}
		row.Values = maps.Clone(row.Values)
		out = append(out, row)
		if len(out) >= r.Limit {
			break
		}
	}
	return out, f.errorTD
}

func (f *storage) Logs(_ context.Context, r LogRead, _ Pending) ([]Entry, error) {
	f.queries.Add(1)
	return f.logs[r.Database.Name], f.errorTD
}

func (f *storage) Aggregate(_ context.Context, r AggregateRead, _ Pending) ([]Bucket, error) {
	f.queries.Add(1)
	return f.buckets[r.Database.Name], f.errorTD
}

type sampleFixture struct {
	*storage
	svc         *Service
	device, pid uuid.UUID
	now         time.Time
}

func sampleData(t *testing.T) sampleFixture {
	t.Helper()
	id, pid := idgen.New(), idgen.New()
	f := &storage{
		actor:   Actor{TenantID: idgen.New(), Scope: Scope{DataScope: principal.ScopeAll}},
		devices: map[uuid.UUID]uuid.UUID{id: pid},
		dbs:     []route.Database{{Name: "old", KeepDays: 90}, {Name: "new", KeepDays: 30}},
		dir: map[uuid.UUID]schema.Directory{pid: {
			"Temp": {ID: "Temp", Columns: []schema.Field{{Name: "c_t", Type: tsl.TypeDouble}}},
			"arr":  {ID: "arr", Ext: tsl.ExtJSON}, "desc": {ID: "desc", Ext: tsl.ExtText},
		}},
		cache:   make(map[uuid.UUID]Snapshot),
		history: make(map[uuid.UUID]map[string]Samples),
	}
	clk := clock.NewFake(time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
	v := NewVisibility(f, time.Second, clk)
	e := NewExecutor(8, 4, NewBreaker(BreakerOptions{Clock: clk, Failures: 5}), nil)
	t.Cleanup(v.Close)
	t.Cleanup(e.Close)
	s := &Service{
		Clock: clk, Visibility: v, Routes: f, Catalog: f, Live: f, Store: f, Executor: e, MaxBytes: 2 << 20,
		TraceDB: route.Database{Name: "trace", KeepDays: 15},
	}
	return sampleFixture{storage: f, svc: s, device: id, pid: pid, now: clk.Now()}
}

func TestLatestPartial(t *testing.T) {
	f := sampleData(t)
	other, third, otherProduct := idgen.New(), idgen.New(), idgen.New()
	f.devices[other], f.devices[third] = f.pid, otherProduct
	f.dir[otherProduct] = schema.Directory{"other": {ID: "other"}}
	f.cache[f.device] = Snapshot{Values: Samples{"arr": {TS: 10, Value: JSON("[0]")}, "other": {Value: true}}}
	f.cache[other] = Snapshot{Values: Samples{"Temp": {TS: 8, Value: 11.2}}}
	f.cache[third] = Snapshot{Values: Samples{"other": {TS: 20, Value: true}}, Complete: true}
	f.errorTD = biz.ErrUnavailable
	f.history[f.device] = map[string]Samples{
		"old": {"Temp": {TS: 3, Value: 22.0}, "arr": {TS: 10, Value: JSON("[1]")}, "desc": {TS: 12, Value: "old"}},
		"new": {"Temp": {TS: 3, Value: 23.0}, "arr": {TS: 9, Value: JSON("[2]")}, "desc": {TS: 11, Value: "new"}},
	}
	f.history[other] = map[string]Samples{"new": {"Temp": {TS: 9, Value: 11.5}}}
	r := LatestRequest{Actor: f.actor, IDs: []uuid.UUID{third, other, f.device}, Properties: []string{"Temp", "arr", "desc", "other"}}
	got, err := f.svc.Latest(t.Context(), r)
	require.NoError(t, err)
	require.False(t, got.Fallback)
	require.Len(t, got.Items, 3)
	require.Equal(t, f.cache[third], got.Items[0])
	require.Equal(t, f.cache[other], got.Items[1])
	require.True(t, got.Items[2].Complete)
	require.Equal(t, Samples{"Temp": {TS: 3, Value: 23.0}, "arr": {TS: 10, Value: JSON("[0]")}, "desc": {TS: 12, Value: "old"}}, got.Items[2].Values)
	require.Contains(t, f.cache[f.device].Values, "other")
	require.EqualValues(t, 4, f.queries.Load())
	r.Properties = append(r.Properties, "absent")
	_, err = f.svc.Latest(t.Context(), r)
	require.ErrorIs(t, err, biz.ErrPropertyNotFound)
	require.Equal(t, "absent", errorx.From(err).Metadata()["property_ids"])
	r.IDs = append(r.IDs, idgen.New())
	_, err = f.svc.Latest(t.Context(), r)
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
}

func TestLatestFallback(t *testing.T) {
	f := sampleData(t)
	ctx := t.Context()
	r := LatestRequest{Actor: f.actor, IDs: []uuid.UUID{f.device}}
	f.cache[f.device] = Snapshot{Values: Samples{"Temp": {TS: 1, Value: 1.0}}, Complete: true}
	f.catErr = biz.ErrUnavailable
	got, err := f.svc.Latest(ctx, r)
	require.NoError(t, err)
	require.Equal(t, f.cache[f.device], got.Items[0])
	require.Zero(t, f.queries.Load())
	f.cacheErr = biz.ErrUnavailable
	_, err = f.svc.Latest(ctx, r)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	f.catErr = nil
	f.history[f.device] = map[string]Samples{"old": {"Temp": {TS: 12, Value: 2.0}}}
	got, err = f.svc.Latest(ctx, r)
	require.NoError(t, err)
	require.True(t, got.Fallback)
	require.True(t, got.Items[0].Complete)
	require.Equal(t, 2.0, got.Items[0].Values["Temp"].Value)
	for _, tt := range []struct{ cause, want error }{{context.DeadlineExceeded, biz.ErrUnavailable}, {biz.ErrRateLimited, biz.ErrRateLimited}} {
		f.errorTD = tt.cause
		_, err = f.svc.Latest(ctx, r)
		require.ErrorIs(t, err, tt.want)
	}
	f.dbs = nil
	_, err = f.svc.Latest(ctx, r)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	f.cacheErr = nil
	delete(f.cache, f.device)
	got, err = f.svc.Latest(ctx, r)
	require.NoError(t, err)
	require.False(t, got.Items[0].Complete)
}

func TestRawPaging(t *testing.T) {
	f := sampleData(t)
	start := f.now.Add(-time.Minute)
	base := start.UnixMilli()
	record := func(ts int64, mid byte, key string, v any) Record {
		return Record{TS: base + ts, MID: uuid.UUID{15: mid}, Values: map[string]any{key: v}}
	}
	f.records = map[string][]Record{
		"old": {record(2, 0, "Temp", 1.0), record(3, 0, "Temp", 2.0), record(4, 0, "Temp", 3.0)},
		"new": {record(1, 0, "Temp", 9.0), record(3, 0, "Temp", 8.0)},
		"old-ext": {
			record(1, 1, "arr", JSON("[1]")), record(1, 2, "arr", JSON("[2]")), record(1, 3, "desc", "old"),
			record(1, 4, "arr", JSON("[3]")), record(3, 5, "arr", JSON("[4]")), record(5, 6, "arr", JSON("[5]")),
		},
		"new-ext": {record(1, 1, "desc", "new"), record(2, 2, "desc", "more"), record(6, 3, "desc", "last")},
	}
	want := []map[string]any{
		{"arr": JSON("[3]"), "desc": "new", "Temp": 9.0},
		{"desc": "more", "Temp": 1.0},
		{"arr": JSON("[4]"), "Temp": 8.0},
		{"Temp": 3.0},
		{"arr": JSON("[5]")},
		{"desc": "last"},
	}
	for _, limit := range []int{1, 2, 3, 6, 100} {
		for _, budget := range []int{1, 49, 100, 2 << 20} {
			for _, asc := range []bool{true, false} {
				f.svc.MaxBytes = budget
				r := RawRequest{
					Actor: f.actor, DeviceID: f.device, Properties: []string{"Temp", "arr", "desc"},
					Page: Page{Range: Range{Start: start, End: f.now}, Limit: limit, Ascending: asc},
				}
				var got []map[string]any
				for {
					out, err := f.svc.Raw(t.Context(), r)
					require.NoError(t, err)
					require.NotEmpty(t, out.Items)
					for _, row := range out.Items {
						got = append(got, row.Values)
					}
					require.LessOrEqual(t, len(got), len(want))
					if !out.More {
						break
					}
					r.After.TS = time.UnixMilli(out.Items[len(out.Items)-1].TS)
				}
				if !asc {
					slices.Reverse(got)
				}
				require.Equal(t, want, got, "limit %d budget %d asc %v", limit, budget, asc)
			}
		}
	}
}

func TestRawValidationAndErrors(t *testing.T) {
	f := sampleData(t)
	ctx := t.Context()
	r := RawRequest{Actor: f.actor, DeviceID: f.device, Properties: []string{"Temp"}, Page: Page{Limit: 4, Ascending: true}}
	check := func(want error) { t.Helper(); _, err := f.svc.Raw(ctx, r); require.ErrorIs(t, err, want) }
	_, err := f.svc.Raw(ctx, r)
	require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
	r.Start, r.End = f.now.Add(-100*24*time.Hour), f.now
	check(biz.ErrQueryRangeExceeded)
	r.Start = f.now.Add(-time.Hour)
	r.Properties = []string{"missing"}
	check(biz.ErrPropertyNotFound)
	r.Properties = []string{"Temp"}
	f.catErr = biz.ErrUnavailable
	check(biz.ErrUnavailable)
	f.catErr = nil
	f.errorTD = biz.ErrTimeout
	check(biz.ErrTimeout)
	f.errorTD = nil
	f.records = map[string][]Record{"new": {{TS: f.now.UnixMilli() - 1, Values: map[string]any{"Temp": 1.0}}, {More: true}}}
	page, err := f.svc.Raw(ctx, r)
	require.NoError(t, err)
	require.True(t, page.More)
	f.dbs = nil
	check(biz.ErrUnavailable)
	delete(f.devices, f.device)
	check(biz.ErrDeviceNotFound)
	assert.Equal(t, "2097152", errorx.From(f.svc.ResponseTooLarge()).Metadata()["limit_bytes"])
}
