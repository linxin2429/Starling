package ruleagg

import (
	"context"
	"encoding/binary"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type testStore struct {
	svc                               *Service
	req                               Request
	bound                             coverage.Boundary
	proof                             coverage.Snapshot
	candidates                        map[string][]Candidate
	stored                            Lease
	staged                            State
	digest                            [32]byte
	reads, prepares, drops, incidents int
	pinErr, getErr, errorRead         error
}

func setup(t *testing.T) *testStore {
	now := time.Unix(3600, 0).UTC()
	clk := clock.NewFake(now)
	f := &testStore{
		req: Request{
			Read: coverage.Read{
				TenantID: idgen.New(), ReadID: idgen.NewV7At(now), BindingID: idgen.New(),
				OccurrenceID: idgen.New(), VersionID: idgen.New(), Start: now.Add(-time.Hour), End: now,
			},
			Scope:     query.Scope{DataScope: principal.ScopeAll, RequireCurrent: true, OrgTreeVersion: 1},
			ProductID: idgen.New(), Devices: []uuid.UUID{idgen.New(), idgen.New()}, Path: "c", Function: query.Average, ModelVersion: 3,
		},
		bound:      coverage.Boundary{Epoch: idgen.New(), CheckpointID: idgen.New(), Uplink: []int64{1000000, 1000000}},
		candidates: map[string][]Candidate{},
	}
	f.proof = coverage.Snapshot{
		CompleteFrom: now.Add(-2 * time.Hour), Epoch: f.bound.Epoch, Revision: 1, RouteRevision: 5,
		Databases: []route.Database{{Name: "a", KeepDays: 30}, {Name: "b", KeepDays: 90}},
	}
	v := query.NewVisibility(f, time.Second, clk)
	t.Cleanup(v.Close)
	executor := query.NewExecutor(8, 4, query.NewBreaker(query.BreakerOptions{Clock: clk, Failures: 5}), nil)
	t.Cleanup(executor.Close)
	f.svc = &Service{
		Query: &query.Service{Clock: clk, Visibility: v, Executor: executor, Catalog: f, Routes: f},
		Store: f, Evidence: f, Ledger: f, Stage: f, Scanned: func(context.Context, string, int64) {}, Observe: func(context.Context, string) {},
	}
	return f
}

func (f *testStore) Lookup(context.Context, query.Actor, []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	panic("弱读")
}

func (f *testStore) CurrentTargets(_ context.Context, _ query.Actor, s query.Selection) (query.TargetPage, error) {
	var p query.TargetPage
	for _, id := range s.IDs {
		p.Items = append(p.Items, query.Device{Target: query.Target{DeviceID: id, ProductID: f.req.ProductID}})
	}
	return p, nil
}

func (f *testStore) Directory(context.Context, uuid.UUID, uuid.UUID) (schema.Directory, error) {
	return schema.Directory{"c": {ID: "c", Columns: []schema.Field{{Name: "c_temp", Type: tsl.TypeLong}}}}, nil
}

func (f *testStore) Databases(context.Context, uuid.UUID) ([]route.Database, error) {
	return f.proof.Databases, nil
}

func (f *testStore) Coverage(context.Context, coverage.Request) (coverage.Snapshot, error) {
	return f.proof, nil
}

func (f *testStore) Pin(context.Context, coverage.Read) (coverage.Boundary, error) {
	return f.bound, f.pinErr
}

func (f *testStore) RecordGap(context.Context, coverage.Incident) error { f.incidents++; return nil }

func (f *testStore) Counts(_ context.Context, r MirrorRead, _ query.Pending) (map[uuid.UUID]int64, error) {
	out := map[uuid.UUID]int64{}
	for _, x := range f.candidates[r.Database.Name] {
		out[x.DeviceID]++
	}
	return out, nil
}

func (f *testStore) Candidates(_ context.Context, r MirrorRead, _ query.Pending) ([]Candidate, error) {
	f.reads++
	if f.prepares == 0 {
		panic("未先持久化计数计划")
	}
	rows := f.candidates[r.Database.Name]
	i, _ := slices.BinarySearchFunc(rows, r.After, func(x Candidate, c query.Cursor) int { return order(x.Cursor, c) })
	if i < len(rows) && order(rows[i].Cursor, r.After) == 0 {
		i++
	}
	return rows[i:min(i+r.Limit, len(rows))], f.errorRead
}

func (f *testStore) Acquire(_ context.Context, id *Identity) (Lease, error) {
	if f.stored.ID == uuid.Nil {
		f.stored = Lease{ID: idgen.New(), Identity: *id}
	}
	f.stored.Version++
	return f.stored, nil
}
func (f *testStore) Prepare(context.Context, *Lease) error { f.prepares++; return nil }
func (f *testStore) Save(_ context.Context, l *Lease, ref Ref, complete bool) error {
	if complete {
		f.stored = Lease{}
		return nil
	}
	f.stored = *l
	f.stored.Ref = ref
	f.stored.Part = l.Plan.Part
	return nil
}

func (f *testStore) Get(_ context.Context, _ Ref, d [32]byte) (State, error) {
	if d != f.digest {
		return State{}, biz.ErrUnavailable
	}
	return f.staged, f.getErr
}

func (f *testStore) Put(_ context.Context, r Ref, d [32]byte, s State) (Ref, error) {
	f.staged, f.digest = s, d
	return r, nil
}
func (f *testStore) Delete(context.Context, Ref) error { f.drops++; return nil }

func (f *testStore) row(seq, ts, n int64) Candidate {
	var mid uuid.UUID
	binary.BigEndian.PutUint64(mid[8:], uint64(seq))
	return Candidate{
		Cursor: query.Cursor{MID: mid, TS: time.UnixMilli(ts)}, DeviceID: f.req.Devices[0],
		Received: time.UnixMilli(ts + 1), Sequence: seq, Value: n,
	}
}

func TestMergeAcrossMirrors(t *testing.T) {
	f := setup(t)
	first := f.row(1, 10, 7)
	later := f.row(2, 10, 11)
	last := f.row(3, 11, 13)
	f.candidates["a"] = []Candidate{first, later}
	f.candidates["b"] = []Candidate{first, last}
	results, err := f.svc.Aggregate(t.Context(), f.req)
	require.NoError(t, err)
	require.Equal(t, []Result{{f.req.Devices[0], 2, 12.0}, {DeviceID: f.req.Devices[1]}}, results)
	f.req.Function = query.Count
	results, err = f.svc.Aggregate(t.Context(), f.req)
	require.NoError(t, err)
	require.Equal(t, int64(2), results[0].Value)
	require.Equal(t, int64(0), results[1].Value)
	f.candidates["b"][0].Value = int64(5)
	_, err = f.svc.Aggregate(t.Context(), f.req)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	require.Equal(t, 1, f.incidents)
}

func TestSameMillisecondResume(t *testing.T) {
	f := setup(t)
	// 64 条语句后仍未越过此毫秒，另一个库在最后重复同键。
	rows := make([]Candidate, 65000)
	for i := range rows {
		rows[i] = f.row(int64(i+1), 10, int64(i))
	}
	f.candidates["a"] = rows
	f.candidates["b"] = []Candidate{rows[len(rows)-1]}
	got, err := f.svc.Aggregate(t.Context(), f.req)
	require.ErrorIs(t, err, biz.ErrIngestPending)
	require.Empty(t, got)
	require.Equal(t, 62, f.reads)
	require.Zero(t, f.staged.Metrics[0].Count)
	require.NotNil(t, f.staged.PendingTS)
	require.True(t, f.stored.Plan.Large)
	// 丢失阶段对象时从同一前缀、第一条候选重算。
	f.getErr = ErrMissing
	_, err = f.svc.Aggregate(t.Context(), f.req)
	require.ErrorIs(t, err, biz.ErrIngestPending)
	require.Equal(t, 2, f.prepares)
	f.getErr = nil
	got, err = f.svc.Aggregate(t.Context(), f.req)
	require.NoError(t, err)
	require.Equal(t, Result{DeviceID: f.req.Devices[0], Count: 1, Value: 64999.0}, got[0])
	require.Equal(t, 2, f.drops)
	require.Zero(t, f.incidents)
}

func TestRejectBadEvidence(t *testing.T) {
	f := setup(t)
	_, err := NewPlan([][]int64{{MaxCandidates, 1}}, 2)
	require.ErrorIs(t, err, biz.ErrQueryPointsExceeded)
	p, err := NewPlan([][]int64{{1, MaxRows + 1, 1}}, 3)
	require.NoError(t, err)
	require.Equal(t, []int{1, 2, 3}, p.Groups)
	require.True(t, p.valid(1, 3))
	p.Left[0][0]++
	require.False(t, p.valid(1, 3))
	f.pinErr = biz.ErrIngestPending
	_, err = f.svc.Aggregate(t.Context(), f.req)
	require.ErrorIs(t, err, biz.ErrIngestPending)
	require.Zero(t, f.reads)
	f.pinErr = nil
	got, err := f.svc.Aggregate(t.Context(), f.req)
	require.NoError(t, err)
	require.Nil(t, got[0].Value)
	f.bound.Uplink[0] = 0
	f.candidates["a"] = []Candidate{f.row(1, 1, 0)}
	_, err = f.svc.Aggregate(t.Context(), f.req)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	f.req.Start = f.req.Start.Add(time.Millisecond)
	_, err = f.svc.Aggregate(t.Context(), f.req)
	require.Error(t, err)
}

func TestAggregateEvidenceBoundaries(t *testing.T) {
	for name, change := range map[string]func(*testStore){
		"stale epoch":        func(f *testStore) { f.bound.Epoch = idgen.New() },
		"checkpoint missing": func(f *testStore) { f.bound.CheckpointID = uuid.Nil },
		"no partitions":      func(f *testStore) { f.bound.Uplink = nil },
		"retention moved":    func(f *testStore) { f.proof.CompleteFrom = f.req.Start.Add(time.Second) },
		"device absent":      func(f *testStore) { f.req.Devices = nil },
		"device duplicated":  func(f *testStore) { f.req.Devices[1] = f.req.Devices[0] },
		"missing field":      func(f *testStore) { f.req.Path = "gone" },
		"bad model":          func(f *testStore) { f.req.ModelVersion = 0 },
		"out of prefix":      func(f *testStore) { f.bound.Uplink[0] = 1 },
		"unbound device":     func(f *testStore) { f.candidates["a"][0].DeviceID = idgen.New() },
		"regressed cursor":   func(f *testStore) { f.candidates["a"][1].Cursor = f.candidates["a"][0].Cursor },
		"candidate read":     func(f *testStore) { f.errorRead = biz.ErrUnavailable },
	} {
		t.Run(name, func(t *testing.T) {
			f := setup(t)
			f.candidates["a"] = []Candidate{f.row(1, 5, 11), f.row(2, 9, 15)}
			change(f)
			got, err := f.svc.Aggregate(t.Context(), f.req)
			require.Error(t, err)
			require.Empty(t, got)
		})
	}
}

func TestPlanProofAndRejectedStage(t *testing.T) {
	for _, bad := range [][][]int64{nil, {{0}}, {{-1, 1}}, {{1, 1}, {1}}} {
		_, err := NewPlan(bad, 2)
		require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	}
	p, err := NewPlan([][]int64{{1, MaxRows}}, 2)
	require.NoError(t, err)
	require.True(t, p.valid(1, 2))
	p.Group = 1
	require.False(t, p.valid(1, 2))
	p.Left[0][0] = 0
	require.True(t, p.valid(1, 2))
	p.Left[0] = nil
	require.False(t, p.valid(1, 2))
	p.Groups[1] = 999
	require.False(t, p.valid(1, 2))
	f := setup(t)
	ctx := t.Context()
	scan, err := f.svc.begin(ctx, &f.req, f.svc.Query.Clock.Now())
	require.NoError(t, err)
	require.NoError(t, scan.prepare(ctx))
	scan.lease.Ref.AttemptID = idgen.New()
	f.digest, err = scan.lease.progress()
	require.NoError(t, err)
	require.ErrorIs(t, scan.resume(ctx), biz.ErrUnavailable)
	f.staged = scan.state
	f.staged.Winners = map[int]Head{-1: {}}
	require.ErrorIs(t, scan.resume(ctx), biz.ErrUnavailable)
	f.staged.Winners = nil
	f.getErr = biz.ErrRateLimited
	require.ErrorIs(t, scan.resume(ctx), biz.ErrRateLimited)
	scan.statements = MaxStatements
	require.ErrorIs(t, scan.prepare(ctx), biz.ErrIngestPending)
}

// FuzzRuleAggregateMerge 以离线的设备、毫秒映射校验流式归并，重复分库不增加同一毫秒的样本数。
func FuzzRuleAggregateMerge(f *testing.F) {
	f.Add([]byte{0, 0, 1, 2, 3, 6, 9, 16, 255})
	f.Add([]byte{7, 4, 0, 7, 1, 4, 63, 126, 147})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > 128 {
			return
		}
		store := setup(t)
		expected := [2]map[int64]int{{}, {}}
		for i, b := range raw {
			device := int(b & 1)
			ts := int64(b >> 4)
			rank := int(b >> 1 & 3)
			x := store.row(int64(i+1), ts, int64(i))
			x.DeviceID = store.req.Devices[device]
			x.Received = time.UnixMilli(ts + 1 + int64(rank))
			if prev, ok := expected[device][ts]; !ok || rank >= int(raw[prev]>>1&3) {
				expected[device][ts] = i
			}
			which := int(b) % 3
			if which != 1 {
				store.candidates["a"] = append(store.candidates["a"], x)
			}
			if which != 2 {
				store.candidates["b"] = append(store.candidates["b"], x)
			}
		}
		for _, rows := range store.candidates {
			slices.SortFunc(rows, func(a, b Candidate) int { return order(a.Cursor, b.Cursor) })
		}
		got, err := store.svc.Aggregate(t.Context(), store.req)
		require.NoError(t, err)
		for i, values := range expected {
			require.Equal(t, int64(len(values)), got[i].Count)
			if len(values) == 0 {
				require.Nil(t, got[i].Value)
				continue
			}
			var total int
			for _, index := range values {
				total += index
			}
			require.Equal(t, float64(total)/float64(len(values)), got[i].Value)
		}
	})
}
