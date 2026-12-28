package rollup

import (
	"context"
	"crypto/sha256"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func TestSchedulePrefix(t *testing.T) {
	s := Schedule{
		ID: idgen.New(), TenantID: idgen.New(), DesiredEnabled: true, State: "registering",
		Revision: 2, SettledSeq: 2,
	}
	s.Minute = Minute(s.TenantID)
	require.GreaterOrEqual(t, s.Minute, 5)
	require.Less(t, s.Minute, 55)
	at := time.Date(2026, 3, 4, 0, s.Minute, 0, 0, time.UTC)
	require.True(t, s.Due(at))
	require.Equal(t, at.Add(-time.Hour), LastScheduled(at.Add(-time.Microsecond), s.Minute))
	require.Equal(t, at, LastScheduled(at, s.Minute))
	require.True(t, ValidAt(at, s.Minute))
	require.Contains(t, s.Expression(), " * * * *")
	valid := []Occurrence{
		{Seq: 3, Revision: 1, FireID: idgen.New(), FireTime: at.Add(-3 * time.Hour)},
		{Seq: 4, MissingEnd: 8},
		{Seq: 9, Revision: 2, FireTime: at.Add(-time.Hour), GapEnd: at},
		{Seq: 10, Revision: 2, FireID: idgen.New(), FireTime: at},
	}
	seq, err := s.Verify(Sync{Occurrences: valid}, at)
	require.NoError(t, err)
	require.EqualValues(t, 10, seq)
	for _, bad := range []Occurrence{
		{Seq: 2},
		{Seq: 3, Revision: 2, FireTime: at},
		{Seq: 3, MissingEnd: 1},
		{Seq: 3, Revision: 2, FireTime: at, FireID: uuid.New()},
		{Seq: 3, Revision: 2, FireTime: at.Add(time.Minute), FireID: idgen.New()},
		{Seq: 3, Revision: 2, FireTime: at, GapEnd: at.Add(time.Hour)},
	} {
		_, err = s.Verify(Sync{Occurrences: []Occurrence{bad}}, at)
		require.ErrorIs(t, err, ErrConflict)
	}
	require.LessOrEqual(t, Backoff(100), time.Minute)
	require.GreaterOrEqual(t, Backoff(0), time.Second)
}

func TestRecentAndBackfill(t *testing.T) {
	at := time.Date(2026, 3, 4, 0, 17, 0, 0, time.UTC)
	boundary := at.Truncate(time.Hour)
	require.Equal(t, boundary, Boundary(boundary, time.Hour))
	require.Equal(t, boundary.Add(24*time.Hour), Boundary(at, 24*time.Hour))
	start := boundary.Add(-72 * time.Hour)
	p := Plan{Policy: Policy{HourStart: start, DayStart: start}, HourThrough: start, DayThrough: start}
	targets, h, d := p.Advance(at)
	require.Len(t, targets, 26)
	require.Equal(t, boundary.Add(-3*time.Hour), targets[0].Start)
	require.Equal(t, boundary.Add(-2*24*time.Hour), targets[24].Start)
	require.Equal(t, start.Add(21*time.Hour), h)
	require.Equal(t, start, d)
	for range 3 {
		p.HourThrough, p.DayThrough = h, d
		targets, h, d = p.Backfill(at)
		require.LessOrEqual(t, len(targets), 26)
	}
	require.Equal(t, boundary, h)
	require.Equal(t, boundary, d)
	p.HourThrough, p.DayThrough = h, d
	targets, _, _ = p.Advance(at.Add(time.Hour))
	require.Len(t, targets, 3)
	p.HourStart = boundary.Add(3 * time.Hour)
	targets, _, _ = p.Advance(at.Add(time.Hour))
	require.Empty(t, targets)
}

func TestRosterRules(t *testing.T) {
	ids := make([]uuid.UUID, 2001)
	for i := range ids {
		ids[i] = idgen.New()
	}
	SortIDs(ids)
	bytes := PackIDs(ids)
	require.Len(t, bytes, 2001*16)
	page, err := UnpackIDs(bytes[:16000])
	require.NoError(t, err)
	require.Equal(t, ids[:1000], page)
	for _, bad := range [][]byte{bytes, bytes[:5], make([]byte, 16), append(slices.Clone(bytes[:16]),
		bytes[:16]...)} {
		_, err = UnpackIDs(bad)
		require.ErrorIs(t, err, ErrIntegrity)
	}
	slices.Reverse(ids)
	r, err := NewRoster(ids, 4002, 2)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(bytes), r.Digest)
	require.Equal(t, 3, r.Pages())
	empty, err := NewRoster(nil, 0, 1)
	require.NoError(t, err)
	require.Zero(t, empty.Pages())
	ids[0] = ids[1]
	_, err = NewRoster(ids, 2001, 1)
	require.ErrorIs(t, err, ErrIntegrity)
	_, err = NewRoster(ids, 2000, 1)
	require.ErrorIs(t, err, ErrIntegrity)
}

type fixture struct {
	Repository
	Coordinator
	Windows
	Writes
	Staging
	clock                            *clock.Fake
	q                                *query.Service
	access                           grant.Service
	w                                Window
	proof                            coverage.Snapshot
	device                           query.Device
	batch                            Batch
	metrics                          []analytics.Metric
	denied, limited, overlap, broken bool
	rows                             []Row
	frames                           []Frame
	rejected                         error
	observed, reason                 string
	written, published               bool
}

func build(t *testing.T) *fixture {
	t.Helper()
	start := time.Date(2026, 2, 1, 5, 0, 0, 0, time.UTC)
	f := &fixture{clock: clock.NewFake(start.Add(2 * time.Hour))}
	f.device = query.Device{Target: query.Target{DeviceID: idgen.New(), ProductID: idgen.New()}}
	g := grant.Snapshot{
		ID: idgen.New(), TenantID: idgen.New(), Type: principal.TypeUser, Version: 1,
		Permissions: []string{grant.Property}, UV: 1, PV: 2, Epochs: grant.Epochs{
			Tenant: 1, Principal: 1,
			Grant: 1,
		},
		Scope: query.Scope{RequireCurrent: true, DataScope: principal.ScopeAll, OrgTreeVersion: 2},
	}
	f.w = Window{
		ID: idgen.New(), GenerationID: idgen.New(),
		Target: Target{Granularity: "hour", Start: start, FireAt: start.Add(time.Hour)},
		Plan: Plan{Policy: Policy{
			ID: idgen.New(), ProductID: f.device.ProductID, Paths: []string{"p"}, Revision: 1, Enabled: true,
			State: Active,
		}, Grant: g, ProductKey: "key"},
	}
	f.proof = coverage.Snapshot{CompleteFrom: start, Revision: 1, Epoch: idgen.New(), Databases: []route.Database{
		{Name: "d30", KeepDays: 30}, {Name: "d90", KeepDays: 90},
	}}
	v := query.NewVisibility(f, time.Second, f.clock)
	t.Cleanup(v.Close)
	ex := query.NewExecutor(8, 4, query.NewBreaker(query.BreakerOptions{Clock: f.clock, Failures: 5}), nil)
	t.Cleanup(ex.Close)
	f.q = &query.Service{Visibility: v, Executor: ex, Catalog: f, Routes: f, Clock: f.clock, MaxBytes: 1 << 20}
	f.access = grant.Service{IAM: f, Visibility: v}
	return f
}

func (f *fixture) Check(_ context.Context, g grant.Snapshot) (grant.Snapshot, error) {
	if f.denied {
		return grant.Snapshot{}, biz.ErrPermissionDenied
	}
	current := f.w.Plan.Grant
	if f.limited {
		current.Scope.DataScope = principal.ScopeSelf
	}
	current.ID, current.Type, current.TenantID, current.Permissions = g.ID, g.Type, g.TenantID, g.Permissions
	return current, nil
}

func (f *fixture) Lookup(context.Context, query.Actor, []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	panic("不允许弱读")
}

func (f *fixture) CurrentTargets(context.Context, query.Actor, query.Selection) (query.TargetPage, error) {
	return query.TargetPage{Items: []query.Device{f.device}}, nil
}

func (f *fixture) Directory(context.Context, uuid.UUID, uuid.UUID) (schema.Directory, error) {
	return schema.Directory{"p": {ID: "p", Columns: []schema.Field{{Type: tsl.TypeInt, Name: "c_p"}}}}, nil
}

func (f *fixture) Product(ctx context.Context, t, p uuid.UUID) (string, schema.Directory, error) {
	dir, err := f.Directory(ctx, t, p)
	return "key", dir, err
}

func (f *fixture) Databases(context.Context, uuid.UUID) ([]route.Database, error) {
	return f.proof.Databases, nil
}

func (f *fixture) Coverage(context.Context, coverage.Request) (coverage.Snapshot, error) {
	return f.proof, nil
}
func (f *fixture) ClaimWindow(context.Context, uuid.UUID) (Window, error) { return f.w, nil }
func (f *fixture) CommitBatch(_ context.Context, _ Window, b Batch, _ string, proofs []coverage.Snapshot) error {
	if b.ID != f.batch.ID {
		return ErrIntegrity
	}
	h := ProofDigest(proofs)
	f.w.Proof = h[:]
	f.w.Sealed = true
	return nil
}

func (f *fixture) Manifest(context.Context, Window) (Roster, bool, error) { return Roster{}, true, nil }

func (f *fixture) Publish(context.Context, Window, Roster, []coverage.Snapshot) error {
	f.published = true
	return nil
}
func (f *fixture) Reject(_ context.Context, _ Window, e error) error { f.rejected = e; return nil }
func (f *fixture) Suspend(_ context.Context, _ Plan, reason string) error {
	f.reason = reason
	return nil
}

func (f *fixture) Put(_ context.Context, b Batch, m []analytics.Metric) (Batch, error) {
	f.metrics = m
	f.batch = b
	return b, nil
}
func (f *fixture) Get(context.Context, Batch) ([]analytics.Metric, error) { return f.metrics, nil }
func (f *fixture) ClaimBatch(context.Context, uuid.UUID) (Batch, error)   { return f.batch, nil }
func (f *fixture) Confirm(_ context.Context, _ Batch, err error) error {
	f.written = err == nil
	return nil
}

func (f *fixture) WriteRollup(context.Context, Batch, []schema.Field, []analytics.Metric) error {
	return nil
}

func (f *fixture) RollupRaw(_ context.Context, r query.AggregateRead, _ query.Pending) ([]query.Bucket, error) {
	ts := r.Start.UnixMilli()
	at := ts + 1000
	v := int64(10)
	if r.Database.Name == "d90" {
		if !f.overlap {
			at += 1000
		}
		v = 20
	}
	if f.broken {
		at = ts - 1
	}
	return []query.Bucket{{
		DeviceID: f.device.DeviceID, TS: ts, Count: 1, FirstTS: at, LastTS: at,
		Min: v, Max: v, First: v, Last: v, Sum: float64(v),
	}}, nil
}

func (f *fixture) Samples(_ context.Context, r analytics.SampleRead, _ query.Pending) ([]analytics.Sample, error) {
	if !r.After.TS.IsZero() {
		return nil, nil
	}
	v := int64(10)
	if r.Database.Name == "d90" {
		v = 20
	}
	return []analytics.Sample{{Cursor: query.Cursor{TS: f.w.Start.Add(time.Second)}, Value: v}}, nil
}

func (f *fixture) Capture(context.Context, Request) (CatalogSnapshot, error) {
	return CatalogSnapshot{Frames: f.frames}, nil
}
func (f *fixture) Verify(context.Context, Request, CatalogSnapshot) error { return nil }
func (f *fixture) Published(context.Context, PublishedRead, query.Pending) ([]Row, error) {
	return f.rows, nil
}

func TestComputeAndWriter(t *testing.T) {
	for _, overlap := range []bool{false, true} {
		f := build(t)
		f.overlap = overlap
		ctx := t.Context()
		tenant := f.w.Plan.Grant.TenantID
		c := Compute{
			Internal: func(id uuid.UUID) bool { return id == tenant },
			Access:   f.access, Query: f.q, Proofs: f, Raw: f, Windows: f, Stage: f,
			Observe:  func(_ context.Context, _, r string, _ time.Duration) { f.observed = r },
			Fallback: func(_ context.Context, r string) { f.observed = r },
		}
		work, err := c.Run(ctx, tenant)
		require.NoError(t, err)
		require.True(t, work)
		require.Len(t, f.metrics, 1)
		if overlap {
			require.EqualValues(t, 20, f.metrics[0].Total())
			require.Equal(t, "overlap", f.observed)
		} else {
			require.EqualValues(t, 30, f.metrics[0].Total())
		}
		w := Writer{Internal: c.Internal, Store: f, Stage: f, Products: f, Sink: f}
		_, err = w.Run(ctx, tenant)
		require.NoError(t, err)
		require.True(t, f.written)
		_, err = c.Run(ctx, tenant)
		require.NoError(t, err)
		require.True(t, f.published)
		require.Equal(t, "published", f.observed)
		f.proof.Revision++
		_, err = c.Run(ctx, tenant)
		require.ErrorIs(t, err, biz.ErrIngestPending)
		f.w.Sealed, f.w.Proof, f.broken = false, nil, true
		_, err = c.Run(ctx, tenant)
		require.ErrorIs(t, err, ErrIntegrity)
		require.Equal(t, "invalid", f.observed)
		f.denied = true
		_, err = c.Run(ctx, tenant)
		require.NoError(t, err)
		require.Equal(t, errorx.ReasonPermissionDenied, f.reason)
	}
}

func TestRollupRead(t *testing.T) {
	f := build(t)
	id := f.device.DeviceID
	r := Request{
		Actor: f.w.Plan.Grant.Actor(), ProductID: f.device.ProductID, Devices: []uuid.UUID{id},
		Paths:       []string{"p"},
		Granularity: "hour", Range: query.Range{Start: f.w.Start, End: f.clock.Now()},
	}
	first, second := f.w.GenerationID, idgen.New()
	f.frames = []Frame{
		{
			GenerationID: first, Paths: r.Paths, Start: r.Start, State: "published",
			Members: map[uuid.UUID]bool{id: true},
		},
		{
			GenerationID: second, Paths: r.Paths, Start: r.Start.Add(time.Hour), State: "reading", Stale: true,
			Members: map[uuid.UUID]bool{id: true},
		},
	}
	var metric analytics.Metric
	require.NoError(t, metric.Add(f.frames[1].Start.UnixMilli(), int64(3)))
	f.rows = []Row{
		{Cell{first, id, "p"}, r.Start, tsl.TypeInt, analytics.Metric{}},
		{Cell{second, id, "p"}, f.frames[1].Start, tsl.TypeInt, metric},
	}
	reader := Reader{Query: f.q, Pointers: f, Store: f, Integrity: func(_ context.Context,
		s string,
	) {
		f.observed = s
	}}
	out, err := reader.Read(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, Empty, out[0].Points[0].Quality)
	require.Equal(t, Stale, out[0].Points[1].Quality)
	require.True(t, out[0].Points[1].Recomputing)
	f.frames[1].Stale = false
	f.rows = f.rows[1:]
	out, err = reader.Read(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, Gap, out[0].Points[0].Quality)
	require.Equal(t, OK, out[0].Points[1].Quality)
	require.Equal(t, "missing", f.observed)
	f.rows[0].DeviceID = idgen.New()
	_, err = reader.Read(t.Context(), r)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	f.rows = nil
	f.frames[0].GenerationID = uuid.Nil
	f.frames[0].State = "pending"
	f.frames[1].Members = nil
	out, err = reader.Read(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, Pending, out[0].Points[0].Quality)
	require.Equal(t, NotCovered, out[0].Points[1].Quality)
	f.frames[0].Invalid = true
	_, err = reader.Read(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, "manifest", f.observed)
	r.Start = r.Start.Add(time.Minute)
	require.Error(t, r.Validate(f.clock.Now()))
	r.Start = r.End.Add(-10001 * time.Hour)
	require.ErrorIs(t, r.Validate(f.clock.Now()), biz.ErrQueryPointsExceeded)
	r.Start = r.End.Add(-3651 * 24 * time.Hour)
	require.ErrorIs(t, r.Validate(f.clock.Now()), biz.ErrQueryRangeExceeded)
}
