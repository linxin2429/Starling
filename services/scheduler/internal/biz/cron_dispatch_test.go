package biz

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type cronProbe struct {
	*calendarMock
	bus                           *dispatchProbe
	expired                       []EndedRef
	inspectionTenant              uuid.UUID
	inspection                    InspectionProgress
	report                        InspectionReport
	published                     map[FiredResult]int
	decisions                     map[string]int
	count, checks, scans, samples int
	installs                      int
	inspectionFailed              bool
	orphans                       int64
	failure                       string
}

func newCronWorkerTest(t *testing.T) (*CronWorker, *cronProbe) {
	t.Helper()
	c, m, req := newControl(t)
	_, err := c.Change(t.Context(), req)
	require.NoError(t, err)
	f := &cronProbe{
		calendarMock: m, bus: &dispatchProbe{c: m.clk},
		// 巡检与调度并行，不能从 SaveCron 正在替换的计划读取租户。
		inspectionTenant: req.TenantID,
		published:        make(map[FiredResult]int), decisions: make(map[string]int),
	}
	c.cron.Repo, c.cron.Audit, c.cron.Metrics = f, f, f
	w := NewCronWorker(c, CronWorkerOptions{
		Once: f, Scan: f, Maintenance: f, Publisher: f.bus, Metrics: f, Tracer: noop.NewTracerProvider().Tracer("scheduler"),
		PublishTimeout: time.Second, BatchSize: 32, Batches: 2, PlatformTenant: idgen.New(), SystemRevision: 1,
	})
	return w, f
}

func (f *cronProbe) fail(step string) error {
	if f.failure == step {
		return errors.New(step)
	}
	return nil
}

func (f *cronProbe) Run(ctx context.Context, _ int, _ Lease) ShardStats {
	<-ctx.Done()
	return ShardStats{Fired: 10}
}

func (f *cronProbe) Candidates(_ context.Context, _ int, cutoff time.Time, _ Cursor, _ int) ([]CronCandidate, error) {
	f.scans++
	if err := f.fail("scan"); err != nil {
		return nil, err
	}
	p := f.plan
	if p == nil {
		return nil, nil
	}
	wake := p.NextAt
	if p.Pending != nil {
		wake = &p.Pending.RetryAt
	}
	if wake == nil || wake.After(cutoff) {
		return nil, nil
	}
	return []CronCandidate{{ID: p.CursorID, TenantID: p.TenantID, ScheduleID: p.ID, WakeAt: *wake}}, nil
}

func (f *cronProbe) ReadCandidates(context.Context, uuid.UUID, []uuid.UUID) ([]*CronSchedule, error) {
	return []*CronSchedule{f.plan}, f.fail("preview")
}

func (f *cronProbe) LockCron(ctx context.Context, key CronKey) (*CronSchedule, error) {
	if key.System {
		f.installs++
		return nil, f.fail("install")
	}
	return f.calendarMock.LockCron(ctx, key)
}

func (f *cronProbe) LockCandidates(context.Context, uuid.UUID, []uuid.UUID) ([]*CronSchedule, time.Time, error) {
	if f.failure == "busy" {
		return nil, time.Time{}, nil
	}
	if f.failure == "ack" && f.plan.Pending != nil && len(f.bus.sent) > 1 {
		return nil, time.Time{}, errors.New("ack")
	}
	return []*CronSchedule{f.plan}, f.clk.Now(), f.fail("lock")
}

func (f *cronProbe) SaveCron(ctx context.Context, ws []*CronWrite, limit int64) error {
	if err := f.fail("save"); err != nil {
		return err
	}
	return f.calendarMock.SaveCron(ctx, ws, limit)
}
func (f *cronProbe) CronDecision(_ string, _ Policy, result string) { f.decisions[result]++ }
func (f *cronProbe) CronPublish(_ context.Context, _ string, outcome FiredResult, _ time.Duration) {
	f.published[outcome]++
}
func (f *cronProbe) CronPublishDuration(context.Context, time.Duration) { f.count++ }
func (f *cronProbe) CronSample(int, CronSample)                         { f.samples++ }
func (f *cronProbe) CronOrphans(_ int, n int64)                         { f.orphans = n }
func (f *cronProbe) CronInspectionFailed(_ int, failed bool)            { f.inspectionFailed = failed }

func (f *cronProbe) ExpiredRequests(context.Context, int, time.Time, int) ([]EndedRef, error) {
	return f.expired, f.fail("expired")
}

func (f *cronProbe) Sample(context.Context, int, time.Time) (CronSample, error) {
	return CronSample{Pending: 1}, f.fail("sample")
}

func (f *cronProbe) PurgeRequests(_ context.Context, _ uuid.UUID, ids []uuid.UUID, _ time.Time) (int64, error) {
	return int64(len(ids)), f.fail("purge")
}

func (f *cronProbe) Progress(context.Context, uuid.UUID, int) (InspectionProgress, error) {
	return f.inspection, f.fail("progress")
}

func (f *cronProbe) Advance(_ context.Context, _ uuid.UUID, r InspectionReport) (bool, error) {
	f.inspection = InspectionProgress{CheckedUntil: r.Until, Orphans: r.Orphans, Revision: r.Revision}
	return true, f.fail("advance")
}

func (f *cronProbe) Inspection(_ context.Context, r InspectionReport) error {
	f.report = r
	return f.fail("audit")
}

func (f *cronProbe) Enumerate(_ context.Context, p InspectionPage) ([]InspectionKey, error) {
	if p.After.ID != uuid.Nil {
		return nil, nil
	}
	if p.Table == CheckOccurrences {
		out := make([]InspectionKey, p.Limit)
		for i := range out {
			out[i] = InspectionKey{ID: idgen.New(), TenantID: f.inspectionTenant}
		}
		return out, f.fail("enumerate")
	}
	return []InspectionKey{{ID: idgen.New(), TenantID: f.inspectionTenant}}, nil
}

func (f *cronProbe) Invalid(_ context.Context, _ uuid.UUID, p InspectionPage, _ []InspectionKey) (int64, error) {
	f.checks++
	if p.Table == CheckCapacity {
		return 1, nil
	}
	return 0, f.fail("invalid")
}

func (f *cronProbe) sweep() *cronRound {
	return &cronRound{shard: f.plan.Shard(), lease: f.bus, cutoff: f.clk.Now(), counts: map[uuid.UUID]int{}}
}

func TestCronDispatchFaults(t *testing.T) {
	w, f := newCronWorkerTest(t)
	ctx := t.Context()
	for _, stage := range []string{"preview", "lock", "save", "busy"} {
		f.failure = stage
		round := f.sweep()
		require.NoError(t, w.round(ctx, round))
		require.False(t, round.progress)
		require.Zero(t, round.counts[f.plan.TenantID])
		require.Equal(t, stage != "busy", round.failed)
		require.Empty(t, f.bus.sent)
		require.Nil(t, f.plan.Pending)
	}
	f.failure = ""
	f.bus.broken = "lease"
	require.Error(t, w.round(ctx, f.sweep()))
	require.Empty(t, f.bus.sent)
	require.Equal(t, 1, f.decisions["pending"])
	snap := f.plan.Pending
	require.NotNil(t, snap)
	f.bus.broken = "length"
	require.Error(t, w.round(ctx, f.sweep()))
	require.Equal(t, snap, f.plan.Pending)
	f.bus.broken = "full"
	require.Error(t, w.round(ctx, f.sweep()))
	require.Equal(t, 1, f.plan.Pending.Attempts)
	require.Equal(t, 1, f.published[FireFailed])
	require.Equal(t, snap.ID, f.plan.Pending.ID)
	f.clk.Advance(time.Second)
	f.bus.broken = ""
	f.failure = "ack"
	r := f.sweep()
	require.NoError(t, w.round(ctx, r))
	require.True(t, r.failed)
	require.Equal(t, snap.ID, f.plan.Pending.ID)
	f.failure = ""
	require.NoError(t, w.round(ctx, f.sweep()))
	require.Nil(t, f.plan.Pending)
	require.EqualValues(t, 1, f.plan.SettledSeq)
	require.Equal(t, 2, f.published[FireDuplicate])
	require.Equal(t, []uuid.UUID{snap.ID, snap.ID, snap.ID}, f.bus.sent)
}

type mixedLocks struct {
	*cronProbe
	plans map[uuid.UUID]*CronSchedule
	busy  map[uuid.UUID]bool
}

func (f *mixedLocks) ReadCandidates(_ context.Context, _ uuid.UUID, ids []uuid.UUID) ([]*CronSchedule, error) {
	plans := make([]*CronSchedule, 0, len(ids))
	for _, id := range ids {
		plans = append(plans, f.plans[id])
	}
	return plans, nil
}

func (f *mixedLocks) LockCandidates(_ context.Context, _ uuid.UUID, ids []uuid.UUID) (
	[]*CronSchedule, time.Time, error,
) {
	var plans []*CronSchedule
	for _, id := range ids {
		if !f.busy[id] {
			plans = append(plans, f.plans[id])
		}
	}
	// 模拟游标主键与平台池的唤醒顺序相反。
	slices.Reverse(plans)
	return plans, f.clk.Now(), nil
}

func TestCronTenantLimitCountsWork(t *testing.T) {
	w, f := newCronWorkerTest(t)
	repo := &mixedLocks{cronProbe: f, plans: make(map[uuid.UUID]*CronSchedule), busy: make(map[uuid.UUID]bool)}
	w.cron.Repo = repo
	r := f.sweep()
	var rows []CronCandidate
	var want []uuid.UUID
	for len(rows) < 45 {
		p := *f.plan
		p.ID, p.CursorID = idgen.New(), idgen.New()
		p.Name = p.ID.String()
		if p.Shard() != r.shard {
			continue
		}
		repo.plans[p.ID] = &p
		rows = append(rows, CronCandidate{ID: p.CursorID, TenantID: p.TenantID, ScheduleID: p.ID, WakeAt: r.cutoff})
		switch {
		case len(rows) <= 13:
			repo.busy[p.ID] = true
		case len(rows) == 14:
			p.NextAt = new(r.cutoff.Add(time.Hour))
		default:
			if len(rows) == 15 {
				p.Pending = &Snapshot{ID: idgen.New(), RetryAt: r.cutoff}
			}
			want = append(want, p.ID)
		}
	}
	pending, err := w.preparePage(t.Context(), r, rows)
	require.NoError(t, err)
	got := make([]uuid.UUID, 0, len(pending))
	for _, p := range pending {
		got = append(got, p.ID)
	}
	require.ElementsMatch(t, want[:cronTenantLimit], got)
	require.Equal(t, cronTenantLimit, r.counts[f.plan.TenantID])
	require.True(t, r.backlog)
	require.Equal(t, cronTenantLimit-1, f.decisions["pending"])
	next, err := w.preparePage(t.Context(), r, rows[40:])
	require.NoError(t, err)
	require.Empty(t, next)
}

func TestCronDispatchRecheck(t *testing.T) {
	w, f := newCronWorkerTest(t)
	r := f.sweep()
	now := f.clk.Now()
	w.opts.Clock = clock.NewFake(now.Add(-time.Minute))
	batch := w.stage(r, []*CronSchedule{f.plan}, nil, w.now(), cronTenantLimit)
	require.Empty(t, batch)
	w.opts.Clock = f.clk
	f.plan.Expression = "broken"
	require.NoError(t, w.round(t.Context(), f.sweep()))
	require.Equal(t, Blocked, f.plan.State)
	require.Equal(t, 1, f.decisions["blocked"])
	key := f.plan.CronKey
	require.True(t, key.Shard() >= 0 && key.Shard() < 16)
	first, other := idgen.New(), idgen.New()
	keys := make([]CronCandidate, 106)
	for i := range keys {
		keys[i] = CronCandidate{TenantID: first, ScheduleID: idgen.New()}
	}
	for i := 100; i < 106; i++ {
		keys[i].TenantID = other
	}
	groups := r.groups(keys[:100])
	require.Len(t, groups[first], 100)
	require.Zero(t, r.counts[first])
	r.counts[first] = cronTenantLimit
	groups = r.groups(keys[100:])
	require.Len(t, groups[other], 6)
	require.EqualValues(t, 106, r.scanned)
	require.Empty(t, r.groups(keys[:1]))
	require.True(t, r.backlog)
}

func TestCronClockJumpBeforeDecision(t *testing.T) {
	ctx := t.Context()
	w, f := newCronWorkerTest(t)
	next := f.clk.Now().Add(time.Hour)
	f.plan.Expression, f.plan.StartAt, f.plan.NextAt = "0 * * * *", &next, &next
	f.clk.Advance(2 * time.Minute)
	w.opts.Clock = clock.NewFake(f.clk.Now().Add(time.Hour))
	r := f.sweep()
	r.cutoff = w.now()
	err := w.round(ctx, r)
	require.Zero(t, f.plan.LastSeq)
	require.Zero(t, f.plan.SettledSeq)
	require.Equal(t, next, *f.plan.NextAt)
	require.Empty(t, f.bus.sent)
	require.ErrorIs(t, err, ErrClockSkew)
	// 临界偏差虽仍允许服务，也不能早于主库的整点作决定。
	f.clk.Advance(58*time.Minute - time.Second)
	w.opts.Clock = clock.NewFake(next)
	r = f.sweep()
	r.cutoff = w.now()
	require.NoError(t, w.round(ctx, r))
	require.Zero(t, f.plan.LastSeq)
	require.Empty(t, f.bus.sent)
	w.opts.Clock = f.clk
	f.clk.Advance(time.Second)
	for range 2 {
		require.NoError(t, w.round(ctx, f.sweep()))
	}
	require.Len(t, f.bus.sent, 1)
	require.EqualValues(t, 1, f.plan.SettledSeq)
	require.Equal(t, next.Add(time.Hour), *f.plan.NextAt)
	require.Zero(t, f.decisions[string(Skipped)])
}

func TestCronClockJumpBeforeAck(t *testing.T) {
	w, f := newCronWorkerTest(t)
	ctx := t.Context()
	r := f.sweep()
	pending, err := w.prepareBatch(ctx, r, f.plan.TenantID, []uuid.UUID{f.plan.ID})
	require.NoError(t, err)
	require.Len(t, pending, 1)
	id := f.plan.Pending.ID
	w.opts.Clock = clock.NewFake(f.clk.Now().Add(-MaxClockSkew - time.Microsecond))
	require.ErrorIs(t, w.deliver(ctx, r, pending), ErrClockSkew)
	require.Empty(t, r.retries)
	require.Zero(t, f.plan.SettledSeq)
	require.Equal(t, id, f.plan.Pending.ID)
	w.opts.Clock = f.clk
	require.NoError(t, w.round(ctx, f.sweep()))
	require.Nil(t, f.plan.Pending)
	require.EqualValues(t, 1, f.plan.SettledSeq)
	require.Equal(t, []uuid.UUID{id, id}, f.bus.sent)
}

func TestCronInspectionDuringSave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, f := newCronWorkerTest(t)
		next := *f.plan
		var saveErr error
		go func() {
			saveErr = f.SaveCron(t.Context(), []*CronWrite{{Plan: &next}}, 1)
		}()
		for _, table := range []InspectionTable{CheckSchedules, CheckOccurrences} {
			rows, err := f.Enumerate(t.Context(), InspectionPage{Table: table, Limit: 1})
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, next.TenantID, rows[0].TenantID)
		}
		synctest.Wait()
		require.NoError(t, saveErr)
	})
}

func TestCronInspectionFencing(t *testing.T) {
	w, f := newCronWorkerTest(t)
	ctx := t.Context()
	old := InspectionProgress{Revision: 10000, CheckedUntil: f.clk.Now().Add(-24 * time.Hour)}
	f.inspection = old
	f.bus.broken = "lease"
	require.EqualError(t, w.inspect(ctx, 7, f.bus), "lease")
	require.Equal(t, 1, f.bus.checks)
	for range 2 {
		require.ErrorContains(t, w.inspect(ctx, 7, leaseMock(6)), "代次")
		require.Equal(t, old, f.inspection)
		require.Zero(t, f.checks)
		require.Empty(t, f.report)
		f.clk.Advance(24 * time.Hour)
	}
	require.NoError(t, w.inspect(ctx, 7, leaseMock(10000)))
	require.Equal(t, old.CheckedUntil.Add(-time.Hour), f.report.From)
	require.Equal(t, f.clk.Now(), f.inspection.CheckedUntil)
	require.Equal(t, 4, f.checks)
	require.NoError(t, w.inspect(ctx, 7, leaseMock(10001)))
	require.Equal(t, 4, f.checks)
}

func TestCronInspectionIndependentOfSystemRegistration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, f := newCronWorkerTest(t)
		w.run.SystemChecks = true
		f.failure = "install"
		shard := fixedCalendar("rule", 0, w.run.PlatformTenant, f.clk.Now()).Shard()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go w.maintain(ctx, shard, leaseMock(1))
		synctest.Wait()
		require.Equal(t, 1, f.installs)
		require.Equal(t, f.clk.Now(), f.report.Until)
		require.Positive(t, f.report.Checked)
		checked := f.checks
		f.clk.Advance(time.Minute)
		synctest.Wait()
		require.Equal(t, 2, f.installs)
		require.Equal(t, checked, f.checks)
		f.clk.Advance(24 * time.Hour)
		synctest.Wait()
		require.Equal(t, f.clk.Now(), f.report.Until)
		require.Equal(t, 2*checked, f.checks)
		cancel()
		synctest.Wait()
	})
}

func TestCronInspectionRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, f := newCronWorkerTest(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		f.inspection = InspectionProgress{Revision: 10000, CheckedUntil: f.clk.Now().Add(-time.Hour)}
		go w.inspections(ctx, 7, leaseMock(6))
		synctest.Wait()
		require.True(t, f.inspectionFailed)
		require.Zero(t, f.checks)
		cancel()
		synctest.Wait()
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		f.clk.Advance(24 * time.Hour)
		f.failure = "progress"
		go w.inspections(ctx, 7, leaseMock(10000))
		synctest.Wait()
		require.True(t, f.inspectionFailed)
		f.failure = ""
		f.clk.Advance(time.Minute)
		synctest.Wait()
		require.False(t, f.inspectionFailed)
		require.Equal(t, f.clk.Now(), f.inspection.CheckedUntil)
		stop()
		synctest.Wait()
	})
}

func TestCronMaintenance(t *testing.T) {
	ctx := t.Context()
	w, f := newCronWorkerTest(t)
	f.expired = []EndedRef{{ID: idgen.New(), TenantID: f.plan.TenantID}}
	n, err := w.purge(ctx, 1, f.clk.Now())
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	for _, failure := range []string{"expired", "purge"} {
		f.failure = failure
		_, err = w.purge(ctx, 1, f.clk.Now())
		require.Error(t, err)
	}
	f.failure = "sample"
	require.Error(t, w.sample(ctx, 2, f.clk.Now()))
	f.failure = ""
	require.NoError(t, w.inspect(ctx, 0, leaseMock(2)))
	require.Equal(t, 5, f.checks)
	require.EqualValues(t, 504, f.report.Checked)
	require.EqualValues(t, 1, f.report.Orphans)
	require.EqualValues(t, 1, f.orphans)
	require.NoError(t, w.inspect(ctx, 0, leaseMock(3)))
	require.Equal(t, 5, f.checks)
	prev := f.inspection
	f.clk.Advance(48 * time.Hour)
	require.NoError(t, w.inspect(ctx, 7, leaseMock(3)))
	require.Equal(t, 9, f.checks)
	require.Equal(t, prev.CheckedUntil.Add(-time.Hour), f.report.From)
	require.Zero(t, f.orphans)
	for i, failure := range []string{"progress", "enumerate", "invalid", "advance", "audit"} {
		f.failure = failure
		f.clk.Advance(24 * time.Hour)
		require.Error(t, w.inspect(ctx, 7, leaseMock(i+4)))
		if slices.Contains([]string{"invalid", "enumerate"}, failure) {
			require.True(t, f.report.Incomplete)
		}
	}
	require.Error(t, w.inspect(ctx, 0, leaseMock(-1)))
	f.failure = ""
	f.bus.broken = "lease"
	f.inspection = InspectionProgress{}
	f.clk.Advance(24 * time.Hour)
	require.Error(t, w.inspect(ctx, 0, f.bus))
}

func TestCronWorkerLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, f := newCronWorkerTest(t)
		f.expired = []EndedRef{{ID: idgen.New(), TenantID: f.plan.TenantID}}
		f.failure = "scan"
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan ShardStats, 1)
		go func() { done <- w.Run(ctx, f.plan.Shard(), leaseMock(3)) }()
		synctest.Wait()
		require.Equal(t, 1, f.scans)
		require.Equal(t, 1, f.samples)
		f.failure = "busy"
		f.clk.Advance(time.Second)
		synctest.Wait()
		require.Empty(t, f.bus.sent)
		f.failure = ""
		f.clk.Advance(time.Second)
		synctest.Wait()
		require.Len(t, f.bus.sent, 1)
		f.clk.Advance(time.Minute)
		synctest.Wait()
		require.Equal(t, 2, f.samples)
		cancel()
		synctest.Wait()
		stats := <-done
		require.EqualValues(t, 10, stats.Fired)
		require.EqualValues(t, 2, stats.RequestsPurged)
		require.EqualValues(t, 2, stats.CronScanned)
	})
}

func TestSystemChecksDeployment(t *testing.T) {
	w, f := newCronWorkerTest(t)
	f.plan = nil
	tenant := w.run.PlatformTenant
	req := fixedCalendar("data", 10, tenant, f.clk.Now())
	require.NoError(t, w.ensureSystem(t.Context(), req.Shard()))
	require.Nil(t, f.plan)
	// 测试仓储只有一个槽位，直接核对固定版本的重复登记和升版。
	for range 2 {
		_, err := w.change(t.Context(), &req)
		require.NoError(t, err)
	}
	require.True(t, f.plan.System)
	require.Equal(t, Active, f.plan.State)
	require.False(t, f.plan.Held())
	req.Revision, req.Disable = 2, true
	_, err := w.change(t.Context(), &req)
	require.NoError(t, err)
	require.Equal(t, Disabled, f.plan.State)
	req.Revision, req.Disable = 3, false
	_, err = w.change(t.Context(), &req)
	require.NoError(t, err)
	require.Equal(t, Active, f.plan.State)
	require.EqualValues(t, 3, f.plan.Revision)
}

func TestIndependentTenantBackoff(t *testing.T) {
	_, f := newCronWorkerTest(t)
	retry, ok := idgen.New(), idgen.New()
	r := f.sweep()
	r.fail(retry, "reconcile", r.cutoff)
	keys := []CronCandidate{{TenantID: retry, ScheduleID: idgen.New()}, {TenantID: ok, ScheduleID: idgen.New()}}
	groups := r.groups(keys)
	require.Empty(t, groups[retry])
	require.Len(t, groups[ok], 1)
	r.cutoff = r.cutoff.Add(time.Second)
	require.Len(t, r.groups(keys)[retry], 1)
}
