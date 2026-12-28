package rollup

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// 分别在依赖返回与提交之间模拟撤回；停用后的名单始终为空。
type tenantSwitch struct {
	*fixture
	gate     rollout.Gate
	withdraw string
}

func newSwitch(t *testing.T, withdraw string) *tenantSwitch {
	t.Helper()
	f := &tenantSwitch{fixture: build(t), withdraw: withdraw}
	f.enable(t)
	return f
}

func (f *tenantSwitch) enable(t *testing.T) {
	t.Helper()
	g, err := (rollout.Config{Internal: f.w.Plan.Grant.TenantID.String()}).Compile("prod")
	require.NoError(t, err)
	f.gate = g
}

func (f *tenantSwitch) internal(tenant uuid.UUID) bool { return f.gate.Internal(tenant) }

func (f *tenantSwitch) checkpoint(step string) {
	if f.withdraw == step {
		f.gate = rollout.Gate{}
	}
}

func (f *tenantSwitch) Product(ctx context.Context, tenant, product uuid.UUID) (string, schema.Directory, error) {
	f.checkpoint("product")
	return f.fixture.Product(ctx, tenant, product)
}

type policyFixture struct {
	*tenantSwitch
	saved []Input
}

func (p *policyFixture) ChangePolicy(_ context.Context, in Input) (Policy, error) {
	p.saved = append(p.saved, in)
	return Policy{ID: p.w.Plan.ID, Enabled: in.Enabled}, nil
}

func (p *policyFixture) GetPolicy(context.Context, uuid.UUID, uuid.UUID) (Policy, error) {
	return p.w.Plan.Policy, nil
}

func caller(ctx context.Context, tenant uuid.UUID) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{
		TenantID: tenant.String(), ID: idgen.NewString(), Type: principal.TypeUser, DataScope: principal.ScopeAll,
	})
}

func TestPolicyTenantRollout(t *testing.T) {
	t.Parallel()
	f := &policyFixture{tenantSwitch: newSwitch(t, "")}
	a, b := f.w.Plan.Grant.TenantID, idgen.New()
	ctx := caller(t.Context(), a)
	p := Policies{Access: f.access, Products: f, Store: f}
	create := Change{ProductID: f.w.Plan.ProductID, Paths: []string{"p"}, SetEnabled: true, ReplacePaths: true}
	_, err := p.Change(ctx, uuid.Nil, create)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	p.Internal = f.internal
	_, err = p.Change(caller(ctx, b), uuid.Nil, create)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	require.Empty(t, f.saved)
	_, err = p.Change(ctx, uuid.Nil, create)
	require.NoError(t, err)
	require.Len(t, f.saved, 1)
	require.Equal(t, a, f.saved[0].Grant.TenantID)
	require.Equal(t, "key", f.saved[0].Key)

	enable := Change{ID: f.w.Plan.ID, SetEnabled: true, Enabled: true}
	f.limited = true
	_, err = p.Change(ctx, uuid.Nil, enable)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	f.limited = false
	_, err = p.Change(ctx, uuid.Nil, enable)
	require.NoError(t, err)
	f.withdraw = "product"
	_, err = p.Change(ctx, uuid.Nil, enable)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	require.False(t, f.internal(a))
	for _, c := range []Change{create, enable, {ID: enable.ID, ReplacePaths: true, Paths: []string{"p"}}} {
		_, err = p.Change(ctx, uuid.Nil, c)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
	}
	require.Len(t, f.saved, 2)
	_, err = p.Authorize(ctx, "read", false)
	require.NoError(t, err)
	_, err = p.Change(ctx, uuid.Nil, Change{ID: enable.ID, SetEnabled: true})
	require.NoError(t, err)
	require.Len(t, f.saved, 3)
	require.False(t, f.saved[2].Enabled)
	f.denied = true
	_, err = p.Change(ctx, uuid.Nil, Change{ID: enable.ID, SetEnabled: true})
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
}

type scheduleFixture struct {
	*tenantSwitch
	schedule                           Schedule
	synced, settled, counted, arranged int
}

func (f *scheduleFixture) ClaimSchedule(_ context.Context, _ uuid.UUID, enabled bool) (Schedule, error) {
	if !enabled && f.schedule.DesiredEnabled {
		return Schedule{}, nil
	}
	f.checkpoint("claim")
	return f.schedule, nil
}

func (f *scheduleFixture) Sync(context.Context, Schedule) (Sync, error) {
	f.synced++
	f.checkpoint("sync")
	return Sync{}, nil
}

func (f *scheduleFixture) SettleSchedule(context.Context, Schedule, Sync, error) error {
	f.settled++
	return nil
}

func (f *scheduleFixture) EnablingPlan(context.Context, Schedule) (Plan, error) {
	f.checkpoint("plan")
	return f.w.Plan, nil
}

func (f *scheduleFixture) Counted(context.Context, Plan, int, string) error {
	f.counted++
	f.checkpoint("counted")
	return nil
}

func (f *scheduleFixture) Arrange(context.Context, Schedule) error {
	f.arranged++
	return nil
}

func newSchedule(t *testing.T, withdraw string) (*scheduleFixture, Planner) {
	t.Helper()
	f := &scheduleFixture{tenantSwitch: newSwitch(t, withdraw)}
	f.schedule = Schedule{
		ID: idgen.New(), Revision: 1, DesiredEnabled: true, TenantID: f.w.Plan.Grant.TenantID,
		State: "registering",
	}
	return f, Planner{Store: f, Cron: f, Access: f.access, Clock: f.clock, Internal: f.internal}
}

func TestScheduleRollout(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		stage                       string
		syncs, counts, arrangements int
	}{
		{"claim", 0, 0, 0},
		{"sync", 1, 0, 0},
		{"plan", 1, 0, 0},
		{"counted", 1, 1, 0},
		{"allowed", 1, 1, 1},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			t.Parallel()
			f, planner := newSchedule(t, tc.stage)
			require.NoError(t, planner.Reconcile(t.Context(), f.schedule.TenantID))
			require.Equal(t, tc.syncs, f.synced)
			require.Equal(t, f.synced, f.settled)
			require.Equal(t, tc.counts, f.counted)
			require.Equal(t, tc.arrangements, f.arranged)
		})
	}
}

func TestScheduleRolloutDisableAndIsolation(t *testing.T) {
	t.Parallel()
	f, planner := newSchedule(t, "")
	ctx, tenant := t.Context(), f.schedule.TenantID
	f.schedule.TenantID = idgen.New()
	require.ErrorIs(t, planner.Reconcile(ctx, tenant), biz.ErrPermissionDenied)
	require.Zero(t, f.synced)
	f.schedule.TenantID, f.w.Plan.Grant.TenantID = tenant, idgen.New()
	require.ErrorIs(t, planner.Reconcile(ctx, tenant), biz.ErrPermissionDenied)
	require.Equal(t, 1, f.settled)
	planner.Internal = nil
	require.NoError(t, planner.Reconcile(ctx, tenant))
	require.Equal(t, 1, f.settled)
	f.schedule.DesiredEnabled, f.schedule.State = false, "disabling"
	require.NoError(t, planner.Reconcile(ctx, tenant))
	require.Equal(t, 2, f.synced)
	require.Equal(t, 2, f.settled)
	require.Zero(t, f.arranged)
	require.Zero(t, f.counted)
}

type workFixture struct {
	*tenantSwitch
	windowClaims, batchClaims, writes, confirms int
	writeErr, result                            error
}

func (f *workFixture) ClaimWindow(ctx context.Context, tenant uuid.UUID) (Window, error) {
	f.windowClaims++
	f.checkpoint("window")
	return f.fixture.ClaimWindow(ctx, tenant)
}

func (f *workFixture) Manifest(ctx context.Context, w Window) (Roster, bool, error) {
	f.checkpoint("manifest")
	return f.fixture.Manifest(ctx, w)
}

func (f *workFixture) Put(ctx context.Context, b Batch, m []analytics.Metric) (Batch, error) {
	f.checkpoint("put")
	return f.fixture.Put(ctx, b, m)
}

func (f *workFixture) ClaimBatch(ctx context.Context, tenant uuid.UUID) (Batch, error) {
	f.batchClaims++
	return f.fixture.ClaimBatch(ctx, tenant)
}

func (f *workFixture) WriteRollup(context.Context, Batch, []schema.Field, []analytics.Metric) error {
	f.writes++
	f.checkpoint("write")
	return f.writeErr
}

func (f *workFixture) Confirm(ctx context.Context, b Batch, err error) error {
	f.confirms++
	f.result = err
	return f.fixture.Confirm(ctx, b, err)
}

func newWork(t *testing.T, withdraw string) (*workFixture, Compute, Writer) {
	t.Helper()
	f := &workFixture{tenantSwitch: newSwitch(t, withdraw)}
	c := Compute{Internal: f.internal, Access: f.access, Query: f.q, Proofs: f, Raw: f, Windows: f, Stage: f}
	w := Writer{Internal: f.internal, Store: f, Stage: f, Products: f, Sink: f}
	return f, c, w
}

func TestRolloutPreventsCrossTenantWork(t *testing.T) {
	t.Parallel()
	f, c, w := newWork(t, "")
	ctx, tenant := t.Context(), f.w.Plan.Grant.TenantID
	for _, run := range []func(context.Context, uuid.UUID) (bool, error){
		c.Run, w.Run, Compute{}.Run, Writer{}.Run,
	} {
		for _, id := range []uuid.UUID{uuid.Nil, idgen.New()} {
			done, err := run(ctx, id)
			require.NoError(t, err)
			require.False(t, done)
		}
	}
	require.Zero(t, f.windowClaims)
	require.Zero(t, f.batchClaims)

	f.w.Plan.Grant.TenantID = idgen.New()
	f.batch = Batch{ID: idgen.New(), TenantID: idgen.New()}
	_, err := c.Run(ctx, tenant)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	_, err = w.Run(ctx, tenant)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	require.Zero(t, f.confirms)
	require.Zero(t, f.writes)
	require.NoError(t, f.rejected)
	require.Empty(t, f.reason)
}

func TestRolloutPreservesWindow(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"window", "put", "manifest"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			f, c, w := newWork(t, stage)
			ctx, tenant := t.Context(), f.w.Plan.Grant.TenantID
			if stage == "manifest" {
				_, err := c.Run(ctx, tenant)
				require.NoError(t, err)
				_, err = w.Run(ctx, tenant)
				require.NoError(t, err)
				require.True(t, f.written)
			}
			done, err := c.Run(ctx, tenant)
			require.NoError(t, err)
			require.False(t, done)
			require.False(t, f.published)
			require.Equal(t, stage == "manifest", f.w.Sealed)
			require.Equal(t, stage != "window", len(f.metrics) > 0)
			require.NoError(t, f.rejected)
			require.Empty(t, f.reason)
			claims := f.windowClaims
			done, err = c.Run(ctx, tenant)
			require.NoError(t, err)
			require.False(t, done)
			require.Equal(t, claims, f.windowClaims)
			f.withdraw = ""
			f.enable(t)
			done, err = c.Run(ctx, tenant)
			require.NoError(t, err)
			require.True(t, done)
			require.True(t, f.w.Sealed)
			require.Equal(t, stage == "manifest", f.published)
		})
	}
}

func TestRolloutWriterReconcilesAttemptedBatch(t *testing.T) {
	t.Parallel()
	for _, cause := range []error{nil, biz.ErrUnavailable} {
		f, c, w := newWork(t, "product")
		ctx, tenant := t.Context(), f.w.Plan.Grant.TenantID
		_, err := c.Run(ctx, tenant)
		require.NoError(t, err)
		done, err := w.Run(ctx, tenant)
		require.NoError(t, err)
		require.False(t, done)
		require.Zero(t, f.writes)
		require.Zero(t, f.confirms)
		f.withdraw, f.writeErr = "write", cause
		f.enable(t)
		done, err = w.Run(ctx, tenant)
		require.ErrorIs(t, err, cause)
		require.True(t, done)
		require.False(t, f.internal(tenant))
		require.Equal(t, 1, f.writes)
		require.Equal(t, 1, f.confirms)
		require.ErrorIs(t, f.result, cause)
		require.Equal(t, cause == nil, f.written)
		done, err = w.Run(ctx, tenant)
		require.NoError(t, err)
		require.False(t, done)
		require.Equal(t, 2, f.batchClaims)
		require.Equal(t, 1, f.writes)
	}
}

type staleStage struct{ Staging }

func (staleStage) Get(context.Context, Batch) ([]analytics.Metric, error) {
	return nil, biz.ErrUnavailable
}

type staleProduct struct{}

func (staleProduct) Product(context.Context, uuid.UUID, uuid.UUID) (string, schema.Directory, error) {
	return "", nil, biz.ErrUnavailable
}

func TestRollupWriterRejectsInvalidBatchBeforeWrite(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		invalidate func(*workFixture, *Writer)
		want       error
	}{
		{"scope", func(f *workFixture, _ *Writer) { f.batch.GenerationID = uuid.Nil }, ErrIntegrity},
		{"path", func(f *workFixture, _ *Writer) { f.batch.Paths = []string{"missing"} }, ErrIntegrity},
		{"metrics", func(f *workFixture, _ *Writer) { f.metrics = nil }, ErrIntegrity},
		{"unavailable", func(_ *workFixture, w *Writer) { w.Stage = staleStage{} }, biz.ErrUnavailable},
		{"directory", func(_ *workFixture, w *Writer) { w.Products = staleProduct{} }, biz.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f, c, w := newWork(t, "")
			ctx, tenant := t.Context(), f.w.Plan.Grant.TenantID
			done, err := w.Run(ctx, tenant)
			require.NoError(t, err)
			require.False(t, done)
			_, err = c.Run(ctx, tenant)
			require.NoError(t, err)
			tc.invalidate(f, &w)
			done, err = w.Run(ctx, tenant)
			require.True(t, done)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, 1, f.confirms)
			require.Zero(t, f.writes)
			require.ErrorIs(t, f.result, tc.want)
			require.False(t, f.written)
		})
	}
}
