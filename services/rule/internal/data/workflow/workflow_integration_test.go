//go:build integration

package workflow

import (
	"context"
	"crypto/rand"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/data/tenantlist"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

func uid() string { return idgen.New().String() }

func allowWork(context.Context, string) (func(context.Context) error, error) {
	return func(context.Context) error { return nil }, nil
}

type testCatalog struct {
	checkSelection func(wf.Selection)
	authorize      func(wf.Dispatch) error
	history        map[string]wf.Binding
	b              wf.Binding
	reject         error
	now            time.Time
	diagnosed      int
	diagnoseErr    error
}

func (c *testCatalog) Select(_ context.Context, q wf.Selection) ([]wf.Binding, error) {
	if c.checkSelection != nil {
		c.checkSelection(q)
	}
	if b, ok := c.history[q.VersionID]; ok {
		return []wf.Binding{b}, nil
	}
	return []wf.Binding{c.b}, nil
}

func (c *testCatalog) Lock(context.Context, string, []wf.Binding) error { return c.reject }
func (c *testCatalog) Toggle(context.Context, wf.Dispatch, bool) (wf.Result, error) {
	return wf.Result{Revision: 1, Status: wf.Succeeded, CompletedAt: c.now}, c.reject
}

func (c *testCatalog) Authorize(_ context.Context, d wf.Dispatch) (time.Time, error) {
	if c.authorize != nil {
		return c.now.Add(time.Second), c.authorize(d)
	}
	return c.now.Add(time.Hour), c.reject
}

func (c *testCatalog) Diagnose(context.Context, wf.ExecutionView) error {
	c.diagnosed++
	return c.diagnoseErr
}

func integrationStore(t *testing.T) (*Store, *clock.Fake) {
	t.Helper()
	return integrationStoreWithDB(t, testkit.Open(t))
}

func integrationStoreWithDB(t *testing.T, dbs *testkit.DB) (*Store, *clock.Fake) {
	t.Helper()
	clk := clock.NewFake(clock.Real().Now().UTC().Truncate(time.Millisecond))
	raw := make([]byte, 32)
	_, err := rand.Read(raw)
	require.NoError(t, err)
	keyring, err := crypto.NewKeyring(1, map[uint32][]byte{1: raw})
	require.NoError(t, err)
	keys, err := dekstore.New("rule", dbs.DEK, dbs.Platform, clk, idgen.V7{})
	require.NoError(t, err)
	env, err := crypto.NewEnvelope(crypto.NewLocalKMS(keyring), keys, clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "rule", Clock: clk})
	rec, err := audit.NewRecorder("rule", writer, audit.WithClock(clk))
	require.NoError(t, err)
	sources, err := tenantlist.New(dbs.App, dbs.Platform, rec, uid())
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		require.NoError(t, sources.Close(ctx))
	})
	s := NewStore(Options{
		DB: dbs.App, WorkTenants: &sources.Workflow, ArchiveTenants: &sources.Archive,
		Env: env, Clock: clk, Writer: writer, Audit: rec, ReplayPolicy: 1, WorkGuard: allowWork,
	})
	s.Tasks, err = lro.NewStore("rule_task", writer, lro.StoreOptions{
		Service: "rule", Clock: clk,
		OnTerminal: s.RecomputeTerminal,
	})
	require.NoError(t, err)
	return s, clk
}

type rig struct {
	db     *Store
	clk    *clock.Fake
	cat    *testCatalog
	engine *wf.Engine
	tenant string
}

func TestWorkflowIntegration(t *testing.T) {
	s, clk := integrationStore(t)
	for _, tt := range []struct {
		name string
		run  func(*testing.T, *rig)
	}{
		{"manual", manualRun},
		{"workGuardRetry", workGuardRetry},
		{"notifyReceiptFlow", notifyReceiptFlow},
		{"commandOrderingFlow", commandOrderingFlow},
		{"nestedFlow", nestedFlow},
		{"parallelFlow", parallelFlow},
		{"platformFlow", platformFlow},
		{"quotaSignals", quotaSignalFlow},
		{"scriptFailureFlow", scriptFailureFlow},
		{"revokeFlow", revokeFlow},
		{"manifestFlow", manifestFlow},
		{"sharedRawFlow", sharedRawFlow},
		{"reviewCancel", reviewCancel},
		{"productWaits", productWaits},
		{"cancelWaitPages", cancelWaitPages},
		{"waitCutover", waitCutover},
		{"waitAcrossCutover", waitAcrossCutover},
		{"reviewTransfer", reviewTransfer},
		{"receiptRace", receiptRace},
		{"commandFlow", commandFlow},
		{"goldenFlow", goldenFlow},
		{"rollbackFlow", rollbackFlow},
		{"alarmFlow", alarmFlow},
		{"cronFlow", cronFlow},
		{"aggregateFlow", aggregateFlow},
		{"stateFlow", stateFlow},
		{"history", historyFlow},
		{"historySink", historySinkFlow},
		{"archive", archiveFlow},
		{"archive_conflict", archiveConflict},
		{"notify", notifyFlow},
		{"sink", sinkFlow},
		{"delay", delayFlow},
	} {
		t.Run(tt.name, func(t *testing.T) {
			x := newRig(t, s, clk)
			tt.run(t, x)
		})
	}
}

func workGuardRetry(t *testing.T, x *rig) {
	t.Helper()
	opts := x.db.Options
	loads, locks, claims := 0, 0, 0
	opts.WorkGuard = func(ctx context.Context, tenant string) (func(context.Context) error, error) {
		loads++
		require.Equal(t, x.tenant, tenant)
		_, inTx := opts.DB.Tx(ctx)
		require.False(t, inTx)
		return func(inner context.Context) error {
			locks++
			if _, ok := opts.DB.Tx(inner); !ok || locks > 1 {
				return wf.Conflict()
			}
			return nil
		}, nil
	}
	// 首次领取在事务内遇到序列化冲突。重试时目录已换代，不能再进入领取闭包。
	err := NewStore(opts).claimTransaction(t.Context(), x.tenant, func(_ context.Context, tx *gorm.DB) error {
		claims++
		return tx.Exec(`DO $$ BEGIN RAISE serialization_failure; END $$`).Error
	})
	require.ErrorIs(t, err, wf.Conflict())
	require.Equal(t, 1, loads)
	require.Equal(t, 2, locks)
	require.Equal(t, 1, claims)
}

func newRig(t *testing.T, s *Store, clk *clock.Fake) *rig {
	t.Helper()
	now := s.now()
	cat := &testCatalog{now: now, b: wf.Binding{
		TenantID: uid(), RuleID: uid(), ReleaseID: uid(), BindingID: uid(), VersionID: uid(), StateEpoch: uid(),
		BindingRevision: 1, CatalogGeneration: 1, ScopeRevision: 1, ValidFrom: now.Add(-time.Hour),
		Grant: wf.Grant{
			ID: uid(), AuthorizerID: uid(), PrincipalType: "USER", TenantEpoch: 1,
			PrincipalEpoch: 1, GrantEpoch: 1, OrgTreeVersion: 1,
		}, Diagnostic: true,
	}}
	tenant := cat.b.TenantID
	e := wf.New(wf.Dependencies{
		Internal: func(string) bool { return true },
		External: func(string) bool { return true }, Store: s, Clock: clk, Catalog: cat,
	})
	x := &rig{s, clk, cat, e, tenant}
	require.NoError(t, s.transaction(t.Context(), tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Exec(`INSERT INTO rule_catalog(id,tenant_id,generation,scope_seq,scope_ready,covered_before,
        last_cutover,
    lease_owner,lease_until,fence,created_at,updated_at,created_by,updated_by)
    VALUES (?,?,1,1,true,?,?,'',?,1,?,?,'system:rule','system:rule')`, uid(), tenant, now, now, now, now, now).Error
	}))
	return x
}

func (x *rig) compile(t *testing.T, d re.Definition) {
	t.Helper()
	x.compileWith(t, d, re.Schema{})
}

func (x *rig) compileWith(t *testing.T, d re.Definition, schema re.Schema) {
	t.Helper()
	p, ds := re.Compile(t.Context(), d, schema, re.Capabilities{Managed: true})
	require.Empty(t, ds)
	require.NotNil(t, p)
	params, ds := p.Bind(nil, nil)
	require.Empty(t, ds)
	b := &x.cat.b
	b.Plan, b.Definition, b.Parameters = p, d, params
}

func (x *rig) request() wf.RunRequest {
	b := &x.cat.b
	return wf.RunRequest{
		TenantID: x.tenant, RuleID: b.RuleID, BindingID: b.BindingID, MID: uid(), RequestID: uuid.NewV4().String(),
		VersionID: b.VersionID, BindingRevision: 1, ActorID: b.Grant.AuthorizerID, AcceptedAt: x.db.now(),
		InputJSON: []byte("{}"),
		Grant:     b.Grant,
	}
}

func definition(nodes ...re.Node) re.Definition {
	return re.Definition{FormatVersion: 1, Trigger: re.Trigger{Kind: re.Manual}, EntryID: nodes[0].ID, Nodes: nodes}
}

func manualRun(t *testing.T, x *rig) {
	ctx := t.Context()
	x.compile(t, definition(re.Node{ID: "done", Version: 1, Stop: &re.Stop{}}))
	tenants, err := x.db.Tenants(ctx, "", 128)
	require.NoError(t, err)
	require.Contains(t, tenants, x.tenant)
	pending, err := x.db.Pending(ctx, x.tenant)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"ALARM_CHECK", "INSPECT", "CLEAN_ARCHIVE"}, pending)
	r := x.request()
	got, err := x.engine.Run(ctx, r)
	require.NoError(t, err)
	require.Equal(t, wf.Succeeded, got.Status)
	again, err := x.engine.Run(ctx, r)
	require.NoError(t, err)
	require.Equal(t, got.ID, again.ID)
	v, err := x.engine.GetExecution(ctx, wf.Query{TenantID: x.tenant, ExecutionID: got.ID, All: true})
	require.NoError(t, err)
	require.Equal(t, r.MID, v.InputMID)
	_, err = x.engine.GetExecution(ctx, wf.Query{TenantID: uid(), ExecutionID: got.ID, All: true})
	require.Error(t, err)
	r.InputJSON = []byte(`{"x":true}`)
	_, err = x.engine.Run(ctx, r)
	require.Error(t, err)
	require.NoError(t, x.db.Inspect(ctx, x.tenant, x.db.now()))
}
