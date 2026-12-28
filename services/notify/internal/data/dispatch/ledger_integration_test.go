//go:build integration

package dispatch

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/rollout"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/data/migrations"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
)

type approvals struct {
	clock                                       *clock.Fake
	db                                          *db.DB
	permit                                      biz.Permit
	authErr, checkErr, credentialErr, settleErr error
	mu                                          sync.Mutex
	updates                                     []biz.Update
}

func (h *approvals) Authorize(ctx context.Context, _ biz.Ref) (biz.Permit, error) {
	if _, ok := h.db.Tx(ctx); ok {
		return biz.Permit{}, errors.New("回源不应持有数据库锁")
	}
	p := h.permit
	p.ValidUntil = h.clock.Now().Add(time.Second)
	return p, h.authErr
}

func (h *approvals) CheckCurrent(ctx context.Context, _ biz.Ref, p biz.Permit) error {
	if _, ok := h.db.Tx(ctx); !ok || string(p.Guard) != "epoch" {
		return errors.New("未在事务内复核")
	}
	return h.checkErr
}

func (h *approvals) CheckCredential(ctx context.Context, _ biz.Ref, rev int64) error {
	if _, ok := h.db.Tx(ctx); !ok || rev != h.permit.CredentialRevision {
		return errors.New("密钥代次已改变")
	}
	return h.credentialErr
}

func (h *approvals) Settle(ctx context.Context, u biz.Update) error {
	if _, ok := h.db.Tx(ctx); !ok {
		return errors.New("未在事务内结算")
	}
	if h.settleErr != nil {
		return h.settleErr
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.updates = append(h.updates, u)
	return nil
}

type fixture struct {
	*Store
	registry *prometheus.Registry
	clock    *clock.Fake
	auth     *approvals
	job      biz.Job
	partman  *db.Partman
}

func secretBytes() []byte {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return b
}

func ledger(t *testing.T, pg *testutil.Postgres) *fixture {
	t.Helper()
	d := pg.NewDatabase(t)
	r := migrations.Roles{App: d.AppRole(), Platform: d.PlatformRole()}
	ms, err := migrations.GoMigrations(r)
	require.NoError(t, err)
	cfg := db.DefaultMigrateConfig("notify")
	cfg.DSN, cfg.Password = d.MigratorDSN, d.Password
	m, err := db.OpenMigrator(cfg, migrations.FS, db.WithGoMigrations(ms...), db.WithOutput(io.Discard))
	require.NoError(t, err)
	require.NoError(t, m.Run(t.Context(), []string{db.MigrateUp}))
	require.NoError(t, m.Close())

	c := clock.NewFake(time.Date(2026, time.December, 31, 23, 59, 45, 0, time.UTC))
	open := func(dsn string, platform bool) *db.DB {
		cfg := db.DefaultConfig("notify")
		cfg.DSN, cfg.Password, cfg.AllowPlatform = dsn, d.Password, platform
		cfg.TxMaxRetries = 0
		p, err := db.Open(t.Context(), cfg, db.WithClock(c))
		require.NoError(t, err)
		t.Cleanup(p.Close)
		return p
	}
	owner := open(d.MigratorDSN, true)
	pm, err := db.NewPartman(owner, migrations.PartitionSpecs(owner, r), db.WithPartmanClock(c))
	require.NoError(t, err)
	_, err = pm.Maintain(t.Context())
	require.NoError(t, err)
	app, platform := open(d.AppDSN, false), open(d.PlatformDSN, true)
	ring, err := crypto.NewKeyring(1, map[uint32][]byte{1: secretBytes()})
	require.NoError(t, err)
	env, err := crypto.NewEnvelope(crypto.NewLocalKMS(ring), crypto.NewMemoryDEKStore(), c, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	endpoint := biz.Endpoint{AccountID: "tenant", AccessKeyID: "sample", AccessKeySecret: uuid.NewV4().String(), SignName: "核验"}
	h := &approvals{clock: c, db: app, permit: biz.Permit{
		Endpoint: endpoint, Allowed: true, CredentialRevision: 1, Guard: []byte("epoch"), QueryGrant: secretBytes(),
	}}
	gate, err := rollout.Config{Internal: "*", External: "*"}.Compile("test")
	require.NoError(t, err)
	registry := prometheus.NewRegistry()
	s, err := New(app, platform, env, c, idgen.V7{}, secretBytes(), h, observe.New(registry),
		biz.RetryLimits{AutoLimit: 4, ManualLimit: 2}, gate, "dispatch-test")
	require.NoError(t, err)
	j := biz.Job{
		Ref: biz.Ref{
			TenantID: s.id(), DispatchID: s.id(), ObjectID: s.id(), ChannelID: s.id(), ChannelRevision: 1,
			PolicyRevision: 1, Channel: biz.AliSMS, Purpose: "BUSINESS", Operation: biz.Send, MemberCount: 1,
			ExpiresAt: c.Now().Add(time.Hour),
		},
		Content: biz.Content{Destination: "+8613800000000", TemplateID: "SMS_123", SMSUnits: 2},
		DueAt:   c.Now(), Endpoint: endpoint,
	}
	return &fixture{Store: s, clock: c, auth: h, job: j, partman: pm, registry: registry}
}

func (f *fixture) push(t *testing.T) {
	t.Helper()
	f.auth.permit.Endpoint = f.job.Endpoint
	require.NoError(t, f.Enqueue(t.Context(), f.job))
}

func (f *fixture) take(t *testing.T) biz.Offer {
	t.Helper()
	require.NoError(t, f.poll(t.Context()))
	o, err := f.Offer(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, o.JobID)
	return o
}

func request(o biz.Offer) (biz.Claim, biz.Token) {
	key := secretBytes()
	sum := sha256.Sum256(key)
	return biz.Claim{Lease: o.Lease, RequestID: uuid.NewV4().String(), ProofHash: sum[:]},
		biz.Token{TenantID: o.TenantID, Proof: key}
}

func (f *fixture) issueMaterial(t *testing.T) (biz.Token, biz.Material) {
	t.Helper()
	c, token := request(f.take(t))
	g, err := f.Arm(t.Context(), c)
	require.NoError(t, err)
	token.AttemptID = g.AttemptID
	m, err := f.Material(t.Context(), token)
	require.NoError(t, err)
	require.NoError(t, m.Check(f.now()))
	return token, m
}

func (f *fixture) observation(token biz.Token, m biz.Material, r biz.Result, e biz.Evidence) biz.Report {
	e.TargetKey = m.TargetKey
	o := biz.Observation{Result: r, Evidence: e, ObservedAt: f.now()}
	if m.Operation != biz.Probe && r != biz.NotSent {
		o.StartedAt = f.now()
	}
	return biz.Report{Token: token, RequestID: uuid.NewV4().String(), Operation: m.Operation, Observation: o}
}

func (f *fixture) current(t *testing.T) biz.Update {
	t.Helper()
	u, err := f.Lookup(t.Context(), f.job.TenantID, f.job.DispatchID)
	require.NoError(t, err)
	return u
}

func TestLedger(t *testing.T) {
	pg, err := testutil.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	for _, tc := range []struct {
		name string
		run  func(*testing.T, *fixture)
	}{
		{"跨月核验", testCrossMonth},
		{"并发许可与冲突", testSingleUse},
		{"权限变更与到期换代", testPermissions},
		{"冻结后成员撤权", testMemberRejections},
		{"终局证据争议", testDisputedEvidence},
		{"迟报与失联", testRecovery},
		{"封账与清理", testDeadline},
		{"独立签收复核", testSignedReceipt},
		{"重试与补偿", testCompensation},
		{"预算与用途", testBudget},
		{"双副本与租户隔离", testReplica},
		{"查证档位", testWindows},
		{"执行槽与轮密", testSlotsAndCredentials},
		{"即时签收", testSignedInline},
		{"只读权限撤销", testLocalStop},
		{"轮询与过期", testRun},
		{"尝试上限与持久化 SLI", testDispatchSLI},
		{"迟报与正在查证", testOverlappingReports},
		{"失联签收", testLostWebhook},
		{"租户放量与回退", testRollout},
		{"授权与半开恢复唤醒", testWake},
		{"原查询授权不可转让", testFrozenGrant},
		{"密文损坏与清账", testDamagedEnvelope},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, ledger(t, pg)) })
	}
}

func testCrossMonth(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.push(t)
	f.push(t)
	token, m := f.issueMaterial(t)
	require.Equal(t, biz.Send, m.Operation)
	_, err := f.Material(ctx, token)
	require.Error(t, err)
	r := f.observation(token, m, biz.Accepted, biz.Evidence{Kind: "SMS_ACCEPTED", ProviderRef: "physical-id"})
	out, err := f.Report(ctx, r)
	require.NoError(t, err)
	require.Equal(t, biz.Accepted, out.Result)
	require.True(t, f.current(t).ReceiptPending)
	again, err := f.Report(ctx, r)
	require.NoError(t, err)
	require.Equal(t, out, again)
	f.clock.Advance(34 * time.Second)
	query, q := f.issueMaterial(t)
	require.Equal(t, biz.Query, q.Operation)
	require.Equal(t, "physical-id", q.Lookup.ProviderRef)
	require.Equal(t, token.AttemptID, q.Lookup.AttemptID)
	require.Empty(t, q.Content)
	receipt := f.observation(query, q, biz.Delivered, biz.Evidence{Kind: "SMS_REPORT", ProviderRef: "physical-id"})
	_, err = f.Report(ctx, receipt)
	require.NoError(t, err)
	u := f.current(t)
	require.Equal(t, "DELIVERED", u.State)
	require.False(t, u.ReceiptPending)
	require.True(t, r.ObservedAt.Equal(u.AcceptedAt))
	require.True(t, u.ReconcileUntil.Equal(r.StartedAt.Add(72*time.Hour)))
	list, err := f.Attempts(ctx, f.job.TenantID, f.job.DispatchID)
	require.NoError(t, err)
	require.Len(t, list, 2)
	require.Equal(t, 1, list[0].Number)
	require.Equal(t, 1, list[1].Number)
	require.Len(t, f.auth.updates, 2)
	require.NoError(t, f.snapshot(ctx))
}

func testRollout(t *testing.T, f *fixture) {
	ctx := t.Context()
	external := f.job.TenantID
	other := f.job
	other.TenantID, other.DispatchID, other.ObjectID = f.id(), f.id(), f.id()
	limited, err := rollout.Config{Internal: external + "," + other.TenantID, External: external}.Compile("prod")
	require.NoError(t, err)
	f.gate = limited
	require.Error(t, f.Enqueue(ctx, other))
	f.push(t)
	c, token := request(f.take(t))
	f.gate = rollout.Gate{}
	_, err = f.Arm(ctx, c)
	require.Error(t, err)
	f.gate = limited
	g, err := f.Arm(ctx, c)
	require.NoError(t, err)
	token.AttemptID = g.AttemptID
	f.gate = rollout.Gate{}
	_, err = f.Material(ctx, token)
	require.Error(t, err)
	f.gate = limited
	material, err := f.Material(ctx, token)
	require.NoError(t, err)
	pending := f.job
	pending.DispatchID, pending.ObjectID = f.id(), f.id()
	require.NoError(t, f.Enqueue(ctx, pending))
	f.gate = rollout.Gate{}
	require.NoError(t, f.Enqueue(ctx, pending))
	f.noWork(t)
	require.Error(t, f.Retry(ctx, external, f.job.DispatchID, uuid.NewV4().String()))
	accepted := f.observation(token, material, biz.Accepted, biz.Evidence{Kind: "SMS_ACCEPTED", ProviderRef: "physical"})
	_, err = f.Report(ctx, accepted)
	require.NoError(t, err)
	f.clock.Advance(34 * time.Second)
	q, m := f.issueMaterial(t)
	require.Equal(t, biz.Query, m.Operation)
	final := f.observation(q, m, biz.Delivered, biz.Evidence{Kind: "SMS_REPORT", ProviderRef: "physical"})
	_, err = f.Report(ctx, final)
	require.NoError(t, err)
	require.Equal(t, "DELIVERED", f.current(t).State)
	require.Len(t, f.attemptList(t), 2)
	f.noWork(t)
	f.clock.Set(pending.ExpiresAt)
	f.noWork(t)
	u, err := f.Lookup(ctx, pending.TenantID, pending.DispatchID)
	require.NoError(t, err)
	require.Equal(t, "FAILED", u.State)
	require.Equal(t, "EXPIRED", u.Reason)
}

func (f *fixture) checkDispatchMetrics(t *testing.T, wantSLI int, wantDelays uint64) {
	t.Helper()
	families, err := f.registry.Gather()
	require.NoError(t, err)
	var rows int
	var starts uint64
	for _, family := range families {
		for _, sample := range family.GetMetric() {
			switch family.GetName() {
			case "iot_notify_sli_total":
				rows += int(sample.GetCounter().GetValue())
			case "iot_notify_dispatch_delay_seconds":
				starts += sample.GetHistogram().GetSampleCount()
			}
		}
	}
	require.Equal(t, wantSLI, rows)
	require.Equal(t, wantDelays, starts)
}
