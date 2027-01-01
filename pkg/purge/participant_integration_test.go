//go:build integration

package purge

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/testutil"
)

type participantAuthority struct {
	target                *commonv1.ResolvePurgeResponse
	resolveErr, reportErr error
	reports               []*commonv1.ReportPurgeRequest
}

func (o *participantAuthority) ResolvePurge(context.Context, *commonv1.ResolvePurgeRequest) (
	*commonv1.ResolvePurgeResponse, error,
) {
	return o.target, o.resolveErr
}

func (o *participantAuthority) ReportPurge(_ context.Context, r *commonv1.ReportPurgeRequest) (
	*commonv1.ReportPurgeResponse, error,
) {
	o.reports = append(o.reports, r)
	if r.State == commonv1.ReportPurgeRequest_STATE_COMPLETED {
		return &commonv1.ReportPurgeResponse{}, o.reportErr
	}
	return &commonv1.ReportPurgeResponse{}, nil
}

func (o *participantAuthority) last() *commonv1.ReportPurgeRequest {
	return o.reports[len(o.reports)-1]
}

const (
	tenantScopeTest  = commonv1.PurgeScope_PURGE_SCOPE_TENANT
	deviceScopeTest  = commonv1.PurgeScope_PURGE_SCOPE_DEVICE_BATCH
	productScopeTest = commonv1.PurgeScope_PURGE_SCOPE_PRODUCT
)

type participantFixture struct {
	*Participant
	ctx                         context.Context
	clk                         *clock.Fake
	owner                       *participantAuthority
	tenant, id, product, device uuid.UUID
}

func newParticipantFixture(t *testing.T, pg *testutil.Postgres) *participantFixture {
	t.Helper()
	d := pg.NewDatabase(t)
	ctx := t.Context()
	cfg, err := pgx.ParseConfig(d.MigratorDSN)
	require.NoError(t, err)
	cfg.Password = d.Password
	conn, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer conn.Close(ctx)
	schema, err := ParticipantSchema(d.AppRole(), d.PlatformRole(), d.PurgeRole())
	require.NoError(t, err)
	rls, err := db.EnableRLS("history", db.RLSOptions{})
	require.NoError(t, err)
	_, err = conn.Exec(ctx, schema+outbox.SchemaUp+`
		CREATE TABLE history(id uuid, created_at timestamptz, tenant_id uuid NOT NULL,
			product_id uuid,device_id uuid,body text,PRIMARY KEY(id,created_at));
		GRANT SELECT(id,created_at,tenant_id,product_id,device_id),DELETE ON history TO `+d.PurgeRole()+";"+rls)
	require.NoError(t, err)
	open := func(dsn string) *db.DB {
		cfg := db.DefaultConfig("purge")
		cfg.DSN, cfg.Password = dsn, d.Password
		pool, err := db.Open(ctx, cfg)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		return pool
	}
	clk := clock.NewFake(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	authority := &participantAuthority{target: &commonv1.ResolvePurgeResponse{
		Scope: tenantScopeTest, Round: 1, State: commonv1.ResolvePurgeResponse_STATE_RUNNING,
		RequestTime: timestamppb.New(clk.Now()),
	}}
	c := DefaultParticipantConfig()
	c.App, c.Deleter = open(d.AppDSN), open(d.PurgeDSN)
	c.Clock, c.BatchInterval, c.BatchRows = clk, 0, 100
	c.FencingToken = func(context.Context) (uint64, error) { return 1, nil }
	c.Owners = map[commonv1.PurgeScope]ParticipantOwner{
		tenantScopeTest: authority, deviceScopeTest: authority, productScopeTest: authority,
	}
	del := Disposition{Action: ActionDelete}
	c.Manifest = Manifest{Service: "command", Tables: []Table{
		{
			Name: "history", TenantColumn: "tenant_id", ProductColumn: "product_id", DeviceColumn: "device_id",
			Key: []string{"id", "created_at"}, Tenant: del, Product: del, Device: del,
		},
		{Name: "mq_outbox", Tenant: Disposition{Action: ActionExpires, Retention: "24h"}},
	}}
	c.Audit, err = audit.NewRecorder("command", outbox.NewWriter(outbox.WriterOptions{Service: "command", Clock: clk}),
		audit.WithClock(clk))
	require.NoError(t, err)
	p, err := NewParticipant(c)
	require.NoError(t, err)
	return &participantFixture{p, ctx, clk, authority, idgen.New(), idgen.New(), idgen.New(), idgen.New()}
}

func (f *participantFixture) rows(t *testing.T, tenant uuid.UUID, n int) int {
	t.Helper()
	var got int
	require.NoError(t, f.inApp(f.ctx, tenant, func(ctx context.Context) error {
		tx := f.cfg.App.Conn(ctx)
		if n > 0 {
			if err := tx.Exec(`INSERT INTO history(id,created_at,tenant_id,product_id,device_id,body)
				SELECT ?,?::timestamptz+i*interval '1 microsecond',?,?,?,'body' FROM generate_series(1,?) i`,
				idgen.New(), f.clk.Now(), tenant, f.product, f.device, n).Error; err != nil {
				return err
			}
		}
		return tx.Raw("SELECT count(*) FROM history WHERE tenant_id=?", tenant).Scan(&got).Error
	}))
	return got
}

func (f *participantFixture) request(t *testing.T) {
	t.Helper()
	require.NoError(t, f.Request(f.ctx, f.owner.target.Scope, f.tenant, f.id))
}

func (f *participantFixture) load(t *testing.T) *participantJob {
	t.Helper()
	var j *participantJob
	require.NoError(t, f.inApp(f.ctx, f.tenant, func(ctx context.Context) error {
		var err error
		j, err = f.read(ctx, "WHERE id=? AND tenant_id=?", f.id, f.tenant)
		return err
	}))
	return j
}

func (f *participantFixture) run(t *testing.T) {
	t.Helper()
	require.NoError(t, f.poll(f.ctx, f.owner.target.Scope == tenantScopeTest))
}

func TestPurgeParticipant(t *testing.T) {
	pg, err := testutil.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	tests := []struct {
		name string
		run  func(*testing.T, *participantFixture)
	}{
		{"repeat", testParticipantRepeat},
		{"not_found", testParticipantMissing},
		{"recovery", testParticipantRecovery},
		{"subsets", testParticipantSubsets},
		{"late", testParticipantLate},
		{"overlap", testParticipantOverlap},
		{"rollback", testParticipantRollback},
		{"external", testParticipantExternal},
		{"failed", testParticipantFailure},
		{"verify", testParticipantVerify},
		{"consumer", testParticipantConsumer},
		{"claim", testParticipantClaim},
		{"restart", testParticipantRestart},
		{"second_tenant_run", testParticipantSecondRun},
		{"drain_retries", testParticipantDrainRetry},
		{"covered_pages", testParticipantCoveredPages},
		{"verify_retries", testParticipantVerifyRetries},
		{"copied_receipt", testParticipantCopiedReceipt},
		{"copied_rollback", testParticipantCopiedRollback},
		{"once", testParticipantOnce},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, newParticipantFixture(t, pg)) })
	}
}

func testParticipantRepeat(t *testing.T, f *participantFixture) {
	other := idgen.New()
	f.rows(t, other, 3)
	f.rows(t, f.tenant, 251)
	f.request(t)
	f.request(t)
	f.run(t)
	require.Equal(t, 0, f.rows(t, f.tenant, 0))
	require.Equal(t, 3, f.rows(t, other, 0))
	require.Equal(t, "done", f.load(t).State)
	first := f.owner.last()
	require.False(t, first.ZeroDeletionVerified)
	require.Equal(t, int64(251), first.Items[1].DeletedCount)
	f.request(t)
	f.run(t)
	require.True(t, proto.Equal(first, f.owner.last()))
	f.owner.target.Round = 2
	f.request(t)
	f.run(t)
	require.True(t, f.owner.last().ZeroDeletionVerified)
	f.clk.Advance(91 * 24 * time.Hour)
	f.run(t)
	require.Nil(t, f.load(t))
}

func testParticipantMissing(t *testing.T, f *participantFixture) {
	f.owner.resolveErr = errorx.NotFound(errorx.ReasonPurgeNotFound, "未找到")
	f.request(t)
	require.Nil(t, f.load(t))
	f.owner.resolveErr = nil
	f.request(t)
	f.owner.resolveErr = errorx.NotFound(errorx.ReasonPurgeNotFound, "未找到")
	f.run(t)
	require.Nil(t, f.load(t))
}

func testParticipantRecovery(t *testing.T, f *participantFixture) {
	f.rows(t, f.tenant, 1)
	f.owner.target.Round = 2
	f.request(t)
	job := f.load(t)
	stale := f.load(t)
	step := f.steps(job.Job)[0]
	work, err := step.Probe(f.ctx, job.Job, nil)
	require.NoError(t, err)
	permit, err := f.reserve(f.ctx, job, step)
	require.NoError(t, err)
	n, _, err := work.Delete(f.ctx, permit)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	require.ErrorIs(t, f.freeze(f.ctx, stale), errJobChanged)
	// DELETE 已提交，但进程在保存计数前退出。
	restarted, err := NewParticipant(f.cfg)
	require.NoError(t, err)
	f.Participant = restarted
	f.run(t)
	require.False(t, f.owner.last().ZeroDeletionVerified)
	require.Zero(t, f.owner.last().Items[1].DeletedCount)
}

func testParticipantSubsets(t *testing.T, f *participantFixture) {
	f.rows(t, f.tenant, 120)
	f.owner.target.Scope = deviceScopeTest
	f.owner.target.DeviceIds = []string{f.device.String()}
	f.device = idgen.New()
	f.rows(t, f.tenant, 1)
	f.request(t)
	f.run(t)
	require.Equal(t, 1, f.rows(t, f.tenant, 0))
	f.id = idgen.New()
	f.owner.target.Scope = productScopeTest
	f.owner.target.DeviceIds = nil
	f.owner.target.ProductId = f.product.String()
	f.owner.target.ProductKey = "product1"
	f.request(t)
	f.owner.reportErr = errors.New("响应丢失")
	require.ErrorIs(t, f.poll(f.ctx, false), f.owner.reportErr)
	require.Equal(t, "cleared", f.load(t).State)
	first := f.owner.last()
	f.clk.Advance(11 * time.Minute)
	f.owner.reportErr = nil
	f.run(t)
	require.True(t, proto.Equal(first, f.owner.last()))
	require.Equal(t, 0, f.rows(t, f.tenant, 0))
}

func testParticipantLate(t *testing.T, f *participantFixture) {
	f.rows(t, f.tenant, 1)
	f.request(t)
	j := f.load(t)
	step := f.steps(j.Job)[0]
	work, err := step.Probe(f.ctx, j.Job, nil)
	require.NoError(t, err)
	permit, err := f.reserve(f.ctx, j, step)
	require.NoError(t, err)
	_, err = f.reserve(f.ctx, j, step)
	require.Error(t, err)
	// 删除事务在执行中，独立连接上的接管者必须等待。
	require.NoError(t, f.cfg.Deleter.InTx(db.WithTenant(f.ctx, f.tenant.String()), func(ctx context.Context) error {
		got, err := lockPermit(f.cfg.Deleter.Conn(ctx), permit.ID)
		require.NoError(t, err)
		require.True(t, got)
		f.run(t)
		require.Equal(t, "DELETE_NOT_DRAINED", f.owner.last().ErrorReason)
		f.owner.target.Round++
		f.request(t)
		require.Equal(t, int32(1), f.load(t).Round)
		return nil
	}))
	f.run(t)
	require.Equal(t, int32(2), f.load(t).Round)
	require.False(t, f.owner.last().ZeroDeletionVerified)
	f.rows(t, f.tenant, 1)
	_, _, err = work.Delete(f.ctx, permit)
	require.ErrorIs(t, err, errJobChanged)
	require.Equal(t, 1, f.rows(t, f.tenant, 0))
}

func testParticipantOverlap(t *testing.T, f *participantFixture) {
	f.owner.target.Scope = deviceScopeTest
	f.owner.target.DeviceIds = []string{f.device.String()}
	f.request(t)
	old := f.load(t)
	_, err := f.reserve(f.ctx, old, f.steps(old.Job)[0])
	require.NoError(t, err)
	f.owner.target.Scope = tenantScopeTest
	f.owner.target.DeviceIds = nil
	f.id = idgen.New()
	f.request(t)
	newJob := f.load(t)
	require.NoError(t, f.Request(f.ctx, deviceScopeTest, f.tenant, idgen.New()))
	_, err = f.reserve(f.ctx, &participantJob{Job: old.Job, State: "running"}, f.steps(old.Job)[0])
	require.ErrorIs(t, err, errJobChanged)
	retired := []uuid.UUID{}
	f.cfg.Finish = func(_ context.Context, jobs []Job) error {
		for _, j := range jobs {
			retired = append(retired, j.ID)
		}
		return nil
	}
	require.NoError(t, f.execute(f.ctx, newJob))
	require.Equal(t, []uuid.UUID{old.ID, newJob.ID}, retired)
	yes, err := f.TenantPurging(f.ctx, f.tenant)
	require.NoError(t, err)
	require.True(t, yes)
	f.id = old.ID
	require.Nil(t, f.load(t))
}

func testParticipantRollback(t *testing.T, f *participantFixture) {
	f.rows(t, f.tenant, 1)
	f.owner.target.Round = 3
	f.request(t)
	f.owner.target.State = commonv1.ResolvePurgeResponse_STATE_WAITING
	f.owner.target.Round = 1
	f.run(t)
	require.Equal(t, 1, f.rows(t, f.tenant, 0))
	require.Empty(t, f.owner.reports)
	require.True(t, f.load(t).Progress.Waiting)
	f.owner.target.State = commonv1.ResolvePurgeResponse_STATE_RUNNING
	f.request(t)
	f.run(t)
	require.Equal(t, int32(1), f.owner.last().Round)
	require.False(t, f.owner.last().ZeroDeletionVerified)
	f.request(t)
	f.rows(t, f.tenant, 1)
	f.run(t)
	require.Equal(t, "RESIDUE_REMAINS", f.owner.last().ErrorReason)
	require.Equal(t, 1, f.rows(t, f.tenant, 0))
	f.owner.target.Round = 2
	f.request(t)
	f.owner.reportErr = errorx.Aborted(errorx.ReasonPurgeRoundMismatch, "轮次错误")
	require.ErrorIs(t, f.poll(f.ctx, true), errJobChanged)
	f.owner.reportErr = nil
	f.owner.target.Round = 1
	f.run(t)
	require.False(t, f.owner.last().ZeroDeletionVerified)
}

func testParticipantExternal(t *testing.T, f *participantFixture) {
	step := participantObject()
	open := true
	step.Settled = func(context.Context, Job, Permit) (bool, error) { return !open, nil }
	unknown := errors.New("对象请求超时")
	step.Probe = func(context.Context, Job, []string) (Work, error) {
		if !open {
			return Work{}, nil
		}
		return Work{Delete: func(context.Context, Permit) (int64, []string, error) { return 0, nil, unknown }}, nil
	}
	f.cfg.Steps = map[commonv1.PurgeScope][]ParticipantStep{tenantScopeTest: {step}}
	f.request(t)
	require.ErrorIs(t, f.poll(f.ctx, true), unknown)
	f.clk.Advance(time.Minute)
	f.run(t)
	require.Equal(t, "DELETE_NOT_DRAINED", f.owner.last().ErrorReason)
	require.NotNil(t, f.load(t).Progress.Open)
	f.owner.target.Round++
	f.request(t)
	f.run(t)
	require.Equal(t, int32(1), f.load(t).Round)
	open = false
	f.clk.Advance(time.Hour)
	f.run(t)
	require.True(t, f.owner.last().ZeroDeletionVerified)
	require.Equal(t, int32(2), f.load(t).Round)
}

func testParticipantFailure(t *testing.T, f *participantFixture) {
	step := participantObject()
	dependency := errors.New("后端不可用")
	attempts := 0
	step.Probe = func(context.Context, Job, []string) (Work, error) {
		attempts++
		switch attempts {
		case 6:
			return Work{WaitUntil: f.clk.Now().Add(time.Minute), WaitingFence: true}, nil
		case 7:
			return Work{WaitUntil: f.clk.Now().Add(time.Minute)}, nil
		case 8:
			return Work{}, nil
		default:
			return Work{}, dependency
		}
	}
	f.cfg.Steps = map[commonv1.PurgeScope][]ParticipantStep{tenantScopeTest: {step}}
	f.request(t)
	for i := range 5 {
		require.ErrorIs(t, f.poll(f.ctx, true), dependency)
		f.clk.Advance(time.Minute << i)
	}
	require.Equal(t, "STEP_FAILED", f.owner.last().ErrorReason)
	f.clk.Advance(time.Hour)
	f.run(t)
	require.Equal(t, "running", f.load(t).State)
	f.clk.Advance(time.Minute)
	f.run(t)
	require.Equal(t, "verifying", f.load(t).State)
	f.clk.Advance(time.Minute)
	f.run(t)
	require.Equal(t, "done", f.load(t).State)
}

func testParticipantVerify(t *testing.T, f *participantFixture) {
	step := participantObject()
	verify := step.Verify
	remaining := int64(1)
	step.Verify = func(ctx context.Context, j Job) (*commonv1.PurgeItem, error) {
		item, err := verify(ctx, j)
		item.RemainingCount = remaining
		return item, err
	}
	f.cfg.Steps = map[commonv1.PurgeScope][]ParticipantStep{tenantScopeTest: {step}}
	f.request(t)
	f.run(t)
	require.Equal(t, "RESIDUE_REMAINS", f.owner.last().ErrorReason)
	remaining = 0
	f.clk.Advance(time.Hour)
	f.run(t)
	require.True(t, f.owner.last().ZeroDeletionVerified)
}

func testParticipantConsumer(t *testing.T, f *participantFixture) {
	require.NotNil(t, f.Unverified())
	bad := participantDelivery(t, idgen.New(), f.tenant)
	bad.Header.Set(mq.HeaderSource, "/iot/product")
	require.True(t, mq.IsPermanent(f.Handle(f.ctx, bad)))
	d := participantDelivery(t, f.id, f.tenant)
	require.NoError(t, f.Handle(f.ctx, d))
	require.NoError(t, f.Handle(f.ctx, d))
	require.NotNil(t, f.load(t))
	f.owner.target.Scope = deviceScopeTest
	require.NoError(t, f.Handle(f.ctx, d))
	f.owner.target.Scope = tenantScopeTest
	f.owner.resolveErr = errors.New("核实失败")
	require.ErrorIs(t, f.poll(f.ctx, true), f.owner.resolveErr)
	require.ErrorIs(t, f.Handle(f.ctx, d), f.owner.resolveErr)
	require.Empty(t, f.owner.reports)
}

func testParticipantClaim(t *testing.T, f *participantFixture) {
	f.request(t)
	first, second := f.load(t), f.load(t)
	f.run(t)
	_, err := f.reserve(f.ctx, first, f.steps(first.Job)[0])
	require.ErrorIs(t, err, errJobChanged)
	require.ErrorIs(t, f.freeze(f.ctx, second), errJobChanged)
	require.True(t, f.owner.last().ZeroDeletionVerified)
}

func testParticipantRestart(t *testing.T, f *participantFixture) {
	f.rows(t, f.tenant, 151)
	f.request(t)
	job := f.load(t)
	step := f.steps(job.Job)[0]
	job.Step = step.Name
	work, err := step.Probe(f.ctx, job.Job, nil)
	require.NoError(t, err)
	require.NoError(t, f.batch(f.ctx, job, step, work))
	require.Equal(t, 51, f.rows(t, f.tenant, 0))
	require.Len(t, f.load(t).Cursor, 2)
	f.run(t)
	require.Equal(t, int64(151), f.owner.last().Items[1].DeletedCount)
}

func testParticipantSecondRun(t *testing.T, f *participantFixture) {
	f.request(t)
	f.run(t)
	f.id = idgen.New()
	f.request(t)
	f.run(t)
	require.Equal(t, "done", f.load(t).State)
}

func testParticipantDrainRetry(t *testing.T, f *participantFixture) {
	step := participantObject()
	unknown := errors.New("执行终局未知")
	step.Settled = func(context.Context, Job, Permit) (bool, error) { return false, unknown }
	f.cfg.Steps = map[commonv1.PurgeScope][]ParticipantStep{tenantScopeTest: {step}}
	f.request(t)
	j := f.load(t)
	_, err := f.reserve(f.ctx, j, step)
	require.NoError(t, err)
	require.ErrorIs(t, f.poll(f.ctx, true), unknown)
	waiting := f.load(t)
	require.NotNil(t, waiting.Progress.Open)
	require.True(t, waiting.NextAttemptAt.After(f.clk.Now()))
	f.id, f.tenant = idgen.New(), idgen.New()
	f.cfg.Steps = nil
	f.request(t)
	f.run(t)
	require.Equal(t, "done", f.load(t).State)
}

func testParticipantCoveredPages(t *testing.T, f *participantFixture) {
	f.owner.target.Scope = deviceScopeTest
	f.owner.target.DeviceIds = []string{f.device.String()}
	for range 2 {
		f.id = idgen.New()
		f.request(t)
	}
	f.owner.target.Scope = tenantScopeTest
	f.owner.target.DeviceIds = nil
	f.id = idgen.New()
	f.request(t)
	f.cfg.BatchRows = 1
	f.run(t)
	require.Empty(t, f.load(t).BlockedReason)
	f.run(t)
	require.Equal(t, "done", f.load(t).State)
}

func testParticipantVerifyRetries(t *testing.T, f *participantFixture) {
	step := participantObject()
	failure := errors.New("核零失败")
	step.Verify = func(context.Context, Job) (*commonv1.PurgeItem, error) { return nil, failure }
	f.cfg.Steps = map[commonv1.PurgeScope][]ParticipantStep{tenantScopeTest: {step}}
	f.request(t)
	for i := range 5 {
		require.ErrorIs(t, f.poll(f.ctx, true), failure)
		f.clk.Advance(time.Minute << i)
	}
	require.Equal(t, "STEP_FAILED", f.owner.last().ErrorReason)
}

func testParticipantCopiedReceipt(t *testing.T, f *participantFixture) {
	f.request(t)
	f.owner.reportErr = errors.New("完成响应丢失")
	require.ErrorIs(t, f.poll(f.ctx, true), f.owner.reportErr)
	f.owner.reportErr = nil
	f.owner.target.Round++
	f.owner.target.State = commonv1.ResolvePurgeResponse_STATE_COMPLETED
	f.rows(t, f.tenant, 1)
	f.clk.Advance(time.Hour)
	f.run(t)
	require.Equal(t, 1, f.rows(t, f.tenant, 0))
	require.Equal(t, "RESIDUE_REMAINS", f.owner.last().ErrorReason)
}

func testParticipantOnce(t *testing.T, f *participantFixture) {
	step := participantObject()
	failed := errors.New("更新回滚")
	calls := 0
	step.Probe = func(context.Context, Job, []string) (Work, error) {
		return Work{Once: func(ctx context.Context) error {
			_, ok := f.cfg.App.Tx(ctx)
			require.True(t, ok)
			calls++
			if calls == 1 {
				return failed
			}
			return nil
		}}, nil
	}
	f.cfg.Steps = map[commonv1.PurgeScope][]ParticipantStep{tenantScopeTest: {step}}
	f.request(t)
	require.ErrorIs(t, f.poll(f.ctx, true), failed)
	require.Empty(t, f.load(t).Progress.Markers)
	f.clk.Advance(time.Minute)
	stale := f.load(t)
	f.run(t)
	work, err := step.Probe(f.ctx, stale.Job, nil)
	require.NoError(t, err)
	require.ErrorIs(t, f.applyOnce(f.ctx, stale, work), errJobChanged)
	require.True(t, f.load(t).Progress.Markers[step.Name])
	f.owner.target.Round++
	f.request(t)
	f.owner.target.State = commonv1.ResolvePurgeResponse_STATE_WAITING
	f.run(t)
	f.owner.target.State = commonv1.ResolvePurgeResponse_STATE_RUNNING
	f.request(t)
	f.run(t)
	require.Equal(t, 2, calls)
}

func testParticipantCopiedRollback(t *testing.T, f *participantFixture) {
	f.request(t)
	f.run(t)
	require.Equal(t, "done", f.load(t).State)
	f.owner.target.Round = 2
	f.request(t)
	f.rows(t, f.tenant, 1)
	f.owner.reportErr = errors.New("第二轮完成响应丢失")
	require.ErrorIs(t, f.poll(f.ctx, true), f.owner.reportErr)
	require.Equal(t, "cleared", f.load(t).State)
	require.Equal(t, int64(1), f.owner.last().Items[1].DeletedCount)
	// IAM 回到首轮已确认本参与方的备份。重报后换执行器，再重用第二轮号。
	f.owner.reportErr = nil
	f.owner.target.Round = 1
	f.owner.target.State = commonv1.ResolvePurgeResponse_STATE_COMPLETED
	f.clk.Advance(time.Minute)
	f.run(t)
	require.EqualValues(t, 1, f.load(t).Round)
	p, err := NewParticipant(f.cfg)
	require.NoError(t, err)
	f.Participant = p
	f.owner.target.State = commonv1.ResolvePurgeResponse_STATE_RUNNING
	f.owner.target.Round = 2
	f.request(t)
	f.run(t)
	require.False(t, f.owner.last().ZeroDeletionVerified)
	f.owner.target.Round = 3
	f.request(t)
	f.run(t)
	require.True(t, f.owner.last().ZeroDeletionVerified)
}
