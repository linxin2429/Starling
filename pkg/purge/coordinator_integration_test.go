//go:build integration

package purge

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

type coordinatorLease struct{ err error }

func (l coordinatorLease) FencingToken(context.Context) (uint64, error) { return 1, l.err }

type coordEnv struct {
	*Coordinator
	d          *db.DB
	clk        *clock.Fake
	ctx        context.Context
	x          NewRun
	localCalls int
}

func (e *coordEnv) Request(ctx context.Context, scope commonv1.PurgeScope, tenant, id uuid.UUID) error {
	if scope != e.scope || tenant != e.x.TenantID || id != e.x.ID {
		return errors.New("本地清理范围不符")
	}
	if _, ok := e.d.Tx(ctx); ok {
		return errors.New("本地任务必须在编排事务提交后登记")
	}
	e.localCalls++
	_, err := e.ResolvePurge(ctx, &commonv1.ResolvePurgeRequest{TenantId: tenant.String(), PurgeId: id.String()})
	return err
}

func newCoordEnv(t *testing.T, d *db.DB, svc string) *coordEnv {
	t.Helper()
	o := coordinatorOptions(svc, d)
	clk, ok := o.Clock.(*clock.Fake)
	require.True(t, ok)
	c, err := NewCoordinator(o)
	require.NoError(t, err)
	x := NewRun{ID: idgen.New(), TenantID: idgen.New(), RequestTime: clk.Now().Add(-2 * 24 * time.Hour)}
	switch svc {
	case "product":
		x.ProductID, x.ProductKey = idgen.New(), "prod1234"
	case "device":
		x.DeviceIDs = []uuid.UUID{idgen.New(), idgen.New()}
	}
	return &coordEnv{c, d, clk, coordinatorCaller(t.Context(), svc), x, 0}
}

func (e *coordEnv) create(t *testing.T) {
	t.Helper()
	require.NoError(t, e.d.InTx(db.WithTenant(e.ctx, e.x.TenantID.String()), func(ctx context.Context) error {
		return e.Create(ctx, e.x)
	}))
}

func (e *coordEnv) resolve(t *testing.T, svc string) *commonv1.ResolvePurgeResponse {
	t.Helper()
	res, err := e.ResolvePurge(coordinatorCaller(e.ctx, svc), &commonv1.ResolvePurgeRequest{
		PurgeId: e.x.ID.String(), TenantId: e.x.TenantID.String(),
	})
	require.NoError(t, err)
	return res
}

func (e *coordEnv) report(svc string, round int32, state commonv1.ReportPurgeRequest_State, verified bool) error {
	req := &commonv1.ReportPurgeRequest{
		TenantId: e.x.TenantID.String(), PurgeId: e.x.ID.String(), Round: round, State: state,
		ZeroDeletionVerified: verified, Items: []*commonv1.PurgeItem{{
			Store: commonv1.PurgeItem_STORE_POSTGRESQL, Object: "data_record",
			Disposition: commonv1.PurgeItem_DISPOSITION_DELETED,
		}},
	}
	if state == commonv1.ReportPurgeRequest_STATE_BLOCKED {
		req.ErrorReason = "DEPENDENCY_UNAVAILABLE"
	}
	_, err := e.ReportPurge(coordinatorCaller(e.ctx, svc), req)
	return err
}

func (e *coordEnv) complete(svc string, round int32, verified bool) error {
	return e.report(svc, round, commonv1.ReportPurgeRequest_STATE_COMPLETED, verified)
}

func (e *coordEnv) state(t *testing.T) runRow {
	t.Helper()
	var r runRow
	require.NoError(t, e.d.InTx(db.WithTenant(e.ctx, e.x.TenantID.String()), func(ctx context.Context) error {
		var err error
		r, err = e.lockRun(ctx, e.x.ID.String(), e.x.TenantID.String())
		return err
	}))
	return r
}

func TestIntegrationCoordinator(t *testing.T) {
	cfg := db.DefaultConfig("coord-it")
	cfg.DSN = mqtest.StartPostgres(t)
	d, err := db.Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(d.Close)
	conn := d.Gorm().WithContext(t.Context())
	require.NoError(t, conn.Exec(outbox.SchemaUp).Error)
	require.NoError(t, conn.Exec("CREATE ROLE coord_app; CREATE ROLE coord_platform; CREATE ROLE coord_purge").Error)
	ddl, err := CoordinatorSchema("coord_app", "coord_platform", "coord_purge")
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, conn.Exec(ddl).Error)
	}
	var allowed bool
	require.NoError(t, conn.Raw(`SELECT bool_and(
		has_table_privilege('coord_app', t, 'DELETE')
		AND NOT has_table_privilege('coord_app', t, 'TRUNCATE')
		AND NOT has_table_privilege('coord_platform', t, 'SELECT')
		AND NOT has_table_privilege('coord_purge', t, 'DELETE')
	) FROM unnest(ARRAY['purge_run','purge_receipt']) AS t`).Row().Scan(&allowed))
	require.True(t, allowed)
	t.Run("设备", func(t *testing.T) { testCoordinatorDevice(t, newCoordEnv(t, d, "device")) })
	t.Run("产品", func(t *testing.T) { testCoordinatorProduct(t, newCoordEnv(t, d, "product")) })
	t.Run("租户", func(t *testing.T) { testCoordinatorTenant(t, newCoordEnv(t, d, "iam")) })
	t.Run("恢复", func(t *testing.T) { testCoordinatorReopen(t, newCoordEnv(t, d, "iam")) })
	t.Run("停主", func(t *testing.T) { testCoordinatorExit(t, newCoordEnv(t, d, "device")) })
	t.Run("事务边界", func(t *testing.T) { testCoordinatorBoundary(t, newCoordEnv(t, d, "device")) })
	t.Run("失败推迟", func(t *testing.T) { testCoordinatorRetry(t, newCoordEnv(t, d, "product")) })
}

func testCoordinatorRetry(t *testing.T, e *coordEnv) {
	e.create(t)
	failed := errors.New("设备数查询失败")
	e.opts.ProductEmpty = func(context.Context, uuid.UUID, uuid.UUID) (bool, error) { return false, failed }
	require.ErrorIs(t, e.poll(e.ctx, coordinatorLease{}, e), failed)
	require.True(t, e.state(t).NextActionAt.After(e.clk.Now()))
	require.NoError(t, e.poll(e.ctx, coordinatorLease{}, e))
	e.clk.Advance(e.opts.Config.ProductCheckInterval)
	e.opts.ProductEmpty = func(context.Context, uuid.UUID, uuid.UUID) (bool, error) { return true, nil }
	require.NoError(t, e.poll(e.ctx, coordinatorLease{}, e))
	require.Equal(t, 1, e.state(t).Stage)
}

func testCoordinatorBoundary(t *testing.T, e *coordEnv) {
	err := e.d.InTx(db.WithTenant(e.ctx, idgen.NewString()), func(ctx context.Context) error {
		return e.Create(db.WithTenant(ctx, e.x.TenantID.String()), e.x)
	})
	require.ErrorIs(t, err, db.ErrTenantMismatch)
	e.create(t)
	req := &commonv1.ReportPurgeRequest{
		TenantId: e.x.TenantID.String(), PurgeId: e.x.ID.String(), Round: 1,
		State: commonv1.ReportPurgeRequest_STATE_COMPLETED, Items: []*commonv1.PurgeItem{{
			Store: commonv1.PurgeItem_STORE_POSTGRESQL, Object: "sample",
			Disposition: commonv1.PurgeItem_DISPOSITION_DELETED, RemainingCount: 1,
		}},
	}
	_, err = e.ReportPurge(e.ctx, req)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	req.TenantId = idgen.NewString()
	req.Items = nil
	_, err = e.ReportPurge(e.ctx, req)
	require.True(t, errorx.IsReason(err, errorx.ReasonPurgeNotFound))
	require.NoError(t, e.d.Gorm().WithContext(e.ctx).Exec(
		"DELETE FROM purge_receipt WHERE purge_id=? AND participant='data'", e.x.ID).Error)
	_, err = e.ResolvePurge(coordinatorCaller(e.ctx, "data"), &commonv1.ResolvePurgeRequest{
		PurgeId: e.x.ID.String(), TenantId: e.x.TenantID.String(),
	})
	require.ErrorContains(t, err, "回执缺失")
	require.ErrorContains(t, e.complete("device", 1, false), "回执数量不完整")
	require.Equal(t, commonv1.ResolvePurgeResponse_STATE_RUNNING, e.resolve(t, "device").State)
}

func testCoordinatorExit(t *testing.T, e *coordEnv) {
	fail := leader.ErrNotLeader
	require.ErrorIs(t, e.Run(e.ctx, coordinatorLease{fail}, e), fail)
	e.create(t)
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- e.Run(ctx, coordinatorLease{}, e) }()
	require.Eventually(t, func() bool { return e.clk.Waiters() != 0 }, 5*time.Second, time.Millisecond)
	e.clk.Advance(10 * time.Minute)
	require.Eventually(t, func() bool {
		var attempt int
		err := e.d.Gorm().WithContext(e.ctx).Raw("SELECT attempt FROM purge_run WHERE id=?", e.x.ID).Row().Scan(&attempt)
		return err == nil && attempt == 2
	}, 10*time.Second, 10*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	require.Zero(t, e.clk.Waiters())
}

func testCoordinatorDevice(t *testing.T, e *coordEnv) {
	fail := errors.New("业务提交失败")
	require.ErrorIs(t, e.d.InTx(db.WithTenant(e.ctx, e.x.TenantID.String()), func(ctx context.Context) error {
		if err := e.Create(ctx, e.x); err != nil {
			return err
		}
		return fail
	}), fail)
	e.create(t)
	bad := &commonv1.ResolvePurgeRequest{PurgeId: e.x.ID.String(), TenantId: idgen.NewString()}
	_, err := e.ResolvePurge(e.ctx, bad)
	require.True(t, errorx.IsReason(err, errorx.ReasonPurgeNotFound))
	got := e.resolve(t, "command")
	require.ErrorIs(t, e.poll(e.ctx, coordinatorLease{fail}, e), fail)
	require.Zero(t, e.localCalls)
	require.NoError(t, e.poll(e.ctx, coordinatorLease{}, e))
	require.Equal(t, 1, e.localCalls)
	require.EqualValues(t, 1, e.state(t).Attempt)
	require.Equal(t, []string{e.x.DeviceIDs[0].String(), e.x.DeviceIDs[1].String()}, got.DeviceIds)
	require.True(t, e.x.RequestTime.Equal(got.RequestTime.AsTime()))
	e.clk.Advance(10 * time.Minute)
	require.ErrorIs(t, e.poll(e.ctx, coordinatorLease{fail}, e), fail)
	require.EqualValues(t, 1, e.state(t).Attempt)
	require.NoError(t, e.poll(e.ctx, coordinatorLease{}, e))
	require.EqualValues(t, 2, e.state(t).Attempt)
	e.checkMessages(t, []int32{1, 2})
	for _, name := range e.stages[0] {
		require.NoError(t, e.report(name, 1, commonv1.ReportPurgeRequest_STATE_VERIFYING, false))
	}
	e.clk.Advance(20 * time.Minute)
	require.NoError(t, e.poll(e.ctx, coordinatorLease{}, e))
	require.EqualValues(t, 2, e.state(t).Attempt)
	e.clk.Advance(100 * time.Minute)
	require.NoError(t, e.poll(e.ctx, coordinatorLease{}, e))
	require.EqualValues(t, 3, e.state(t).Attempt)
	require.NoError(t, e.report("data", 1, commonv1.ReportPurgeRequest_STATE_BLOCKED, false))
	var wg sync.WaitGroup
	errs := make(chan error, 2*len(e.stages[0]))
	for _, svc := range e.stages[0] {
		for range 2 {
			wg.Go(func() { errs <- e.complete(svc, 1, false) })
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, "completed", e.state(t).State)
	require.NoError(t, e.report("data", 1, commonv1.ReportPurgeRequest_STATE_RUNNING, false))
	require.Equal(t, commonv1.ResolvePurgeResponse_STATE_COMPLETED, e.resolve(t, "data").State)
	require.True(t, errorx.IsReason(e.complete("data", 2, false), errorx.ReasonPurgeRoundMismatch))
	require.NoError(t, e.trim(e.ctx, coordinatorLease{}, e.clk.Now().Add(91*24*time.Hour)))
	require.Equal(t, "completed", e.state(t).State)
}

func (e *coordEnv) checkMessages(t *testing.T, attempts []int32) {
	t.Helper()
	var rows []struct {
		ID      uuid.UUID
		Payload []byte
		CEType  string `gorm:"column:ce_type"`
	}
	require.NoError(t, e.d.Gorm().WithContext(e.ctx).Raw(
		"SELECT id,payload,ce_type FROM mq_outbox WHERE tenant_id=? AND subject=? ORDER BY created_at",
		e.x.TenantID, "dom.device.device.purge_requested").Scan(&rows).Error)
	require.Len(t, rows, len(attempts))
	for i, row := range rows {
		var ev eventv1.DomainEvent
		require.NoError(t, proto.Unmarshal(row.Payload, &ev))
		require.Equal(t, row.ID.String(), ev.Id)
		require.Equal(t, "iot.device.device.purge_requested.v1", row.CEType)
		require.Equal(t, e.x.ID.String(), ev.AggregateId)
		require.Equal(t, "purge", ev.AggregateType)
		var p commonv1.PurgeRequestedPayload
		require.NoError(t, ev.Payload.UnmarshalTo(&p))
		require.Equal(t, e.x.ID.String(), p.PurgeId)
		require.Equal(t, attempts[i], p.Attempt)
	}
}

func testCoordinatorProduct(t *testing.T, e *coordEnv) {
	empty := false
	e.opts.ProductEmpty = func(_ context.Context, tenant, product uuid.UUID) (bool, error) {
		require.Equal(t, e.x.TenantID, tenant)
		require.Equal(t, e.x.ProductID, product)
		return empty, nil
	}
	e.create(t)
	require.Equal(t, commonv1.ResolvePurgeResponse_STATE_WAITING, e.resolve(t, "device").State)
	require.NoError(t, e.poll(e.ctx, coordinatorLease{}, e))
	require.Equal(t, "waiting", e.state(t).State)
	untouched := func() {
		t.Helper()
		before := e.state(t)
		for _, svc := range []string{"", "data"} {
			n, err := e.Reopen(e.ctx, e.clk.Now().Add(-time.Hour), svc)
			require.NoError(t, err)
			require.Zero(t, n, "设备没有归零的产品不能重开，否则会绕过归零检查")
			require.Equal(t, before, e.state(t))
		}
	}
	untouched()
	e.clk.Advance(24 * time.Hour)
	require.NoError(t, e.poll(e.ctx, coordinatorLease{}, e))
	require.Equal(t, "DEVICES_REMAIN", e.state(t).Reason)
	untouched()
	require.Error(t, e.Resume(e.ctx, e.x.TenantID, e.x.ID))
	empty = true
	e.clk.Advance(10 * time.Minute)
	require.NoError(t, e.poll(e.ctx, coordinatorLease{}, e))
	r := e.resolve(t, "device")
	require.Equal(t, commonv1.ResolvePurgeResponse_STATE_RUNNING, r.State)
	require.Equal(t, e.x.ProductID.String(), r.ProductId)
	require.Equal(t, e.x.ProductKey, r.ProductKey)
	require.True(t, errorx.IsReason(e.complete("product", 1, false), errorx.ReasonInvalidArgument))
	for _, svc := range e.stages[0] {
		require.NoError(t, e.complete(svc, 1, false))
	}
	require.Equal(t, commonv1.ResolvePurgeResponse_STATE_RUNNING, e.resolve(t, "product").State)
	require.NoError(t, e.complete("product", 1, false))
	require.Equal(t, "completed", e.state(t).State)
	since := e.clk.Now().Add(-time.Second)
	for round := int32(2); round < 4; round++ {
		n, err := e.Reopen(e.ctx, since, "product")
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Equal(t, 2, e.state(t).Stage)
		require.Equal(t, round, e.state(t).Round)
	}
	require.NoError(t, e.complete("product", 3, false))
	require.NoError(t, e.trim(e.ctx, coordinatorLease{}, e.clk.Now().Add(91*24*time.Hour)))
	_, err := e.ResolvePurge(e.ctx, &commonv1.ResolvePurgeRequest{TenantId: e.x.TenantID.String(), PurgeId: e.x.ID.String()})
	require.True(t, errorx.IsReason(err, errorx.ReasonPurgeNotFound))
	var count int
	require.NoError(t, e.d.Gorm().WithContext(e.ctx).Raw(
		"SELECT count(*) FROM purge_receipt WHERE tenant_id=?", e.x.TenantID).Row().Scan(&count))
	require.Zero(t, count)
}

func (e *coordEnv) finishRound(t *testing.T, round int32, missing string) {
	t.Helper()
	for _, group := range e.stages[:2] {
		for _, name := range group {
			require.NoError(t, e.complete(name, round, name != missing))
		}
	}
}

func testCoordinatorTenant(t *testing.T, e *coordEnv) {
	e.create(t)
	require.Equal(t, commonv1.ResolvePurgeResponse_STATE_WAITING, e.resolve(t, "iam").State)
	require.Error(t, e.complete("iam", 1, false))
	require.Error(t, e.complete("scheduler", 1, false))
	// 即使首轮每份回执均为零，也要再做一轮。
	e.finishRound(t, 1, "")
	require.EqualValues(t, 2, e.state(t).Round)
	err := e.complete("data", 1, true)
	var xe *errorx.Error
	require.ErrorAs(t, err, &xe)
	require.Equal(t, "2", xe.Metadata()["round"])
	// 第二轮丢计数、第三轮旧版参与方未提供字段，不能跨轮拼成证明。
	e.finishRound(t, 2, "data")
	require.EqualValues(t, 3, e.state(t).Round)
	e.finishRound(t, 3, "scheduler")
	require.Equal(t, "RESIDUE_RECURRING", e.state(t).Reason)
	require.NoError(t, e.complete("scheduler", 3, true))
	require.Equal(t, "suspended", e.state(t).State)
	require.NoError(t, e.Resume(e.ctx, e.x.TenantID, e.x.ID))
	require.EqualValues(t, 4, e.state(t).FirstRound)
	e.finishRound(t, 4, "")
	require.EqualValues(t, 5, e.state(t).Round)
	e.finishRound(t, 5, "")
	require.Equal(t, 3, e.state(t).Stage)
	require.Error(t, e.complete("iam", 5, true))
	fail := errors.New("保存证明失败")
	e.opts.CompleteTenant = func(ctx context.Context, id uuid.UUID, round int32) error {
		_, ok := e.d.Tx(ctx)
		require.True(t, ok)
		require.Equal(t, e.x.ID, id)
		require.EqualValues(t, 5, round)
		return fail
	}
	require.ErrorIs(t, e.complete("iam", 5, false), fail)
	require.Equal(t, commonv1.ResolvePurgeResponse_STATE_RUNNING, e.resolve(t, "iam").State)
	fail = nil
	require.NoError(t, e.complete("iam", 5, false))
	require.Equal(t, "completed", e.state(t).State)
}

func testCoordinatorReopen(t *testing.T, e *coordEnv) {
	e.create(t)
	reopen := func(since time.Time, svc string, want int) {
		t.Helper()
		n, err := e.Reopen(e.ctx, since, svc)
		require.NoError(t, err)
		require.Equal(t, want, n)
	}
	// 走到第二轮，data 在本轮还没有任何回执，它可能已经登记许可并删完外部存储。
	e.finishRound(t, 1, "")
	since := e.clk.Now()
	require.NoError(t, e.complete("pki", 2, true))
	e.clk.Advance(time.Minute)
	reopen(since, "pki", 0) // 备份时刻之前已完成本轮，备份里有它的结果。
	require.EqualValues(t, 2, e.state(t).Round)
	reopen(since, "data", 1)
	require.EqualValues(t, 3, e.state(t).FirstRound)
	require.Equal(t, commonv1.ResolvePurgeResponse_STATE_COMPLETED, e.resolve(t, "pki").State)
	require.Equal(t, commonv1.ResolvePurgeResponse_STATE_RUNNING, e.resolve(t, "data").State)
	// 进度早于备份时刻的同样选中，许可登记和删除可能都在备份之后。重复执行只多用一个轮次，沿用的回执不丢。
	require.NoError(t, e.report("data", 3, commonv1.ReportPurgeRequest_STATE_RUNNING, false))
	e.clk.Advance(time.Minute)
	reopen(e.clk.Now(), "data", 1)
	require.EqualValues(t, 4, e.state(t).FirstRound)
	require.Equal(t, commonv1.ResolvePurgeResponse_STATE_COMPLETED, e.resolve(t, "pki").State)
	// 新的首轮即使全部报零也不能签发，要再有一整轮零删除。
	e.finishRound(t, 4, "")
	require.Equal(t, 1, e.state(t).Stage)
	e.finishRound(t, 5, "pki")
	require.EqualValues(t, 6, e.state(t).Round)
	// 挂起的清理，备份时刻之前已完成本轮的参与方不选，其余选中。
	e.finishRound(t, 6, "pki")
	require.Equal(t, "suspended", e.state(t).State)
	reopen(e.clk.Now(), "data", 0)
	reopen(since, "data", 1)
	require.Equal(t, "running", e.state(t).State)
	require.Empty(t, e.state(t).Reason)
	// 其他参与方沿用上一轮的回执，只等 data。首轮不作证明，还要再做一整轮。
	require.NoError(t, e.complete("data", 7, true))
	require.Equal(t, 2, e.state(t).Stage)
	e.clk.Advance(e.opts.Config.ResendMin) // 阶段 2 全部沿用旧回执，由下一次轮询推进。
	require.NoError(t, e.poll(e.ctx, coordinatorLease{}, e))
	require.EqualValues(t, 8, e.state(t).Round)
	e.finishRound(t, 8, "")
	require.Equal(t, 3, e.state(t).Stage)
	require.NoError(t, e.complete("iam", 8, false))
	require.Equal(t, "completed", e.state(t).State)
	reopen(e.clk.Now(), "", 0) // 备份之前已经完成。
	reopen(since, "", 1)
	require.EqualValues(t, 9, e.state(t).FirstRound)
	require.Equal(t, commonv1.ResolvePurgeResponse_STATE_RUNNING, e.resolve(t, "pki").State)
	reopen(since, "", 1)
	require.EqualValues(t, 10, e.state(t).FirstRound)
}
