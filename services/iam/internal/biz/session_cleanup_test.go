package biz_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

// 会话清理的测试环境（标识符带 session 前缀）。

var (
	sessionCleanupNow       = time.Date(2026, 11, 28, 3, 0, 0, 0, time.UTC)
	sessionCleanupRetention = 30 * 24 * time.Hour
	sessionCleanupT1        = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000001a1")
	sessionCleanupT2        = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000001a2")
	sessionCleanupT3        = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000001a3")
	errSessionCleanupBoom   = errors.New("boom")
)

type sessionCleanupEnv struct {
	tx      *fakeTx
	tenants *mock.MockTenantReader
	repo    *mock.MockSessionCleanupRepo
	metrics *countingMetrics
	c       *biz.SessionCleaner
	// guards 为 guard 被调用的次数；guardErr 在第 failAt 次调用时返回（0 表示不失败）。
	guards   int
	failAt   int
	guardErr error
}

func newSessionCleanupEnv(t *testing.T, withMetrics bool) *sessionCleanupEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &sessionCleanupEnv{
		tx: &fakeTx{}, tenants: mock.NewMockTenantReader(ctrl), repo: mock.NewMockSessionCleanupRepo(ctrl),
		metrics: newCountingMetrics(),
	}
	deps := biz.SessionCleanerDeps{
		Tx: e.tx, Tenants: e.tenants, Repo: e.repo, Clock: clock.NewFake(sessionCleanupNow),
		RetentionAfterEnd: sessionCleanupRetention,
	}
	if withMetrics {
		deps.Metrics = e.metrics
	}
	e.c = biz.NewSessionCleaner(deps)
	return e
}

// guard 是传给 RunOnce 的租约校验替身：断言以 system:iam 执行并计数。
func (e *sessionCleanupEnv) guard(t *testing.T) func(context.Context) error {
	return func(ctx context.Context) error {
		assert.Equal(t, "system:iam", biz.CreatedBy(ctx))
		e.guards++
		if e.guards == e.failAt {
			return e.guardErr
		}
		return nil
	}
}

// tenantsAre 登记租户遍历（一页，少于 500 个即结束）。
func (e *sessionCleanupEnv) tenantsAre(ids ...uuid.UUID) {
	e.tenants.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, 500).Return(ids, nil)
}

// tenant 登记读取租户；snb 非 nil 表示租户曾被停用。
func (e *sessionCleanupEnv) tenant(id uuid.UUID, snb *time.Time) *gomock.Call {
	return e.tenants.EXPECT().GetTenant(gomock.Any(), id).
		Return(&biz.Tenant{ID: id, State: biz.TenantActive, SessionsNotBefore: snb}, nil)
}

// quiet 登记租户 id 的后两步各一批、都没有行。
func (e *sessionCleanupEnv) quiet(id uuid.UUID) {
	e.repo.EXPECT().MarkExpired(gomock.Any(), id, sessionCleanupNow, 5000).Return(0, nil)
	e.repo.EXPECT().DeleteEnded(gomock.Any(), id, sessionCleanupNow.Add(-sessionCleanupRetention), 5000).Return(0, nil)
}

// TestSessionCleanerSteps 断言每个租户依次执行三步、每批一个租户事务且之前校验租约、满批继续下一批：停用过的租户
// 按 sessions_not_before + 5 秒余量吊销（计指标 tenant_disabled）、过期会话落库、删除结束超过保留期的会话；
// 未停用过的租户跳过第一步；操作者为 system:iam。
func TestSessionCleanerSteps(t *testing.T) {
	t.Parallel()
	e := newSessionCleanupEnv(t, true)
	snb := sessionCleanupNow.Add(-time.Hour)
	endedBefore := sessionCleanupNow.Add(-sessionCleanupRetention)
	e.tenantsAre(sessionCleanupT1, sessionCleanupT2)
	gomock.InOrder(
		e.tenant(sessionCleanupT1, &snb),
		e.repo.EXPECT().RevokeCreatedBefore(gomock.Any(), sessionCleanupT1, snb.Add(5*time.Second), sessionCleanupNow,
			5000).DoAndReturn(func(ctx context.Context, _ uuid.UUID, _, _ time.Time, _ int) (int, error) {
			assert.Equal(t, "system:iam", biz.CreatedBy(ctx), "updated_by 为 system:iam")
			return 5000, nil
		}),
		e.repo.EXPECT().RevokeCreatedBefore(gomock.Any(), sessionCleanupT1, snb.Add(5*time.Second), sessionCleanupNow,
			5000).Return(1000, nil),
		e.repo.EXPECT().MarkExpired(gomock.Any(), sessionCleanupT1, sessionCleanupNow, 5000).Return(3, nil),
		e.repo.EXPECT().DeleteEnded(gomock.Any(), sessionCleanupT1, endedBefore, 5000).Return(5000, nil),
		e.repo.EXPECT().DeleteEnded(gomock.Any(), sessionCleanupT1, endedBefore, 5000).Return(0, nil),
		e.tenant(sessionCleanupT2, nil),
		e.repo.EXPECT().MarkExpired(gomock.Any(), sessionCleanupT2, sessionCleanupNow, 5000).Return(0, nil),
		e.repo.EXPECT().DeleteEnded(gomock.Any(), sessionCleanupT2, endedBefore, 5000).Return(0, nil),
	)

	stats, err := e.c.RunOnce(t.Context(), e.guard(t))
	require.NoError(t, err)
	assert.Equal(t, biz.SessionCleanupStats{Revoked: 6000, Expired: 3, Deleted: 5000}, stats)
	assert.True(t, stats.Changed())
	assert.Equal(t, map[string]int{"tenant_disabled": 6000}, e.metrics.revoked)
	assert.Equal(t, 7, e.guards, "每批之前校验一次")
	assert.Equal(t, []uuid.UUID{
		sessionCleanupT1, sessionCleanupT1, sessionCleanupT1, sessionCleanupT1, sessionCleanupT1,
		sessionCleanupT2, sessionCleanupT2,
	}, e.tx.tenants, "每批一个租户事务")
}

// TestSessionCleanerNoChanges 断言没有可清理的会话时不计指标、Changed 为假；Metrics 为 nil 时可用。
func TestSessionCleanerNoChanges(t *testing.T) {
	t.Parallel()
	e := newSessionCleanupEnv(t, false)
	snb := sessionCleanupNow.Add(-time.Hour)
	e.tenantsAre(sessionCleanupT1)
	e.tenant(sessionCleanupT1, &snb)
	e.repo.EXPECT().RevokeCreatedBefore(gomock.Any(), sessionCleanupT1, gomock.Any(), gomock.Any(), 5000).Return(0, nil)
	e.quiet(sessionCleanupT1)
	stats, err := e.c.RunOnce(t.Context(), e.guard(t))
	require.NoError(t, err)
	assert.Equal(t, biz.SessionCleanupStats{}, stats)
	assert.False(t, stats.Changed())
}

// TestSessionCleanerGuard 断言 guard 出错立即结束本轮并返回该错误：当前租户的后续批次与后续租户都不再处理，
// 不计入失败租户；已提交批次的统计保留。
func TestSessionCleanerGuard(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		failAt int
		setup  func(e *sessionCleanupEnv)
		want   biz.SessionCleanupStats
	}{
		{name: "第一批之前", failAt: 1, setup: func(e *sessionCleanupEnv) { e.tenant(sessionCleanupT1, nil) }},
		{
			name: "租户内第二步之前", failAt: 2,
			setup: func(e *sessionCleanupEnv) {
				e.tenant(sessionCleanupT1, nil)
				e.repo.EXPECT().MarkExpired(gomock.Any(), sessionCleanupT1, sessionCleanupNow, 5000).Return(4, nil)
			},
			want: biz.SessionCleanupStats{Expired: 4},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newSessionCleanupEnv(t, true)
			e.failAt, e.guardErr = tc.failAt, errSessionCleanupBoom
			e.tenantsAre(sessionCleanupT1, sessionCleanupT2)
			tc.setup(e)
			stats, err := e.c.RunOnce(t.Context(), e.guard(t))
			require.ErrorIs(t, err, errSessionCleanupBoom)
			assert.Equal(t, tc.want, stats)
			assert.Equal(t, tc.failAt, e.guards)
		})
	}
}

// TestSessionCleanerTenantFailures 断言租户级错误（读租户、某一步的事务）计入 FailedTenants 并继续下一个租户，
// 返回最后一个租户错误（含租户 ID）。
func TestSessionCleanerTenantFailures(t *testing.T) {
	t.Parallel()
	e := newSessionCleanupEnv(t, true)
	e.tenantsAre(sessionCleanupT1, sessionCleanupT2, sessionCleanupT3)
	e.tenants.EXPECT().GetTenant(gomock.Any(), sessionCleanupT1).Return(nil, errSessionCleanupBoom)
	e.tenant(sessionCleanupT2, nil)
	e.repo.EXPECT().MarkExpired(gomock.Any(), sessionCleanupT2, sessionCleanupNow, 5000).
		Return(0, errSessionCleanupBoom)
	e.tenant(sessionCleanupT3, nil)
	e.repo.EXPECT().MarkExpired(gomock.Any(), sessionCleanupT3, sessionCleanupNow, 5000).Return(2, nil)
	e.repo.EXPECT().DeleteEnded(gomock.Any(), sessionCleanupT3, gomock.Any(), 5000).Return(1, nil)

	stats, err := e.c.RunOnce(t.Context(), e.guard(t))
	require.ErrorIs(t, err, errSessionCleanupBoom)
	assert.Contains(t, err.Error(), sessionCleanupT2.String(), "最后一个失败租户的 ID")
	assert.Equal(t, biz.SessionCleanupStats{Expired: 2, Deleted: 1, FailedTenants: 2}, stats)

	// 遍历租户失败原样返回。
	e.tenants.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, 500).Return(nil, errSessionCleanupBoom)
	_, err = e.c.RunOnce(t.Context(), e.guard(t))
	require.ErrorIs(t, err, errSessionCleanupBoom)
}

// TestSessionCleanerCanceled 断言 ctx 取消（失去 leader 或进程退出）不是失败：返回 nil 错误，不计入失败租户。
func TestSessionCleanerCanceled(t *testing.T) {
	t.Parallel()

	t.Run("开始前已取消", func(t *testing.T) {
		t.Parallel()
		e := newSessionCleanupEnv(t, true)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		e.tenantsAre(sessionCleanupT1)
		stats, err := e.c.RunOnce(ctx, e.guard(t))
		require.NoError(t, err)
		assert.Equal(t, biz.SessionCleanupStats{}, stats)
		assert.Zero(t, e.guards)
	})
	t.Run("租约校验时取消", func(t *testing.T) {
		t.Parallel()
		e := newSessionCleanupEnv(t, true)
		ctx, cancel := context.WithCancel(t.Context())
		e.tenantsAre(sessionCleanupT1, sessionCleanupT2)
		e.tenant(sessionCleanupT1, nil)
		stats, err := e.c.RunOnce(ctx, func(ctx context.Context) error {
			cancel()
			return ctx.Err()
		})
		require.NoError(t, err)
		assert.Equal(t, biz.SessionCleanupStats{}, stats)
	})
	t.Run("事务因取消失败", func(t *testing.T) {
		t.Parallel()
		e := newSessionCleanupEnv(t, true)
		ctx, cancel := context.WithCancel(t.Context())
		e.tenantsAre(sessionCleanupT1, sessionCleanupT2)
		e.tenant(sessionCleanupT1, nil)
		e.repo.EXPECT().MarkExpired(gomock.Any(), sessionCleanupT1, sessionCleanupNow, 5000).DoAndReturn(
			func(ctx context.Context, _ uuid.UUID, _ time.Time, _ int) (int, error) {
				cancel()
				return 0, ctx.Err()
			})
		stats, err := e.c.RunOnce(ctx, e.guard(t))
		require.NoError(t, err)
		assert.Equal(t, biz.SessionCleanupStats{}, stats, "中断不计入失败租户，也不再处理后续租户")
	})
}
