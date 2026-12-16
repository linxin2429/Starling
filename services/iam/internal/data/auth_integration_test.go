//go:build integration

package data_test

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
)

// ShareTenant（FOR SHARE）与 LockTenantRow（FOR UPDATE，DisableTenant）互斥：持有共享锁期间排他锁等待，提交后继续。
func TestAuthRepoShareTenantBlocksLockTenantRow(t *testing.T) {
	u := newUserEnv(t)
	auth, tenants := data.NewAuthRepo(u.data), data.NewTenantRepo(u.data)
	ctx := t.Context()

	held := make(chan struct{})
	release, open := holdGate(t)
	holder := goTx(ctx, u, func(ctx context.Context) error {
		defer close(held)
		got, err := auth.ShareTenant(ctx, u.tenant)
		if err != nil {
			return err
		}
		if got.ID != u.tenant || !got.Active() {
			return assert.AnError
		}
		held <- struct{}{}
		<-release
		return nil
	})
	<-held
	locked := make(chan struct{})
	waiter := goTx(ctx, u, func(ctx context.Context) error {
		_, err := tenants.LockTenantRow(ctx, u.tenant)
		close(locked)
		return err
	})
	waitForLockWaiter(t, u)
	select {
	case <-locked:
		t.Fatal("FOR UPDATE 不应在 FOR SHARE 释放前取得")
	default:
	}
	// 共享锁之间不互斥：另一个登录事务可同时取得 FOR SHARE。
	require.NoError(t, u.run(ctx, func(ctx context.Context) error {
		_, err := auth.ShareTenant(ctx, u.tenant)
		return err
	}))
	open()
	require.NoError(t, <-holder)
	require.NoError(t, <-waiter)

	missing := idgen.New()
	err := u.run(ctx, func(ctx context.Context) error {
		_, err := auth.ShareTenant(ctx, missing)
		return err
	})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
	assert.Equal(t, missing.String(), errorx.From(err).Metadata()["tenant_id"])
	_, err = auth.ShareTenant(ctx, u.tenant)
	require.Error(t, err, "必须在事务内调用")
}

func TestAuthRepoRecordLoginFailure(t *testing.T) {
	u := newUserEnv(t)
	auth := data.NewAuthRepo(u.data)
	x := u.newUser("alice", uuid.Nil, "system:iam")
	gone := u.newUser("gone", uuid.Nil, "system:iam")
	u.insert(t, x, gone)
	before, err := u.get(t, x.ID)
	require.NoError(t, err)
	p := biz.LockoutPolicy{MaxFailures: 3, FailureWindow: 15 * time.Minute, LockDuration: 30 * time.Minute}

	fail := func(id uuid.UUID, now time.Time) *time.Time {
		t.Helper()
		var until *time.Time
		require.NoError(t, u.run(t.Context(), func(ctx context.Context) error {
			var err error
			until, err = auth.RecordLoginFailure(ctx, u.tenant, id, now, p)
			return err
		}))
		return until
	}
	state := func() (int, *time.Time, *time.Time) {
		t.Helper()
		got, err := u.get(t, x.ID)
		require.NoError(t, err)
		assert.Equal(t, before.Revision, got.Revision, "认证列不递增 revision")
		assert.True(t, before.UpdatedAt.Equal(got.UpdatedAt), "不改 updated_at")
		assert.Equal(t, before.UpdatedBy, got.UpdatedBy, "不改 updated_by")
		checkPair(t, u, failurePair, x.ID, int32(got.FailedLoginCount), new(int64(got.FailedLoginCount)))
		return got.FailedLoginCount, got.FailedWindowStart, got.LockedUntil
	}

	t0 := testNow
	assert.Nil(t, fail(x.ID, t0))
	n, start, locked := state()
	assert.Equal(t, 1, n)
	require.NotNil(t, start)
	assert.True(t, start.Equal(t0))
	assert.Nil(t, locked)

	assert.Nil(t, fail(x.ID, t0.Add(time.Minute)))
	n, start, _ = state()
	assert.Equal(t, 2, n, "窗口内累加")
	assert.True(t, start.Equal(t0), "窗口起点不变")

	t1 := t0.Add(p.FailureWindow) // 起点 + 窗口：窗口已结束
	assert.Nil(t, fail(x.ID, t1))
	n, start, _ = state()
	assert.Equal(t, 1, n, "窗口外重置为 1")
	assert.True(t, start.Equal(t1), "以本次时间作为新窗口起点")

	assert.Nil(t, fail(x.ID, t1.Add(time.Second)))
	t2 := t1.Add(2 * time.Second)
	until := fail(x.ID, t2)
	require.NotNil(t, until, "达到上限写锁定")
	assert.True(t, until.Equal(t2.Add(p.LockDuration)))
	n, start, locked = state()
	assert.Equal(t, 0, n, "锁定时清零计数")
	assert.Nil(t, start)
	require.NotNil(t, locked)
	assert.True(t, locked.Equal(*until))

	assert.Nil(t, fail(x.ID, t2.Add(time.Minute)), "锁定期内不修改")
	n, _, locked = state()
	assert.Equal(t, 0, n, "锁定期内不计数")
	assert.True(t, locked.Equal(*until), "不延长锁定")

	assert.Nil(t, fail(x.ID, *until), "锁定到期后重新计数")
	n, _, _ = state()
	assert.Equal(t, 1, n)

	u.exec(t, "UPDATE iam_user SET deleted_at = ? WHERE id = ?", testNow, gone.ID)
	assert.Nil(t, fail(gone.ID, t0), "已删除用户不修改")
	var count int
	require.NoError(t, u.run(t.Context(), func(ctx context.Context) error {
		return u.d.App.Conn(ctx).Raw("SELECT failed_login_count FROM iam_user WHERE id = ?", gone.ID).Row().Scan(&count)
	}))
	assert.Zero(t, count)

	// 上限为 1：第一次失败即锁定。
	p.MaxFailures = 1
	y := u.newUser("bob", uuid.Nil, "system:iam")
	u.insert(t, y)
	require.NotNil(t, fail(y.ID, t0))
}

func TestAuthRepoRecordLoginSuccess(t *testing.T) {
	u := newUserEnv(t)
	auth := data.NewAuthRepo(u.data)
	x := u.newUser("alice", uuid.Nil, "system:iam")
	u.insert(t, x)
	before, err := u.get(t, x.ID)
	require.NoError(t, err)
	u.exec(t, "UPDATE iam_user SET failed_login_count = 2, failed_window_start = ?, locked_until = ? WHERE id = ?",
		testNow.Add(-time.Hour), testNow.Add(-time.Minute), x.ID)

	success := func(now time.Time, ip netip.Addr, rehash string) *biz.User {
		t.Helper()
		require.NoError(t, u.run(t.Context(), func(ctx context.Context) error {
			return auth.RecordLoginSuccess(ctx, u.tenant, x.ID, now, ip, rehash)
		}))
		got, err := u.get(t, x.ID)
		require.NoError(t, err)
		assert.Equal(t, before.Revision, got.Revision, "不递增 revision")
		assert.True(t, before.UpdatedAt.Equal(got.UpdatedAt), "不改 updated_at")
		assert.Equal(t, before.UpdatedBy, got.UpdatedBy, "不改 updated_by")
		return got
	}

	ip := netip.MustParseAddr("192.0.2.10")
	got := success(testNow, ip, "")
	assert.Zero(t, got.FailedLoginCount)
	assert.Nil(t, got.FailedWindowStart)
	assert.Nil(t, got.LockedUntil, "清除已过期的锁定")
	require.NotNil(t, got.LastLoginAt)
	assert.True(t, got.LastLoginAt.Equal(testNow))
	assert.Equal(t, ip, got.LastLoginIP)
	assert.Equal(t, x.PasswordHash, got.PasswordHash, "rehash 为空不改口令哈希")

	v6 := netip.MustParseAddr("2001:db8::1")
	got = success(testNow.Add(time.Minute), v6, "$argon2id$new")
	assert.Equal(t, "$argon2id$new", got.PasswordHash, "rehash 写回")
	assert.Equal(t, v6, got.LastLoginIP)
	assert.Equal(t, x.PasswordHistory, got.PasswordHistory, "rehash 不改历史")

	got = success(testNow.Add(2*time.Minute), netip.Addr{}, "")
	assert.False(t, got.LastLoginIP.IsValid(), "无效 IP 写 NULL")
	assert.True(t, got.LastLoginAt.Equal(testNow.Add(2*time.Minute)))
}
