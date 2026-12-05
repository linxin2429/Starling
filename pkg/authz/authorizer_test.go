package authz

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// fakeProvider 按 "租户/角色" 返回固定权限，并统计调用次数。
type fakeProvider struct {
	mu      sync.Mutex
	grants  map[string]Grant
	errs    map[string]error
	version int64
	calls   atomic.Int64
	gate    chan struct{} // 非 nil 时加载会阻塞到通道关闭
}

func newFakeProvider() *fakeProvider {
	return &fakeProvider{
		grants: map[string]Grant{
			"t1/viewer":   {Permissions: []string{"device:*:read"}},
			"t1/operator": {Permissions: []string{"device:device:update", "device:device:read"}},
			"t1/admin":    {Permissions: []string{"*"}},
			"t1/broken":   {Permissions: []string{"device:read"}},
			"t2/viewer":   {Permissions: []string{"product:*:read"}},
		},
		errs: map[string]error{},
	}
}

func (f *fakeProvider) RolePermissions(ctx context.Context, tenantID, role string) (Grant, error) {
	f.calls.Add(1)
	if f.gate != nil {
		select {
		case <-f.gate:
		case <-ctx.Done():
			return Grant{}, ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.errs[tenantID+"/"+role]; err != nil {
		return Grant{}, err
	}
	g, ok := f.grants[tenantID+"/"+role]
	if !ok {
		return Grant{}, errorx.NotFound(errorx.ReasonNotFound, "角色不存在")
	}
	g.Version = f.version
	return g, nil
}

func (f *fakeProvider) set(key string, g Grant) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.grants[key] = g
}

func (f *fakeProvider) setVersion(v int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.version = v
}

func user(tenant string, roles ...string) *principal.Principal {
	return &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: tenant, Roles: roles}
}

func TestAuthorizeByPrincipalType(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		p      *principal.Principal
		perm   string
		opts   []Option
		code   errorx.Code
		reason string
	}{
		{name: "user_wildcard_allow", p: user("t1", "viewer"), perm: "device:deviceGroup:read"},
		{
			name: "user_deny", p: user("t1", "viewer"), perm: "device:device:update",
			code: errorx.CodePermissionDenied, reason: errorx.ReasonPermissionDenied,
		},
		{name: "user_role_union", p: user("t1", "viewer", "operator"), perm: "device:device:update"},
		{name: "user_admin_role", p: user("t1", "admin"), perm: "iam:user:delete"},
		{
			name: "user_unknown_role", p: user("t1", "ghost"), perm: "device:device:read",
			code: errorx.CodePermissionDenied,
		},
		{name: "user_no_roles", p: user("t1"), perm: "device:device:read", code: errorx.CodePermissionDenied},
		{
			name: "user_other_tenant_role", p: user("t2", "viewer"), perm: "device:device:read",
			code: errorx.CodePermissionDenied,
		},
		{
			name: "user_without_tenant", p: user("", "admin"), perm: "device:device:read",
			code: errorx.CodePermissionDenied,
		},
		{
			name: "platform_admin_bypass", perm: "iam:tenant:delete",
			p: &principal.Principal{Type: principal.TypeUser, PlatformAdmin: true},
		},
		{
			name: "platform_admin_bypass_disabled", perm: "iam:tenant:delete", opts: []Option{WithoutPlatformAdminBypass()},
			p:    &principal.Principal{Type: principal.TypeUser, PlatformAdmin: true, TenantID: "t1", Roles: []string{"viewer"}},
			code: errorx.CodePermissionDenied,
		},
		{
			name: "app_admin_flag_not_bypass", perm: "iam:tenant:delete",
			p: &principal.Principal{
				Type: principal.TypeApp, PlatformAdmin: true, TenantID: "t1",
				Roles: []string{"admin"}, Scopes: []string{"device:*:*"},
			},
			code: errorx.CodePermissionDenied,
		},
		{
			name: "app_intersection_allow", perm: "device:device:read",
			p: &principal.Principal{
				Type: principal.TypeApp, TenantID: "t1", Roles: []string{"admin"}, Scopes: []string{"device:*:read"},
			},
		},
		{
			name: "app_scope_excludes", perm: "device:device:update",
			p: &principal.Principal{
				Type: principal.TypeApp, TenantID: "t1", Roles: []string{"admin"}, Scopes: []string{"device:*:read"},
			},
			code: errorx.CodePermissionDenied,
		},
		{
			name: "app_role_excludes", perm: "device:device:update",
			p: &principal.Principal{
				Type: principal.TypeApp, TenantID: "t1", Roles: []string{"viewer"}, Scopes: []string{"*"},
			},
			code: errorx.CodePermissionDenied,
		},
		{
			name: "app_without_scopes", perm: "device:device:read",
			p:    &principal.Principal{Type: principal.TypeApp, TenantID: "t1", Roles: []string{"admin"}},
			code: errorx.CodePermissionDenied,
		},
		{
			name: "app_invalid_scope", perm: "device:device:read",
			p: &principal.Principal{
				Type: principal.TypeApp, TenantID: "t1", Roles: []string{"admin"}, Scopes: []string{"bad"},
			},
			code: errorx.CodeUnauthenticated,
		},
		{name: "service_trusted", perm: "device:device:delete", p: &principal.Principal{Type: principal.TypeService}},
		{
			name: "service_strict", perm: "device:device:delete", opts: []Option{WithStrictServiceScopes()},
			p: &principal.Principal{Type: principal.TypeService}, code: errorx.CodePermissionDenied,
		},
		{
			name: "service_scopes_allow", perm: "device:device:read",
			p: &principal.Principal{Type: principal.TypeService, Scopes: []string{"device:*:read"}},
		},
		{
			name: "service_scopes_deny", perm: "device:device:delete",
			p:    &principal.Principal{Type: principal.TypeService, Scopes: []string{"device:*:read"}},
			code: errorx.CodePermissionDenied,
		},
		{
			name: "service_invalid_scope", perm: "device:device:read",
			p:    &principal.Principal{Type: principal.TypeService, Scopes: []string{"x"}},
			code: errorx.CodeUnauthenticated,
		},
		{
			name: "device_denied", perm: "device:device:read",
			p:    &principal.Principal{Type: principal.TypeDevice, TenantID: "t1", Roles: []string{"admin"}},
			code: errorx.CodePermissionDenied,
		},
		{name: "nil_principal", perm: "device:device:read", code: errorx.CodeUnauthenticated},
		{name: "invalid_permission", p: user("t1", "admin"), perm: "device:*:read", code: errorx.CodeInternal},
		{name: "broken_role_data", p: user("t1", "broken"), perm: "device:device:read", code: errorx.CodeInternal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			a := New(newFakeProvider(), tt.opts...)
			err := a.Authorize(t.Context(), tt.p, tt.perm)
			if tt.code == errorx.CodeOK {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Equal(t, tt.code, errorx.CodeOf(err), err.Error())
			if tt.reason != "" {
				assert.Equal(t, tt.reason, errorx.ReasonOf(err))
			}
		})
	}
}

func TestDeniedMetadata(t *testing.T) {
	t.Parallel()
	a := New(newFakeProvider())
	err := a.Authorize(t.Context(), user("t1", "viewer"), "device:device:delete")
	require.ErrorIs(t, err, ErrDenied)
	md := errorx.From(err).Metadata()
	assert.Equal(t, "device:device:delete", md["permission"])
	assert.Equal(t, "role", md["check"])
}

func TestCacheKeyedByTenantRoleVersion(t *testing.T) {
	t.Parallel()
	fp := newFakeProvider()
	fp.setVersion(1)
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	a := New(fp, WithClock(clk), WithCacheTTL(time.Minute))
	p := user("t1", "operator")
	p.PermVersion = 1

	for range 3 {
		require.NoError(t, a.Authorize(t.Context(), p, "device:device:update"))
	}
	assert.Equal(t, int64(1), fp.calls.Load(), "同一 租户+角色+版本 只加载一次")
	p3 := user("t2", "viewer")
	p3.PermVersion = 1
	require.NoError(t, a.Authorize(t.Context(), p3, "product:product:read"))

	// 权限变更：iam 中的数据与版本同时更新。本副本尚未观测到新版本（未订阅变更事件）时，旧令牌仍命中旧缓存。
	fp.set("t1/operator", Grant{Permissions: []string{"device:device:read"}})
	fp.setVersion(2)
	require.NoError(t, a.Authorize(t.Context(), p, "device:device:update"), "未观测到新版本前沿用缓存")

	// 新令牌（pv=2）触发加载，本副本观测到版本 2。
	p2 := user("t1", "operator")
	p2.PermVersion = 2
	err := a.Authorize(t.Context(), p2, "device:device:update")
	require.ErrorIs(t, err, ErrDenied, "新版本令牌按新权限判定")
	assert.Equal(t, int64(3), fp.calls.Load())

	// 旧令牌即使缓存仍在也立即失效，且不再访问提供方（版本记录充当负缓存）。
	err = a.Authorize(t.Context(), p, "device:device:update")
	require.ErrorIs(t, err, ErrStalePermission)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	assert.Equal(t, "TOKEN_REFRESH_REQUIRED", errorx.ReasonOf(err), "客户端据此刷新令牌后重试")
	assert.Equal(t, map[string]string{"perm_version": "1"}, errorx.From(err).Metadata(), "携带令牌中的权限版本（契约见 errors.proto）")
	assert.NotErrorIs(t, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "x"), ErrStalePermission,
		"普通的未认证错误不得被当作权限陈旧")
	old := user("t1", "viewer", "operator")
	old.PermVersion = 1
	require.ErrorIs(t, a.Authorize(t.Context(), old, "device:device:read"), ErrStalePermission)
	assert.Equal(t, int64(3), fp.calls.Load(), "旧令牌不再打到提供方")

	// 其他租户的版本记录互不影响（t2 仍命中自己的缓存）。
	require.NoError(t, a.Authorize(t.Context(), p3, "product:product:read"))
}

func TestStaleOnLoad(t *testing.T) {
	t.Parallel()
	fp := newFakeProvider()
	fp.setVersion(3)
	a := New(fp)
	p := user("t1", "viewer")
	p.PermVersion = 2
	err := a.Authorize(t.Context(), p, "device:device:read")
	require.ErrorIs(t, err, ErrStalePermission)
	assert.Equal(t, map[string]string{"perm_version": "2"}, errorx.From(err).Metadata(), "加载时判定落后同样携带令牌中的权限版本")
	require.ErrorIs(t, a.Authorize(t.Context(), p, "device:device:read"), ErrStalePermission)
	assert.Equal(t, int64(1), fp.calls.Load(), "第二次直接按已观测版本拒绝")
}

func TestObserveVersion(t *testing.T) {
	t.Parallel()
	fp := newFakeProvider()
	fp.setVersion(1)
	a := New(fp)
	ctx := t.Context()
	p := user("t1", "viewer")
	p.PermVersion = 1
	require.NoError(t, a.Authorize(ctx, p, "device:device:read"))

	// 权限变更事件携带新版本：旧令牌立即失效，且缓存被清除。
	a.ObserveVersion("t1", 2)
	require.ErrorIs(t, a.Authorize(ctx, p, "device:device:read"), ErrStalePermission)
	assert.Equal(t, int64(1), fp.calls.Load())

	// 版本只增不减；空租户、非正版本被忽略。
	a.ObserveVersion("t1", 1)
	a.ObserveVersion("", 9)
	a.ObserveVersion("t2", 0)
	require.ErrorIs(t, a.Authorize(ctx, p, "device:device:read"), ErrStalePermission)

	// Invalidate 只清缓存，不清版本记录。
	a.Invalidate("t1")
	require.ErrorIs(t, a.Authorize(ctx, p, "device:device:read"), ErrStalePermission)

	// 新版本令牌正常加载（提供方已同步到版本 2）。
	fp.setVersion(2)
	p2 := user("t1", "viewer")
	p2.PermVersion = 2
	require.NoError(t, a.Authorize(ctx, p2, "device:device:read"))

	// Purge 清空版本记录后，旧令牌重新以提供方的版本为准。
	a.Purge()
	fp.setVersion(1)
	require.NoError(t, a.Authorize(ctx, p, "device:device:read"))
}

func TestVersionLagging(t *testing.T) {
	t.Parallel()
	fp := newFakeProvider()
	fp.setVersion(3)
	a := New(fp)
	p := user("t1", "viewer")
	p.PermVersion = 5
	err := a.Authorize(t.Context(), p, "device:device:read")
	require.ErrorIs(t, err, ErrPermissionNotSynced)
	assert.True(t, errorx.CodeOf(err).Retryable())

	err = a.Authorize(t.Context(), p, "device:device:read")
	require.ErrorIs(t, err, ErrPermissionNotSynced)
	assert.Equal(t, int64(2), fp.calls.Load(), "不一致的结果不写缓存")

	fp.setVersion(0) // 提供方不支持版本时不比较
	require.NoError(t, a.Authorize(t.Context(), p, "device:device:read"))
}

func TestProviderErrors(t *testing.T) {
	t.Parallel()
	fp := newFakeProvider()
	fp.errs["t1/viewer"] = errors.New("连接被拒绝")
	fp.errs["t1/flaky"] = errorx.Unauthenticated(errorx.ReasonUnauthenticated, "服务令牌过期")
	a := New(fp)

	err := a.Authorize(t.Context(), user("t1", "viewer"), "device:device:read")
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	err = a.Authorize(t.Context(), user("t1", "flaky"), "device:device:read")
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err), "提供方自身的认证错误不透传")

	require.NoError(t, a.Authorize(t.Context(), user("t1", "viewer", "operator"), "device:device:read"),
		"其他角色已授予时忽略加载失败")
	err = a.Authorize(t.Context(), user("t1", "viewer", "operator"), "device:device:delete")
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err), "无法确认时 fail closed 并返回加载错误")

	err = New(nil).Authorize(t.Context(), user("t1", "viewer"), "device:device:read")
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))

	f := RoleProviderFunc(func(context.Context, string, string) (Grant, error) {
		return Grant{Permissions: []string{"*"}}, nil
	})
	require.NoError(t, New(f).Authorize(t.Context(), user("t9", "any"), "x:y:z"))
}

func TestDuplicateRolesLoadedOnce(t *testing.T) {
	t.Parallel()
	fp := newFakeProvider()
	a := New(fp)
	err := a.Authorize(t.Context(), user("t1", "viewer", "viewer", ""), "device:device:delete")
	require.ErrorIs(t, err, ErrDenied)
	assert.Equal(t, int64(1), fp.calls.Load())
}

// waitingAuthorizer 返回一个授权器及计数器：计数器记录已加入 singleflight 并开始等待结果的调用方数量。
func waitingAuthorizer(fp *fakeProvider, opts ...Option) (*Authorizer, *atomic.Int64) {
	a := New(fp, opts...)
	var waiting atomic.Int64
	a.beforeWait = func() { waiting.Add(1) }
	return a, &waiting
}

func TestSingleflight(t *testing.T) {
	t.Parallel()
	fp := newFakeProvider()
	fp.gate = make(chan struct{})
	a, waiting := waitingAuthorizer(fp)
	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for range n {
		wg.Go(func() { errs <- a.Authorize(context.Background(), user("t1", "viewer"), "device:device:read") })
	}
	// 首个加载阻塞在 gate 上，n 个调用方都已加入同一次加载后再放行。
	require.Eventually(t, func() bool { return waiting.Load() == n }, 5*time.Second, time.Millisecond)
	close(fp.gate)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	assert.Equal(t, int64(1), fp.calls.Load(), "并发加载被合并为一次")
	require.NoError(t, a.Authorize(t.Context(), user("t1", "viewer"), "device:device:read"))
	assert.Equal(t, int64(1), fp.calls.Load(), "加载完成后命中缓存")
}

func TestSingleflightCallerCanceled(t *testing.T) {
	t.Parallel()
	fp := newFakeProvider()
	fp.gate = make(chan struct{})
	a, waiting := waitingAuthorizer(fp)

	first, cancel := context.WithCancel(context.Background())
	firstErr := make(chan error, 1)
	go func() { firstErr <- a.Authorize(first, user("t1", "viewer"), "device:device:read") }()
	require.Eventually(t, func() bool { return waiting.Load() == 1 }, 5*time.Second, time.Millisecond)
	secondErr := make(chan error, 1)
	go func() { secondErr <- a.Authorize(context.Background(), user("t1", "viewer"), "device:device:read") }()
	require.Eventually(t, func() bool { return waiting.Load() == 2 }, 5*time.Second, time.Millisecond)

	// 首个调用方取消：自己得到 CANCELED，而不是 UNAVAILABLE；合并进来的调用方不受影响。
	cancel()
	err := <-firstErr
	assert.Equal(t, errorx.CodeCanceled, errorx.CodeOf(err))
	close(fp.gate)
	require.NoError(t, <-secondErr)
	assert.Equal(t, int64(1), fp.calls.Load())

	// 调用方 ctx 已超时：返回 DEADLINE_EXCEEDED，且不再尝试其他角色。
	fp2 := newFakeProvider()
	fp2.gate = make(chan struct{})
	a2 := New(fp2)
	ctx, cancel2 := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancel2()
	err = a2.Authorize(ctx, user("t1", "viewer", "operator"), "device:device:read")
	assert.Equal(t, errorx.CodeDeadlineExceeded, errorx.CodeOf(err))
	close(fp2.gate)
}

func TestLoadTimeout(t *testing.T) {
	t.Parallel()
	fp := newFakeProvider()
	fp.gate = make(chan struct{}) // 永不放行，加载只能因独立超时结束
	a := New(fp, WithLoadTimeout(time.Millisecond))
	err := a.Authorize(context.Background(), user("t1", "viewer"), "device:device:read")
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err), "提供方超时视为依赖不可用")
	assert.Equal(t, DefaultLoadTimeout, New(fp, WithLoadTimeout(0)).loadTimeout)
}

func TestInvalidateAndPurge(t *testing.T) {
	t.Parallel()
	fp := newFakeProvider()
	a := New(fp)
	ctx := t.Context()
	require.NoError(t, a.Authorize(ctx, user("t1", "viewer"), "device:device:read"))
	require.NoError(t, a.Authorize(ctx, user("t1", "operator"), "device:device:read"))
	require.NoError(t, a.Authorize(ctx, user("t2", "viewer"), "product:product:read"))
	assert.Equal(t, int64(3), fp.calls.Load())

	fp.set("t1/viewer", Grant{})
	assert.Equal(t, 2, a.Invalidate("t1"))
	require.ErrorIs(t, a.Authorize(ctx, user("t1", "viewer"), "device:device:read"), ErrDenied)
	require.NoError(t, a.Authorize(ctx, user("t2", "viewer"), "product:product:read"))
	assert.Equal(t, int64(4), fp.calls.Load(), "t2 的缓存不受影响")

	a.Purge()
	require.NoError(t, a.Authorize(ctx, user("t2", "viewer"), "product:product:read"))
	assert.Equal(t, int64(5), fp.calls.Load())
}

func TestMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)
	_, err = NewMetrics(reg)
	require.Error(t, err, "重复注册报错")

	a := New(newFakeProvider(), WithMetrics(m), WithCacheSize(10))
	ctx := t.Context()
	require.NoError(t, a.Authorize(ctx, user("t1", "viewer"), "device:device:read"))
	require.NoError(t, a.Authorize(ctx, user("t1", "viewer"), "device:device:read"))
	require.Error(t, a.Authorize(ctx, user("t1", "viewer"), "device:device:delete"))
	require.Error(t, a.Authorize(ctx, nil, "device:device:delete"))

	assert.InDelta(t, 2, testutil.ToFloat64(m.decisions.WithLabelValues("allow")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.decisions.WithLabelValues("deny")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.decisions.WithLabelValues("error")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.cacheReqs.WithLabelValues("miss")), 0)
	assert.InDelta(t, 2, testutil.ToFloat64(m.cacheReqs.WithLabelValues("hit")), 0)
}
