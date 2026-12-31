package data

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/testutil/redistest"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

var testTenant = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0123456789ab")

func newLoginState(t *testing.T) (*LoginState, *miniredis.Miniredis, *clock.Fake) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1, DialTimeout: 200 * time.Millisecond})
	t.Cleanup(func() { _ = rdb.Close() })
	clk := clock.NewFake(time.Date(2026, 11, 9, 8, 0, 0, 0, time.UTC))
	return NewLoginState(rdb, []byte("key-hash-key-0123456789abcdef0123"), []byte("captcha-key-0123456789abcdef01234"), clk),
		mr, clk
}

func TestLoginStateCaptcha(t *testing.T) {
	t.Parallel()
	s, mr, _ := newLoginState(t)
	ctx := t.Context()
	require.NoError(t, s.SaveCaptcha(ctx, "c1", " AbCd ", time.Minute))
	v, err := mr.Get(keyCaptcha + "c1")
	require.NoError(t, err)
	assert.NotContains(t, v, "abcd", "只存答案的 HMAC")
	ok, err := s.VerifyCaptcha(ctx, "c1", "abcd")
	require.NoError(t, err)
	assert.True(t, ok, "答案不区分大小写、忽略首尾空白")
	ok, err = s.VerifyCaptcha(ctx, "c1", "abcd")
	require.NoError(t, err)
	assert.False(t, ok, "一次性")
	require.NoError(t, s.SaveCaptcha(ctx, "c2", "abcd", time.Minute))
	ok, err = s.VerifyCaptcha(ctx, "c2", "wrong")
	require.NoError(t, err)
	assert.False(t, ok)
	ok, _ = s.VerifyCaptcha(ctx, "c2", "abcd")
	assert.False(t, ok, "错误尝试也会消耗验证码")
}

func TestLoginStateFailuresAndLock(t *testing.T) {
	t.Parallel()
	s, mr, clk := newLoginState(t)
	ctx := t.Context()
	known := biz.LoginSubject{TenantID: testTenant, TenantCode: "acme", Username: "Alice"}
	unknown := biz.LoginSubject{TenantCode: "ghost", Username: "alice"}

	for i := 1; i <= 3; i++ {
		n, err := s.AddFailure(ctx, known, 15*time.Minute)
		require.NoError(t, err)
		assert.Equal(t, i, n)
	}
	n, err := s.Failures(ctx, biz.LoginSubject{TenantID: testTenant, Username: "alice"})
	require.NoError(t, err)
	assert.Equal(t, 3, n, "登录名不区分大小写")
	n, err = s.AddFailure(ctx, unknown, 15*time.Minute)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "不存在的租户编码同样计数（对称）")

	for _, k := range mr.Keys() {
		assert.NotContains(t, k, "alice", "key 中不出现明文登录名")
		assert.NotContains(t, k, "ghost", "key 中不出现明文租户编码")
	}
	assert.Equal(t, 15*time.Minute, mr.TTL(keyFailures+s.subjectKey(known)))

	until := clk.Now().Add(30 * time.Minute)
	require.NoError(t, s.Lock(ctx, known, until))
	got, locked, err := s.LockedUntil(ctx, known)
	require.NoError(t, err)
	assert.True(t, locked)
	assert.Equal(t, until.UnixMilli(), got.UnixMilli())
	n, _ = s.Failures(ctx, known)
	assert.Zero(t, n, "加锁的同一步清零失败计数")
	assert.Equal(t, 30*time.Minute, mr.TTL(keyLock+s.subjectKey(known)))
	require.NoError(t, s.Lock(ctx, known, clk.Now().Add(-time.Second)), "已过期的锁定不写入")

	clk.Advance(31 * time.Minute)
	_, locked, err = s.LockedUntil(ctx, known)
	require.NoError(t, err)
	assert.False(t, locked, "锁定按时间自动到期")

	require.NoError(t, s.Lock(ctx, unknown, clk.Now().Add(time.Hour)))
	_, locked, _ = s.LockedUntil(ctx, unknown)
	assert.True(t, locked, "不存在的登录名同样可锁定（防枚举）")
	require.NoError(t, s.Unlock(ctx, unknown))
	_, locked, _ = s.LockedUntil(ctx, unknown)
	assert.False(t, locked)

	_, _ = s.AddFailure(ctx, known, time.Minute)
	require.NoError(t, s.ClearFailures(ctx, known))
	n, _ = s.Failures(ctx, known)
	assert.Zero(t, n)

	n, err = s.AddIPFailure(ctx, "203.0.113.7")
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	n, err = s.IPFailures(ctx, "203.0.113.7")
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	require.NoError(t, mr.Set(keyLock+s.subjectKey(known), "garbage"))
	_, _, err = s.LockedUntil(ctx, known)
	require.Error(t, err)
}

func TestLoginStateUnavailable(t *testing.T) {
	t.Parallel()
	s, mr, clk := newLoginState(t)
	redistest.Disconnect(mr)
	ctx := t.Context()
	sub := biz.LoginSubject{TenantID: testTenant, Username: "a"}
	checks := make([]error, 0, 9)
	checks = append(checks,
		s.SaveCaptcha(ctx, "c", "a", time.Minute),
		s.Lock(ctx, sub, clk.Now().Add(time.Minute)),
		s.ClearFailures(ctx, sub),
		s.Unlock(ctx, sub),
	)
	_, err := s.VerifyCaptcha(ctx, "c", "a")
	checks = append(checks, err)
	_, err = s.Failures(ctx, sub)
	checks = append(checks, err)
	_, err = s.AddFailure(ctx, sub, time.Minute)
	checks = append(checks, err)
	_, err = s.IPFailures(ctx, "1.1.1.1")
	checks = append(checks, err)
	_, _, err = s.LockedUntil(ctx, sub)
	checks = append(checks, err)
	for i, err := range checks {
		assert.True(t, biz.IsStateUnavailable(err), "第 %d 项应为 ErrStateUnavailable：%v", i, err)
	}
}

func TestEncodePayloads(t *testing.T) {
	t.Parallel()
	sid := uuid.New()
	cases := []struct {
		in   biz.EventPayload
		want proto.Message
	}{
		{
			biz.TenantCreated{Code: "acme", PlanCode: "basic", StorageTier: biz.StorageTierD90, Features: []string{"open_api"}},
			&iamv1.TenantCreatedPayload{
				Code: "acme", Plan: "plans/basic", StorageTier: iamv1.StorageTier_STORAGE_TIER_D90,
				Features: []string{"open_api"},
			},
		},
		{
			biz.TenantUpdated{PlanCode: "standard", ChangedFields: []string{"plan"}},
			&iamv1.TenantUpdatedPayload{Plan: "plans/standard", ChangedFields: []string{"plan"}},
		},
		{
			biz.PermissionChanged{PermVersion: 2, OrgTreeVersion: 3, Reason: biz.PermReasonRoleDeleted},
			&iamv1.PermissionChangedPayload{
				PermVersion: 2, OrgTreeVersion: 3,
				Reason: iamv1.PermissionChangedPayload_REASON_ROLE_DELETED,
			},
		},
		{
			biz.TokenRevoked{UserID: testTenant, SessionIDs: []uuid.UUID{sid}, Reason: biz.RevokeSessionLimit},
			&iamv1.TokenRevokedPayload{
				UserId: testTenant.String(), SessionIds: []string{sid.String()},
				Reason: iamv1.TokenRevokedPayload_REASON_SESSION_LIMIT,
			},
		},
		{biz.UserCreated{UserID: testTenant, Username: "a"}, &iamv1.UserCreatedPayload{UserId: testTenant.String(), Username: "a"}},
		{biz.UserDeleted{UserID: testTenant, Username: "a"}, &iamv1.UserDeletedPayload{UserId: testTenant.String(), Username: "a"}},
		{biz.DepartmentDeleted{DepartmentID: testTenant}, &iamv1.DepartmentDeletedPayload{DepartmentId: testTenant.String()}},
		{
			biz.AppChanged{Change: biz.AppTenantAppsDisabled},
			&iamv1.AppChangedPayload{Change: iamv1.AppChangedPayload_CHANGE_TENANT_APPS_DISABLED},
		},
	}
	for _, c := range cases {
		got, err := encodePayload(c.in)
		require.NoError(t, err)
		assert.True(t, proto.Equal(c.want, got), "%T: %v", c.in, got)
	}
	st, err := encodePayload(biz.TenantStateChanged{Disabled: true, ChangeTime: time.Unix(10, 0)})
	require.NoError(t, err)
	assert.True(t, st.(*iamv1.TenantStateChangedPayload).GetDisabled())
	_, err = encodePayload(nil)
	require.Error(t, err)
	assert.Equal(t, "iot.iam.token.revoked.v1", EventType("token", "revoked"))
}

func TestEncodeEvent(t *testing.T) {
	t.Parallel()
	d := New(nil, clock.NewFake(time.Date(2026, 11, 9, 8, 0, 0, 0, time.UTC)), idgen.V7{})
	p := &EventPublisher{d: d}
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{Type: principal.TypeUser, ID: "u1", Name: "张三"})
	ev, err := p.encode(ctx, biz.Event{
		TenantID: testTenant, AggregateID: "u1", AggregateVersion: 3,
		Payload: biz.UserDeleted{UserID: testTenant, Username: "a"},
	})
	require.NoError(t, err)
	assert.Equal(t, "dom.iam.user.deleted", ev.Subject)
	assert.Equal(t, "iot.iam.user.deleted.v1", ev.Type)
	de, ok := ev.Payload.(*eventv1.DomainEvent)
	require.True(t, ok)
	assert.Equal(t, ev.ID.String(), de.GetId(), "DomainEvent.id 即 ce-id")
	assert.Equal(t, "iam.user.deleted", de.GetType())
	assert.Equal(t, "user", de.GetAggregateType())
	assert.Equal(t, int64(3), de.GetAggregateVersion())
	assert.Equal(t, "u1", de.GetActor().GetId())

	ev, err = p.encode(t.Context(), biz.Event{
		TenantID: testTenant, Actor: biz.SystemActor("iam-cli"),
		Payload: biz.AppChanged{Change: biz.AppDeleted},
	})
	require.NoError(t, err)
	assert.Equal(t, "iam-cli", ev.Payload.(*eventv1.DomainEvent).GetActor().GetId())
	ev, err = p.encode(t.Context(), biz.Event{TenantID: testTenant, Payload: biz.AppChanged{}})
	require.NoError(t, err)
	assert.Equal(t, "iam", ev.Payload.(*eventv1.DomainEvent).GetActor().GetId(), "没有主体时为 system:iam")
	_, err = p.encode(t.Context(), biz.Event{Payload: biz.AppChanged{}})
	require.Error(t, err, "缺少租户")
}

func TestPolicyCodec(t *testing.T) {
	t.Parallel()
	in := biz.DefaultPolicyBounds().Defaults
	allow, err := biz.ParseAllowlist([]string{"10.0.0.0/8"})
	require.NoError(t, err)
	in.LoginIPAllowlist = allow
	raw, err := EncodePolicy(&in)
	require.NoError(t, err)
	assert.Contains(t, string(raw), "password_policy", "字段名为 proto 原名")
	out, err := DecodePolicy(raw)
	require.NoError(t, err)
	assert.Equal(t, in, *out)

	empty, err := DecodePolicy(nil)
	require.NoError(t, err)
	assert.Zero(t, empty.Password.MinLength)
	_, err = DecodePolicy([]byte("{bad"))
	require.Error(t, err)
	_, err = DecodePolicy([]byte(`{"login_ip_allowlist":["nope"]}`))
	require.Error(t, err)
	unknown, err := DecodePolicy([]byte(`{"future_field":1,"lockout_policy":{"max_failures":7}}`))
	require.NoError(t, err, "未知字段忽略（兼容新版本写入的策略）")
	assert.Equal(t, 7, unknown.Lockout.MaxFailures)

	big := in
	for range 2000 {
		big.LoginIPAllowlist = append(big.LoginIPAllowlist, allow[0])
	}
	_, err = EncodePolicy(&big)
	require.ErrorIs(t, err, biz.ErrSecurityPolicyInvalid)
}

type fakeEncoder struct{}

func (fakeEncoder) Encode(v any) (proto.Message, error) {
	if s, ok := v.(string); ok {
		return structpb.NewStringValue(s), nil
	}
	return nil, assert.AnError
}

func TestAuditorEntry(t *testing.T) {
	t.Parallel()
	a := NewAuditor(New(nil, clock.Real(), idgen.V7{}), nil, fakeEncoder{})
	e, err := a.entry(&biz.AuditEntry{
		TenantID: testTenant, Entity: "user", Action: "updated", ResourceType: "iam.iot/User", ResourceName: "users/1",
		Old: "a", New: "b", ChangedFields: []string{"x"}, Actor: biz.SystemActor("iam-seed"),
	})
	require.NoError(t, err)
	assert.Equal(t, testTenant.String(), e.TenantID)
	assert.Equal(t, "iam-seed", e.Actor.ID)
	assert.Equal(t, "a", e.Old.(*structpb.Value).GetStringValue())
	e, err = a.entry(&biz.AuditEntry{TenantID: testTenant})
	require.NoError(t, err)
	assert.Nil(t, e.Old)
	assert.Nil(t, e.Actor)
	_, err = a.entry(&biz.AuditEntry{Old: 1})
	require.Error(t, err)
	_, err = a.entry(&biz.AuditEntry{New: 1})
	require.Error(t, err)
	require.ErrorIs(t, a.Record(context.Background(), biz.AuditEntry{}), errNotInTx, "必须在事务内")
	require.ErrorIs(t, (&EventPublisher{d: New(nil, clock.Real(), idgen.V7{})}).Publish(context.Background()), errNotInTx)
}

func TestMetrics(t *testing.T) {
	t.Parallel()
	var nilM *Metrics
	nilM.LoginAttempt("succeeded", false, time.Second)
	nilM.LoginDBLocked()
	nilM.PasswordHashMaxConcurrency(4)
	nilM.PasswordHashBegin()
	nilM.PasswordHashEnd("hash", time.Millisecond)
	nilM.TokenIssued("access")
	nilM.TokenRefreshed("rotated")
	nilM.SessionsRevoked("logout", 1)
	nilM.VersionBumped("perm", "x")
	nilM.AccessKeyResolved("found")
	nilM.InternalCall("apigw", "/m", "allowed")
	nilM.PlatformAdminLogin()
	nilM.CatalogSynced("updated")
	nilM.AuditMirrored()
	nilM.OrphanDEKsDeleted(1)
	nilM.AuditRecord("inserted")
	nilM.DataScopeTruncated()

	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)
	m.LoginAttempt("failed", true, time.Millisecond)
	m.LoginDBLocked()
	m.PasswordHashBegin()
	m.PasswordHashEnd("verify", time.Millisecond)
	m.TokenIssued("access")
	m.TokenRefreshed("reused")
	m.SessionsRevoked("logout", 2)
	m.VersionBumped("perm", "role_deleted")
	m.AccessKeyResolved("denied")
	m.InternalCall("apigw", "/m", "denied")
	m.PlatformAdminLogin()
	m.CatalogSynced("skipped")
	m.AuditMirrored()
	m.OrphanDEKsDeleted(3)
	m.AuditRecord("duplicate")
	m.DataScopeTruncated()
	m.PasswordHashMaxConcurrency(8)
	assert.InDelta(t, 8, testutil.ToFloat64(m.hashMaxConcurrency), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.loginAttempts.WithLabelValues("failed", "true")), 0)
	assert.InDelta(t, 2, testutil.ToFloat64(m.sessionsRevoked.WithLabelValues("logout")), 0)
	assert.InDelta(t, 3, testutil.ToFloat64(m.orphanDEKsDeleted), 0)
	_, err = NewMetrics(reg)
	require.Error(t, err, "重复注册")
}
