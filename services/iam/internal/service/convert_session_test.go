package service

import (
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

func TestSessionToProto(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)
	uid, sid := uuid.New(), uuid.New()
	revoked := now.Add(time.Minute)
	s := &biz.Session{
		ID: sid, UserID: uid, State: biz.SessionRevoked, AuthMethods: []string{"pwd"},
		ClientIP: netip.MustParseAddr("203.0.113.7"), UserAgent: "UA", RefreshSalt: []byte("salt"),
		RefreshGeneration: 3, RefreshedAt: now.Add(30 * time.Second), IdleExpireAt: now.Add(2 * time.Hour),
		AbsoluteExpireAt: now.Add(time.Hour), RevokedAt: &revoked, RevokeReason: "logout", CreatedAt: now,
	}
	got := sessionToProto(s)
	assert.Equal(t, "users/"+uid.String()+"/sessions/"+sid.String(), got.GetName())
	assert.Equal(t, iamv1.Session_STATE_REVOKED, got.GetState())
	assert.Equal(t, []string{"pwd"}, got.GetAuthMethods())
	assert.Equal(t, "203.0.113.7", got.GetClientIp())
	assert.Equal(t, "UA", got.GetUserAgent())
	assert.Equal(t, now, got.GetCreateTime().AsTime())
	assert.Equal(t, now.Add(30*time.Second), got.GetLastRefreshTime().AsTime())
	assert.Equal(t, now.Add(time.Hour), got.GetExpireTime().AsTime(), "空闲与绝对过期中较早者")
	assert.Equal(t, revoked, got.GetRevokeTime().AsTime())
	assert.Equal(t, iamv1.Session_REVOKE_REASON_LOGOUT, got.GetRevokeReason())

	s.ClientIP, s.RevokedAt, s.RevokeReason, s.AbsoluteExpireAt = netip.Addr{}, nil, "", now.Add(3*time.Hour)
	got = sessionToProto(s)
	assert.Empty(t, got.GetClientIp(), "空 IP 输出空串")
	assert.Nil(t, got.GetRevokeTime())
	assert.Equal(t, now.Add(2*time.Hour), got.GetExpireTime().AsTime())

	states := map[biz.SessionState]iamv1.Session_State{
		biz.SessionActive: iamv1.Session_STATE_ACTIVE, biz.SessionRevoked: iamv1.Session_STATE_REVOKED,
		biz.SessionExpired: iamv1.Session_STATE_EXPIRED, "bogus": iamv1.Session_STATE_UNSPECIFIED,
	}
	for in, want := range states {
		assert.Equal(t, want, sessionToProto(&biz.Session{State: in}).GetState(), in)
	}
	reasons := map[string]iamv1.Session_RevokeReason{
		"logout":               iamv1.Session_REVOKE_REASON_LOGOUT,
		"force_logout":         iamv1.Session_REVOKE_REASON_FORCE_LOGOUT,
		"password_changed":     iamv1.Session_REVOKE_REASON_PASSWORD_CHANGED,
		"user_disabled":        iamv1.Session_REVOKE_REASON_USER_DISABLED,
		"user_deleted":         iamv1.Session_REVOKE_REASON_USER_DISABLED,
		"tenant_disabled":      iamv1.Session_REVOKE_REASON_TENANT_DISABLED,
		"refresh_token_reused": iamv1.Session_REVOKE_REASON_REFRESH_TOKEN_REUSED,
		"session_limit":        iamv1.Session_REVOKE_REASON_SESSION_LIMIT,
		"user_roles_changed":   iamv1.Session_REVOKE_REASON_UNSPECIFIED,
		"":                     iamv1.Session_REVOKE_REASON_UNSPECIFIED,
	}
	for in, want := range reasons {
		assert.Equal(t, want, sessionToProto(&biz.Session{RevokeReason: in}).GetRevokeReason(), in)
	}
}

// TestRegisterSessionAudit 断言注册后会话审计值可编码，且 API 表示不含 refresh 盐与代数。
func TestRegisterSessionAudit(t *testing.T) {
	t.Parallel()
	c := aip.NewCodec("审计值")
	s := &biz.Session{
		ID: uuid.New(), UserID: uuid.New(), State: biz.SessionActive, RefreshSalt: []byte("salt"),
		RefreshGeneration: 9,
	}
	_, err := c.Encode(s)
	require.Error(t, err, "未注册时报错")

	RegisterSessionAudit(c)
	m, err := c.Encode(s)
	require.NoError(t, err)
	got, ok := m.(*iamv1.Session)
	require.True(t, ok)
	assert.Equal(t, s.ResourceName(), got.GetName())
	fields := got.ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() {
		name := string(fields.Get(i).Name())
		assert.NotContains(t, name, "salt")
		assert.NotContains(t, name, "generation")
	}
}
