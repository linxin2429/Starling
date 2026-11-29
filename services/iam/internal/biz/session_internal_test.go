package biz

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// TestPresentSession 断言会话的展示副本：active 且未过期不变；active 但空闲或绝对超时已到显示为 expired；
// revoked 不变；返回副本，不改原值。
func TestPresentSession(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)
	revokedAt := now.Add(-time.Minute)
	cases := []struct {
		name  string
		state SessionState
		idle  time.Duration
		abs   time.Duration
		want  SessionState
	}{
		{name: "active 未过期", state: SessionActive, idle: time.Minute, abs: time.Hour, want: SessionActive},
		{name: "active 空闲超时已到", state: SessionActive, idle: 0, abs: time.Hour, want: SessionExpired},
		{name: "active 绝对超时已过", state: SessionActive, idle: time.Hour, abs: -time.Second, want: SessionExpired},
		{name: "revoked 不变", state: SessionRevoked, idle: -time.Hour, abs: -time.Hour, want: SessionRevoked},
		{name: "expired 不变", state: SessionExpired, idle: -time.Hour, abs: time.Hour, want: SessionExpired},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := &Session{
				ID: uuid.New(), UserID: uuid.New(), State: tc.state, AuthMethods: []string{"pwd"},
				RefreshSalt: []byte("salt"), IdleExpireAt: now.Add(tc.idle), AbsoluteExpireAt: now.Add(tc.abs),
			}
			if tc.state == SessionRevoked {
				s.RevokedAt, s.RevokeReason = &revokedAt, "logout"
			}
			orig := s.Clone()
			got := presentSession(s, now)
			require.Equal(t, tc.want, got.State)
			require.Equal(t, orig, s, "原值不变")
			require.NotSame(t, s, got)
			got.AuthMethods[0] = "changed"
			require.Equal(t, "pwd", s.AuthMethods[0], "返回深拷贝")
			want := orig.Clone()
			want.State = tc.want
			got.AuthMethods[0] = "pwd"
			require.Equal(t, want, got, "只改变状态")
		})
	}
}

// TestSessionCleanupAbort 断言 guard 错误的标记保留原始错误文本（日志与错误链中不出现包装层的额外文字）。
func TestSessionCleanupAbort(t *testing.T) {
	t.Parallel()
	err := &sessionCleanupAbort{err: errors.New("租约已失效")}
	require.EqualError(t, err, "租约已失效")
}
