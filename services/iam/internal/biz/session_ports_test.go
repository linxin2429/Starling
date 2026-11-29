package biz_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

func TestSessionModel(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
	cases := []struct {
		name           string
		state          biz.SessionState
		idle, absolute time.Time
		wantExpire     time.Time
		wantState      biz.SessionState
	}{
		{"有效", biz.SessionActive, now.Add(time.Minute), now.Add(time.Hour), now.Add(time.Minute), biz.SessionActive},
		{"绝对过期更早", biz.SessionActive, now.Add(time.Hour), now.Add(time.Minute), now.Add(time.Minute), biz.SessionActive},
		{"空闲到期（等于 now）", biz.SessionActive, now, now.Add(time.Hour), now, biz.SessionExpired},
		{"绝对到期", biz.SessionActive, now.Add(time.Hour), now.Add(-time.Second), now.Add(-time.Second), biz.SessionExpired},
		{"已吊销不变", biz.SessionRevoked, now.Add(-time.Hour), now.Add(time.Hour), now.Add(-time.Hour), biz.SessionRevoked},
		{"已过期不变", biz.SessionExpired, now.Add(time.Hour), now.Add(time.Hour), now.Add(time.Hour), biz.SessionExpired},
	}
	for _, c := range cases {
		s := &biz.Session{State: c.state, IdleExpireAt: c.idle, AbsoluteExpireAt: c.absolute}
		assert.True(t, c.wantExpire.Equal(s.ExpireAt()), c.name)
		assert.Equal(t, c.wantState, s.EffectiveState(now), c.name)
	}

	user, sid := uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0123456789ab"), uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-abcdef012345")
	revokedAt := now
	s := &biz.Session{
		ID: sid, UserID: user, State: biz.SessionRevoked, AuthMethods: []string{"pwd"}, RefreshSalt: []byte{1, 2},
		RevokedAt: &revokedAt,
	}
	assert.Equal(t, "users/"+user.String()+"/sessions/"+sid.String(), s.ResourceName())

	c := s.Clone()
	assert.Equal(t, s, c)
	c.AuthMethods[0], c.RefreshSalt[0] = "otp", 9
	*c.RevokedAt = now.Add(time.Hour)
	assert.Equal(t, "pwd", s.AuthMethods[0], "深拷贝")
	assert.Equal(t, byte(1), s.RefreshSalt[0])
	assert.True(t, s.RevokedAt.Equal(now))
	assert.Nil(t, (&biz.Session{}).Clone().RevokedAt)
}
