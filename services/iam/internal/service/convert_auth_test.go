package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

func TestAuthTokensToProto(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)
	uid, sid, tid := uuid.New(), uuid.New(), uuid.New()
	in := &biz.IssuedTokens{
		AccessToken: "a", AccessExpireAt: now.Add(15 * time.Minute), RefreshToken: "r",
		RefreshExpireAt: now.Add(time.Hour), TenantID: tid, UserID: uid, SessionID: sid,
	}
	got := authTokensToProto(in)
	assert.Equal(t, "a", got.GetAccessToken())
	assert.Equal(t, "Bearer", got.GetTokenType())
	assert.Equal(t, now.Add(15*time.Minute), got.GetAccessTokenExpireTime().AsTime())
	assert.Equal(t, "r", got.GetRefreshToken())
	assert.Equal(t, now.Add(time.Hour), got.GetRefreshTokenExpireTime().AsTime())
	assert.Equal(t, "users/"+uid.String()+"/sessions/"+sid.String(), got.GetSession())
	assert.Nil(t, got.GetPasswordExpireTime())

	expire := now.Add(90 * 24 * time.Hour)
	in.PasswordExpireAt = &expire
	assert.Equal(t, expire, authTokensToProto(in).GetPasswordExpireTime().AsTime())
}

func TestCaptchaToProto(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 25, 8, 2, 0, 0, time.UTC)
	got := captchaToProto(&biz.CaptchaView{ID: "c", Image: []byte{1, 2}, ContentType: "image/png", ExpireAt: at})
	assert.Equal(t, "c", got.GetCaptchaId())
	assert.Equal(t, []byte{1, 2}, got.GetImage())
	assert.Equal(t, "image/png", got.GetImageContentType())
	assert.Equal(t, at, got.GetExpireTime().AsTime())
}
