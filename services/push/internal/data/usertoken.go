package data

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

// TokenVerifier 在验签后补充长连接所需的严格到期及标识检查。
type TokenVerifier struct {
	Verifier *authn.UserTokenVerifier
	Clock    clock.Clock
}

// Verify 校验访问令牌，JWKS 获取失败与令牌无效分别处理。
func (v TokenVerifier) Verify(ctx context.Context, token string) (biz.Identity, error) {
	claims, err := v.Verifier.Verify(ctx, token)
	switch {
	case err == nil:
		return userIdentity(claims, v.Clock.Now())
	case errors.Is(err, authn.ErrTokenExpired):
		return biz.Identity{}, biz.ErrExpired
	case errors.Is(err, authn.ErrTokenInvalid):
		return biz.Identity{}, biz.ErrTokenInvalid
	default:
		return biz.Identity{}, biz.ErrUnavailable.WithCause(err)
	}
}

func userIdentity(c *authn.UserClaims, now time.Time) (biz.Identity, error) {
	if !now.Before(c.ExpiresAt) {
		return biz.Identity{}, biz.ErrExpired
	}
	if c.TenantID == "" {
		return biz.Identity{}, biz.ErrDenied
	}
	tenant, te := uuid.Parse(c.TenantID)
	user, ue := uuid.Parse(c.Subject)
	session, se := uuid.Parse(c.SessionID)
	if te != nil || ue != nil || se != nil || len(c.OrgIDs) > 50 {
		return biz.Identity{}, biz.ErrTokenInvalid
	}
	for _, s := range c.OrgIDs {
		if _, err := uuid.Parse(s); err != nil {
			return biz.Identity{}, biz.ErrTokenInvalid
		}
	}
	return biz.Identity{
		Principal: c.Principal(), TenantID: tenant, UserID: user, ClientID: session,
		Issued: c.IssuedAt, Expire: c.ExpiresAt, UserVersion: c.UserVersion,
	}, nil
}
