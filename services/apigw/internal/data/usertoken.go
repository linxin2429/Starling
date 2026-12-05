// Package data 是 apigw 的数据层：用户令牌校验适配、指标，以及后续任务的 Valkey 状态表、AK 缓存与 iam 内部接口客户端。
// 实现 internal/biz 声明的端口（LAY-21）。
package data

import (
	"context"
	"errors"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// UserTokens 以 iam 的 JWKS（authn.RemoteJWKS）与 authn.UserTokenVerifier 实现 biz.UserTokenVerifier。可并发使用。
type UserTokens struct {
	verifier *authn.UserTokenVerifier
}

var _ biz.UserTokenVerifier = (*UserTokens)(nil)

// NewUserTokens 创建用户令牌校验适配器；keys 通常为 authn.RemoteJWKS。
func NewUserTokens(cfg authn.UserTokenConfig, keys authn.KeyResolver, clk clock.Clock) (*UserTokens, error) {
	if keys == nil {
		return nil, errors.New("apigw: 用户令牌校验需要 JWKS")
	}
	v, err := authn.NewUserTokenVerifier(cfg, keys, clk)
	if err != nil {
		return nil, err
	}
	return &UserTokens{verifier: v}, nil
}

// Verify 实现 biz.UserTokenVerifier：签名、typ、iss、aud、kid、exp 与令牌寿命由 authn 校验，错误原样返回
// （TOKEN_INVALID / TOKEN_EXPIRED，与 biz 的哨兵按 reason 相等）；JWKS 不可用为 UNAVAILABLE，并带
// retry_after_seconds=1（设计第 8.4 节）。
func (u *UserTokens) Verify(ctx context.Context, token string) (biz.UserToken, error) {
	c, err := u.verifier.Verify(ctx, token)
	if err != nil {
		// JWKS 不可用（UNAVAILABLE）时补充 Retry-After 建议值，其余错误原样返回
		if e := errorx.From(err); e.Code() == errorx.CodeUnavailable {
			return biz.UserToken{}, e.WithMetadata(biz.MetadataRetryAfterSeconds, "1")
		}
		return biz.UserToken{}, err
	}
	return biz.UserToken{
		Subject: c.Subject, TenantID: c.TenantID, SessionID: c.SessionID, Roles: c.Roles, DataScope: c.DataScope,
		OrgIDs: c.OrgIDs, PermVersion: c.PermVersion, UserVersion: c.UserVersion, PlatformAdmin: c.PlatformAdmin,
		IssuedAt: c.IssuedAt, ExpiresAt: c.ExpiresAt,
	}, nil
}
