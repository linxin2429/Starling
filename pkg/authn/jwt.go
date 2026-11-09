package authn

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

const (
	// typUserAccess 是用户访问令牌的 typ 头（RFC 9068）。
	typUserAccess = "at+jwt"
	// typPrincipal 是内部主体令牌的 typ 头。
	typPrincipal = "iot-principal+jwt"

	// maxTokenBytes 是令牌长度上限，超长令牌直接拒绝，避免解析放大。
	maxTokenBytes = 8 << 10
)

// tokenSpec 描述一类令牌的签发方、受众与 typ 头。
type tokenSpec struct {
	typ      string
	issuer   string
	audience string
	leeway   time.Duration
}

// signToken 用密钥集的当前签名密钥签发 JWT，头部带 kid 与 typ。
func signToken(keys *KeySet, typ string, claims jwt.Claims) (string, error) {
	k, err := keys.signingKey()
	if err != nil {
		return "", err
	}
	t := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	t.Header["kid"] = k.ID
	t.Header["typ"] = typ
	s, err := t.SignedString(k.PrivateKey)
	if err != nil {
		return "", fmt.Errorf("authn: 签发令牌: %w", err)
	}
	return s, nil
}

// parseToken 校验签名（仅 EdDSA）、typ、iss、aud、exp（必填）、iat、nbf，并把声明解码到 claims，
// 返回令牌头中的 kid。过期返回 ErrTokenExpired，其他失败返回 ErrTokenInvalid；KeyResolver 的基础设施错误
// （如 JWKS 不可用）见 classifyResolveErr。
func parseToken(ctx context.Context, token string, spec tokenSpec, resolver KeyResolver, clk clock.Clock,
	claims jwt.Claims,
) (string, error) {
	if token == "" || len(token) > maxTokenBytes {
		return "", ErrTokenInvalid
	}
	var (
		resolveErr error
		kid        string
	)
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodEdDSA.Alg()}),
		jwt.WithIssuer(spec.issuer),
		jwt.WithAudience(spec.audience),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithLeeway(spec.leeway),
		jwt.WithTimeFunc(clk.Now),
		jwt.WithStrictDecoding(),
	)
	_, err := parser.ParseWithClaims(token, claims, func(t *jwt.Token) (any, error) {
		if typ, _ := t.Header["typ"].(string); typ != spec.typ {
			return nil, fmt.Errorf("authn: 令牌类型 %q 不符", typ)
		}
		kid, _ = t.Header["kid"].(string)
		if kid == "" {
			return nil, errors.New("authn: 令牌缺少 kid")
		}
		key, err := resolver.PublicKey(ctx, kid)
		if err != nil {
			if !errors.Is(err, ErrKeyNotFound) {
				resolveErr = err
			}
			return nil, err
		}
		return ed25519.PublicKey(key), nil
	})
	switch {
	case err == nil:
		return kid, nil
	case resolveErr != nil:
		return "", classifyResolveErr(resolveErr)
	case errors.Is(err, jwt.ErrTokenExpired):
		return "", ErrTokenExpired.WithCause(err)
	default:
		return "", ErrTokenInvalid.WithCause(err)
	}
}

// classifyResolveErr 归类 KeyResolver 的非 ErrKeyNotFound 错误：已是 errorx 或 context 取消/超时时原样返回，
// 其余（自定义 KeyResolver 返回的普通错误）包装为 UNAVAILABLE，避免在边界被映射为 INTERNAL。
func classifyResolveErr(err error) error {
	var e *errorx.Error
	if errors.As(err, &e) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return errorx.Unavailable(errorx.ReasonUnavailable, "认证公钥暂不可用").WithCause(err)
}

// registered 构造标准声明。
func registered(spec tokenSpec, subject, id string, now time.Time, ttl time.Duration) jwt.RegisteredClaims {
	return jwt.RegisteredClaims{
		Issuer:    spec.issuer,
		Subject:   subject,
		Audience:  jwt.ClaimStrings{spec.audience},
		ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
		NotBefore: jwt.NewNumericDate(now),
		IssuedAt:  jwt.NewNumericDate(now),
		ID:        id,
	}
}

// MaxOrgIDs 是令牌中数据范围部门（orgs）的数量上限：标准 UUID 约 2 KB，令牌总长约 3 KB，
// 远低于 8 KB 的请求头预算（iam 设计第 5.2 节）。
const MaxOrgIDs = 50

var (
	// errNoSubject 表示令牌缺少主体标识。
	errNoSubject = errorx.Internal(errorx.ReasonInternal, "令牌缺少主体标识或租户")
	// errTooManyOrgs 表示数据范围部门超过 MaxOrgIDs。
	errTooManyOrgs = errorx.Internal(errorx.ReasonInternal, "令牌中的数据范围部门超过上限")
)

func numericTime(d *jwt.NumericDate) time.Time {
	if d == nil {
		return time.Time{}
	}
	return d.UTC()
}
