package data

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// AccessTokenSigner 实现 biz.AccessTokenSigner：以 authn.UserTokenIssuer（EdDSA JWT，密钥与 JWKS 同源）签发访问令牌。
type AccessTokenSigner struct{ issuer *authn.UserTokenIssuer }

var _ biz.AccessTokenSigner = (*AccessTokenSigner)(nil)

// NewAccessTokenSigner 创建访问令牌签发器；keys 必须包含签名密钥。
func NewAccessTokenSigner(cfg authn.UserTokenConfig, keys *authn.KeySet, clk clock.Clock, ids idgen.Generator,
) (*AccessTokenSigner, error) {
	issuer, err := authn.NewUserTokenIssuer(cfg, keys, clk, ids)
	if err != nil {
		return nil, fmt.Errorf("iam: 创建访问令牌签发器: %w", err)
	}
	return &AccessTokenSigner{issuer: issuer}, nil
}

// authAMR 是 P1 唯一的认证方式（口令）。
var authAMR = []string{"pwd"}

// authTokenScopes 是合成后的数据范围到令牌声明 ds 的映射（数值相同，显式列出以拒绝未知取值）。
var authTokenScopes = map[biz.DataScope]principal.DataScope{
	biz.DataScopeAll:                principal.ScopeAll,
	biz.DataScopeDepartmentAndBelow: principal.ScopeOrgAndBelow,
	biz.DataScopeDepartment:         principal.ScopeOrg,
	biz.DataScopeSelf:               principal.ScopeSelf,
	biz.DataScopeCustom:             principal.ScopeCustom,
}

// Sign 实现 biz.AccessTokenSigner。
func (s *AccessTokenSigner) Sign(c biz.AccessClaims) (string, time.Time, error) {
	scope, ok := authTokenScopes[c.Scope]
	if !ok {
		return "", time.Time{}, fmt.Errorf("签发访问令牌: 未知的数据范围 %d", c.Scope)
	}
	orgs := make([]string, len(c.Orgs))
	for i, id := range c.Orgs {
		orgs[i] = id.String()
	}
	tok, claims, err := s.issuer.Issue(authn.UserClaims{
		Subject: c.UserID.String(), TenantID: c.TenantID.String(), SessionID: c.SessionID.String(), Roles: c.Roles,
		DataScope: scope, OrgIDs: orgs, PermVersion: c.PermVersion, UserVersion: c.UserVersion,
		AMR: authAMR, PlatformAdmin: c.PlatformAdmin,
	})
	if err != nil {
		return "", time.Time{}, fmt.Errorf("签发访问令牌: %w", err)
	}
	return tok, claims.ExpiresAt, nil
}

// refresh token 的格式常量（ADR-0026）：rt1.<kid>.<tenant32>.<session32>.<gen>.<mac>。
const (
	refreshPrefix    = "rt1"
	refreshMACDomain = "iot-rt1\x00"
	refreshSaltSize  = 32
	refreshMACSize   = 32
	refreshMinKeyLen = 32
	// refreshMaxLen 是解析前的长度上限（正常约 150 字符，proto 上限 512），超长输入不做切分。
	refreshMaxLen = 512
)

// refreshKeyIDPattern 是 kid 的合法形式（不得含分隔符 .）。
var refreshKeyIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)

// RefreshCodec 实现 biz.RefreshTokenCodec：MAC 输入为定长二进制（域标签 ‖ 租户 16 字节 ‖ 会话 16 字节 ‖ 代数 uint64 大端 ‖
// 盐 32 字节），密钥按 kid 选择；签发一律用 active，校验接受任一已配置的 kid（轮换期间旧令牌可用）。
type RefreshCodec struct {
	active string
	keys   map[string][]byte
}

var _ biz.RefreshTokenCodec = (*RefreshCodec)(nil)

// NewRefreshCodec 创建 refresh token 编解码器：kid 须匹配 ^[A-Za-z0-9_-]{1,32}$、密钥 ≥ 32 字节、active 已配置。
func NewRefreshCodec(active string, keys map[string][]byte) (*RefreshCodec, error) {
	var errs []error
	if _, ok := keys[active]; !ok {
		errs = append(errs, fmt.Errorf("refresh.active %q 未配置密钥", active))
	}
	own := make(map[string][]byte, len(keys))
	for kid, key := range keys {
		if !refreshKeyIDPattern.MatchString(kid) {
			errs = append(errs, fmt.Errorf("refresh kid %q 非法（只允许字母、数字、_ 与 -，1～32 个字符）", kid))
		}
		if len(key) < refreshMinKeyLen {
			errs = append(errs, fmt.Errorf("refresh kid %q 的密钥长度须 ≥ %d 字节", kid, refreshMinKeyLen))
		}
		own[kid] = append([]byte(nil), key...)
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("iam: refresh 密钥: %w", err)
	}
	return &RefreshCodec{active: active, keys: own}, nil
}

// NewSalt 实现 biz.RefreshTokenCodec。
func (c *RefreshCodec) NewSalt() ([]byte, error) { return crypto.RandomBytes(refreshSaltSize), nil }

// Encode 实现 biz.RefreshTokenCodec。
func (c *RefreshCodec) Encode(tenantID, sessionID uuid.UUID, generation int64, salt []byte) (string, error) {
	if generation < 1 || len(salt) != refreshSaltSize {
		return "", fmt.Errorf("refresh token: 代数须 ≥ 1、盐须为 %d 字节（代数 %d，盐 %d 字节）", refreshSaltSize,
			generation, len(salt))
	}
	t := biz.RefreshToken{KeyID: c.active, TenantID: tenantID, SessionID: sessionID, Generation: generation}
	t.MAC = refreshMAC(c.keys[c.active], t, salt)
	return refreshFormat(t), nil
}

// Decode 实现 biz.RefreshTokenCodec：只接受规范形式——解析成功后重建文本并与输入逐字节比较，一条规则同时拒绝
// 大写十六进制、代数的前导零与正号、非规范 base64url（尾位非零）。
func (c *RefreshCodec) Decode(raw string) (biz.RefreshToken, error) {
	if len(raw) > refreshMaxLen {
		return biz.RefreshToken{}, biz.ErrRefreshTokenInvalid
	}
	parts := strings.Split(raw, ".")
	if len(parts) != 6 || parts[0] != refreshPrefix {
		return biz.RefreshToken{}, biz.ErrRefreshTokenInvalid
	}
	t := biz.RefreshToken{KeyID: parts[1]}
	if _, ok := c.keys[t.KeyID]; !ok {
		return biz.RefreshToken{}, biz.ErrRefreshTokenInvalid
	}
	var err error
	if t.TenantID, err = idgen.FromCompact(parts[2]); err != nil {
		return biz.RefreshToken{}, biz.ErrRefreshTokenInvalid
	}
	if t.SessionID, err = idgen.FromCompact(parts[3]); err != nil {
		return biz.RefreshToken{}, biz.ErrRefreshTokenInvalid
	}
	if t.Generation, err = strconv.ParseInt(parts[4], 10, 64); err != nil || t.Generation < 1 {
		return biz.RefreshToken{}, biz.ErrRefreshTokenInvalid
	}
	if t.MAC, err = base64.RawURLEncoding.DecodeString(parts[5]); err != nil || len(t.MAC) != refreshMACSize {
		return biz.RefreshToken{}, biz.ErrRefreshTokenInvalid
	}
	if refreshFormat(t) != raw {
		return biz.RefreshToken{}, biz.ErrRefreshTokenInvalid
	}
	return t, nil
}

// Verify 实现 biz.RefreshTokenCodec：常量时间比较。
func (c *RefreshCodec) Verify(t biz.RefreshToken, salt []byte) bool {
	key, ok := c.keys[t.KeyID]
	if !ok {
		return false
	}
	return crypto.Equal(refreshMAC(key, t, salt), t.MAC)
}

// refreshMAC 计算 MAC（定长二进制输入，不依赖文本形式）。
func refreshMAC(key []byte, t biz.RefreshToken, salt []byte) []byte {
	var gen [8]byte
	binary.BigEndian.PutUint64(gen[:], uint64(t.Generation)) //nolint:gosec // 代数 ≥ 1，已校验
	return crypto.HMACSHA256(key, []byte(refreshMACDomain), t.TenantID[:], t.SessionID[:], gen[:], salt)
}

// refreshFormat 返回令牌的规范文本（Encode 拼接与 Decode 的规范形式校验共用）。
func refreshFormat(t biz.RefreshToken) string {
	return strings.Join([]string{
		refreshPrefix, t.KeyID, idgen.Compact(t.TenantID), idgen.Compact(t.SessionID),
		strconv.FormatInt(t.Generation, 10), base64.RawURLEncoding.EncodeToString(t.MAC),
	}, ".")
}
