package gb28181

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/icholy/digest"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

// 摘要认证错误。
var (
	// ErrNoCredentials 表示请求没有携带 Authorization。
	ErrNoCredentials = errors.New("gb28181: missing digest credentials")
	// ErrStaleNonce 表示 nonce 已过期或已被使用过，客户端应使用新的 nonce 重试（401 + stale=true）。
	ErrStaleNonce = errors.New("gb28181: stale nonce")
	// ErrNonceMismatch 表示 nonce 不是本端为该信令源地址签发的（伪造，或从其他地址重放），
	// 应重新质询并记录告警。
	ErrNonceMismatch = errors.New("gb28181: nonce not issued for this source")
	// ErrBadCredentials 表示凭证格式错误、用户不存在、域或 URI 不符、摘要不匹配。
	ErrBadCredentials = errors.New("gb28181: bad digest credentials")
)

// PasswordLookup 按设备编码查找注册口令；ok=false 表示设备不存在。
type PasswordLookup func(deviceID string) (password string, ok bool)

// NonceStore 记录已经用于认证成功的 nonce，使每个 nonce 只能认证一次请求。
// 生产实现应基于 Valkey `SET key 1 NX PX ttl`，以便多个信令实例共享。
type NonceStore interface {
	// Use 登记 nonce 的一次使用，until 之后记录可以丢弃；首次使用返回 true。
	Use(nonce string, until time.Time) bool
}

// nonce 结构：8 字节签发时间（UnixNano）+ 8 字节随机数 + 16 字节 HMAC-SHA256 截断。
// HMAC 覆盖签发时间、随机数、认证域与信令源地址，因此 nonce 只能在签发时的源地址上使用；
// 随机数保证同一时刻签发的 nonce 也互不相同（一次性校验依赖这一点）。
const (
	nonceTSLen   = 8
	nonceRandLen = 8
	nonceMACLen  = 16
	nonceBodyLen = nonceTSLen + nonceRandLen
)

// DigestRequest 是一次待校验请求中与摘要认证有关的部分。
type DigestRequest struct {
	// Method 是 SIP 方法，如 REGISTER。
	Method string
	// RequestURI 是请求行中的 Request-URI；凭证中的 uri 必须与之一致。
	RequestURI string
	// Authorization 是 Authorization 头的值。
	Authorization string
	// ExpectedUser 是期望的用户名，通常为 From 头中的设备编码，防止设备使用他人的凭证注册。
	ExpectedUser string
	// Source 是信令源地址 host:port（UDP 为报文源地址，TCP 为连接对端地址），必须与签发 nonce 时一致。
	Source string
}

// Authenticator 是服务端 SIP 摘要认证（RFC 2617 / RFC 3261 §22）。
//
// nonce 无状态：由签发时间与 HMAC 组成，多个信令实例只要共享 Key 即可互相校验，
// 不需要共享会话存储；有效期由 TTL 控制，过期返回 ErrStaleNonce。
//
// 摘要只覆盖方法与 URI，不保护 Expires、Contact 等头，也不绑定源地址；GB28181 信令多为明文 UDP，
// 截获一次 REGISTER 即可在 nonce 有效期内重放（例如改成 Expires: 0 注销设备，或从攻击者地址注册以劫持后续点播）。
// 因此这里做了三层防护：nonce 绑定信令源地址、凭证 uri 必须等于 Request-URI、
// 配置 Used 时每个 nonce 只能成功认证一次。
type Authenticator struct {
	// Realm 是认证域，GB28181 中通常等于平台 SIP 域（10 位）。
	Realm string
	// Key 是 nonce 的 HMAC 密钥。
	Key []byte
	// TTL 是 nonce 有效期。
	TTL time.Duration
	// Passwords 查询设备口令。
	Passwords PasswordLookup
	// Clock 提供当前时间。
	Clock clock.Clock
	// Used 记录已使用的 nonce；为 nil 时不做一次性校验（仅用于测试）。
	Used NonceStore
	// QOP 为 true 时在质询中声明 qop="auth"。GB28181 设备普遍不支持 qop，默认关闭。
	QOP bool
}

// Challenge 为来自 source 的请求生成 WWW-Authenticate 头的值。stale 为 true 时附带 stale=true。
func (a *Authenticator) Challenge(source string, stale bool) string {
	chal := digest.Challenge{
		Realm:     a.Realm,
		Nonce:     a.newNonce(source),
		Algorithm: "MD5",
		Stale:     stale,
	}
	if a.QOP {
		chal.QOP = []string{"auth"}
	}
	return chal.String()
}

// Verify 校验请求的摘要凭证，成功时返回 nil。
func (a *Authenticator) Verify(r DigestRequest) error {
	if strings.TrimSpace(r.Authorization) == "" {
		return ErrNoCredentials
	}
	cred, err := digest.ParseCredentials(r.Authorization)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadCredentials, err)
	}
	if cred.Username != r.ExpectedUser || cred.Realm != a.Realm {
		return fmt.Errorf("%w: user or realm mismatch", ErrBadCredentials)
	}
	if !sameSIPURI(cred.URI, r.RequestURI) {
		return fmt.Errorf("%w: uri %q does not match request-uri", ErrBadCredentials, cred.URI)
	}
	if alg := strings.ToUpper(cred.Algorithm); alg != "" && alg != "MD5" {
		return fmt.Errorf("%w: unsupported algorithm %q", ErrBadCredentials, cred.Algorithm)
	}
	password, ok := a.Passwords(cred.Username)
	if !ok {
		return fmt.Errorf("%w: unknown user", ErrBadCredentials)
	}
	issued, err := a.checkNonce(cred.Nonce, r.Source)
	if err != nil {
		return err
	}
	chal := &digest.Challenge{Realm: cred.Realm, Nonce: cred.Nonce, Opaque: cred.Opaque, Algorithm: cred.Algorithm}
	if cred.QOP != "" {
		chal.QOP = []string{cred.QOP}
	}
	want, err := digest.Digest(chal, digest.Options{
		Method:   r.Method,
		URI:      cred.URI,
		Username: cred.Username,
		Password: password,
		Cnonce:   cred.Cnonce,
		Count:    cred.Nc,
	})
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadCredentials, err)
	}
	if subtle.ConstantTimeCompare([]byte(strings.ToLower(cred.Response)), []byte(want.Response)) != 1 {
		return fmt.Errorf("%w: response mismatch", ErrBadCredentials)
	}
	// 摘要正确后才登记使用，避免未持有口令的一方消耗合法设备的 nonce。
	if a.Used != nil && !a.Used.Use(cred.Nonce, issued.Add(a.TTL)) {
		return fmt.Errorf("%w: nonce already used", ErrStaleNonce)
	}
	return nil
}

func (a *Authenticator) newNonce(source string) string {
	buf := make([]byte, nonceBodyLen, nonceBodyLen+nonceMACLen)
	binary.BigEndian.PutUint64(buf, uint64(a.Clock.Now().UnixNano()))
	_, _ = rand.Read(buf[nonceTSLen:]) // crypto/rand.Read 不会返回错误（Go 1.24+）
	buf = append(buf, a.mac(buf[:nonceBodyLen], source)...)
	return base64.RawURLEncoding.EncodeToString(buf)
}

// checkNonce 校验 nonce 的签名与有效期，返回签发时间。
func (a *Authenticator) checkNonce(nonce, source string) (time.Time, error) {
	raw, err := base64.RawURLEncoding.DecodeString(nonce)
	if err != nil || len(raw) != nonceBodyLen+nonceMACLen {
		return time.Time{}, fmt.Errorf("%w: malformed nonce", ErrBadCredentials)
	}
	if !hmac.Equal(raw[nonceBodyLen:], a.mac(raw[:nonceBodyLen], source)) {
		return time.Time{}, ErrNonceMismatch
	}
	issued := time.Unix(0, int64(binary.BigEndian.Uint64(raw[:nonceTSLen]))) //nolint:gosec // 已通过 HMAC 校验，值由本端签发
	age := a.Clock.Since(issued)
	if age < 0 || age > a.TTL {
		return time.Time{}, ErrStaleNonce
	}
	return issued, nil
}

func (a *Authenticator) mac(body []byte, source string) []byte {
	h := hmac.New(sha256.New, a.Key)
	h.Write(body)
	h.Write([]byte(a.Realm))
	h.Write([]byte{0})
	h.Write([]byte(source))
	return h.Sum(nil)[:nonceMACLen]
}

// sameSIPURI 比较两个 SIP URI 是否指向同一地址：忽略两端空白与尖括号、URI 参数与头部（; 与 ? 之后），
// scheme 与 host 不区分大小写，user 区分大小写（RFC 3261 §19.1.4）。
func sameSIPURI(a, b string) bool {
	na, oka := normalizeSIPURI(a)
	nb, okb := normalizeSIPURI(b)
	return oka && okb && na == nb
}

func normalizeSIPURI(s string) (string, bool) {
	s = strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(s), "<"), ">")
	if i := strings.IndexAny(s, ";?"); i >= 0 {
		s = s[:i]
	}
	scheme, rest, ok := strings.Cut(s, ":")
	if !ok || rest == "" {
		return "", false
	}
	user, host, hasUser := strings.Cut(rest, "@")
	if !hasUser {
		user, host = "", rest
	}
	if host == "" {
		return "", false
	}
	return strings.ToLower(scheme) + ":" + user + "@" + strings.ToLower(host), true
}

// MemoryNonceStore 是进程内的 NonceStore，只适用于单实例（验证与测试）；记录在 until 之后清理。
type MemoryNonceStore struct {
	// Clock 提供当前时间。
	Clock clock.Clock

	mu        sync.Mutex
	used      map[string]time.Time
	nextSweep time.Time
}

// nonceSweepInterval 是 MemoryNonceStore 清理过期记录的最小间隔。
const nonceSweepInterval = time.Minute

// Use 实现 NonceStore。
func (s *MemoryNonceStore) Use(nonce string, until time.Time) bool {
	now := s.Clock.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.used == nil {
		s.used = make(map[string]time.Time)
	}
	if !now.Before(s.nextSweep) {
		for k, exp := range s.used {
			if !now.Before(exp) {
				delete(s.used, k)
			}
		}
		s.nextSweep = now.Add(nonceSweepInterval)
	}
	if exp, ok := s.used[nonce]; ok && now.Before(exp) {
		return false
	}
	s.used[nonce] = until
	return true
}

// Len 返回当前记录数（含尚未清理的过期记录），用于测试与观测。
func (s *MemoryNonceStore) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.used)
}
