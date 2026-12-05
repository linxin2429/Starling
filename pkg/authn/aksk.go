package authn

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// AK/SK 签名的请求头与常量。
const (
	// HeaderAccessKey 携带 AccessKey。
	HeaderAccessKey = "X-Iot-AccessKey"
	// HeaderTimestamp 携带签名时间（Unix 秒）。
	HeaderTimestamp = "X-Iot-Timestamp"
	// HeaderNonce 携带随机串（16～64 位，字符集 [A-Za-z0-9_-]），时间窗内不可重复。
	HeaderNonce = "X-Iot-Nonce"
	// HeaderSignature 携带签名（HMAC-SHA256 的小写十六进制）。
	HeaderSignature = "X-Iot-Signature"
	// HeaderSignatureVersion 携带签名版本。
	HeaderSignatureVersion = "X-Iot-Signature-Version"

	// SignatureVersion1 是当前签名版本。
	SignatureVersion1 = "v1"
	// SignatureAlgorithm 是待签字符串的算法标识。
	SignatureAlgorithm = "IOT-HMAC-SHA256"

	// DefaultSignatureWindow 是默认时间窗：时间戳与服务端时间偏差不超过 5 分钟（SEC-42）。
	DefaultSignatureWindow = 5 * time.Minute
	// DefaultMaxSignedBodyBytes 是校验签名时读取请求体的默认上限。
	DefaultMaxSignedBodyBytes = 10 << 20
)

// signedHeaders 是参与签名的请求头（小写、字典序），写入规范请求。
var signedHeaders = []string{"content-type", "host", "x-iot-nonce", "x-iot-timestamp"}

var (
	nonceRe     = regexp.MustCompile(`^[A-Za-z0-9_-]{16,64}$`)
	accessKeyRe = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)
	signatureRe = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// SigningInput 是计算 AK/SK 签名所需的请求要素。签名方与校验方从各自看到的请求构造它。
type SigningInput struct {
	// Method 为 HTTP 方法（大写）。
	Method string
	// Path 为解码后的请求路径（url.URL.Path），规范化时按 RFC 3986 重新编码。
	Path string
	// RawQuery 为原始查询串（url.URL.RawQuery）。
	RawQuery string
	// Host 为请求的 Host（含非默认端口）。
	Host string
	// ContentType 为 Content-Type 头（无请求体时可为空）。
	ContentType string
	// Timestamp 为 X-Iot-Timestamp 的值。
	Timestamp string
	// Nonce 为 X-Iot-Nonce 的值。
	Nonce string
	// BodySHA256 为请求体 SHA-256 的小写十六进制（空请求体为空串的摘要）。
	BodySHA256 string
}

// CanonicalRequest 返回规范请求：
//
//	METHOD \n 规范路径 \n 规范查询串 \n 规范头（每行 name:value）\n \n 签名头列表 \n 请求体摘要
func (in SigningInput) CanonicalRequest() (string, error) {
	query, err := canonicalQuery(in.RawQuery)
	if err != nil {
		return "", err
	}
	values := []string{
		strings.TrimSpace(in.ContentType), strings.ToLower(strings.TrimSpace(in.Host)),
		strings.TrimSpace(in.Nonce), strings.TrimSpace(in.Timestamp),
	}
	var b strings.Builder
	b.WriteString(strings.ToUpper(in.Method) + "\n")
	b.WriteString(canonicalPath(in.Path) + "\n")
	b.WriteString(query + "\n")
	for i, h := range signedHeaders {
		b.WriteString(h + ":" + values[i] + "\n")
	}
	b.WriteString("\n" + strings.Join(signedHeaders, ";") + "\n")
	b.WriteString(in.BodySHA256)
	return b.String(), nil
}

// StringToSign 返回待签字符串：IOT-HMAC-SHA256 \n 时间戳 \n nonce \n hex(sha256(规范请求))。
func (in SigningInput) StringToSign() (string, error) {
	cr, err := in.CanonicalRequest()
	if err != nil {
		return "", err
	}
	return SignatureAlgorithm + "\n" + in.Timestamp + "\n" + in.Nonce + "\n" + crypto.SHA256Hex([]byte(cr)), nil
}

// Sign 用 SK 计算签名（HMAC-SHA256 小写十六进制）。
func (in SigningInput) Sign(secret []byte) (string, error) {
	sts, err := in.StringToSign()
	if err != nil {
		return "", err
	}
	return crypto.HMACSHA256Hex(secret, []byte(sts)), nil
}

// canonicalPath 按 RFC 3986 编码路径中除 / 与非保留字符以外的字节；空路径为 /。
func canonicalPath(p string) string {
	if p == "" {
		return "/"
	}
	return uriEncode(p, true)
}

// canonicalQuery 解码查询参数后按 RFC 3986 重新编码，按键、值排序后以 & 连接。
func canonicalQuery(raw string) (string, error) {
	type kv struct{ k, v string }
	var pairs []kv
	for part := range strings.SplitSeq(raw, "&") {
		if part == "" {
			continue
		}
		k, v, _ := strings.Cut(part, "=")
		dk, err := url.QueryUnescape(k)
		if err != nil {
			return "", fmt.Errorf("authn: 查询参数编码非法: %w", err)
		}
		dv, err := url.QueryUnescape(v)
		if err != nil {
			return "", fmt.Errorf("authn: 查询参数编码非法: %w", err)
		}
		pairs = append(pairs, kv{uriEncode(dk, false), uriEncode(dv, false)})
	}
	slices.SortFunc(pairs, func(a, b kv) int { return cmp.Or(cmp.Compare(a.k, b.k), cmp.Compare(a.v, b.v)) })
	parts := make([]string, 0, len(pairs))
	for _, p := range pairs {
		parts = append(parts, p.k+"="+p.v)
	}
	return strings.Join(parts, "&"), nil
}

// uriEncode 按 RFC 3986 百分号编码（大写十六进制），保留 A-Z a-z 0-9 - _ . ~，keepSlash 时保留 /。
func uriEncode(s string, keepSlash bool) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		c := s[i]
		switch {
		case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9',
			c == '-', c == '_', c == '.', c == '~', keepSlash && c == '/':
			b.WriteByte(c)
		default:
			b.WriteByte('%')
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&0x0f])
		}
	}
	return b.String()
}

// requestHost 返回请求的 Host：服务端请求取 r.Host，客户端请求未设置 Host 时取 URL.Host。
func requestHost(r *http.Request) string {
	if r.Host != "" {
		return r.Host
	}
	return r.URL.Host
}

// readBody 读取请求体（最多 limit 字节，limit ≤ 0 表示不限），并替换为可重复读取的副本。
func readBody(r *http.Request, limit int64) ([]byte, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, nil
	}
	rd := io.Reader(r.Body)
	if limit > 0 {
		rd = io.LimitReader(r.Body, limit+1)
	}
	body, err := io.ReadAll(rd)
	_ = r.Body.Close() // 已读完，关闭错误不影响结果
	if err != nil {
		return nil, fmt.Errorf("authn: 读取请求体: %w", err)
	}
	if limit > 0 && int64(len(body)) > limit {
		return nil, errBodyTooLarge
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }
	return body, nil
}

var errBodyTooLarge = errorx.InvalidArgument(errorx.ReasonInvalidArgument, "请求体超过签名校验的大小上限")

// AKSKSigner 为出站请求添加 AK/SK 签名头（开放平台 SDK、iotctl 与测试使用）。可并发使用。
type AKSKSigner struct {
	accessKey string
	secret    []byte
	clk       clock.Clock
}

// NewAKSKSigner 创建签名器。secret 在构造时复制。
func NewAKSKSigner(accessKey string, secret []byte, clk clock.Clock) (*AKSKSigner, error) {
	if !accessKeyRe.MatchString(accessKey) || len(secret) == 0 {
		return nil, errors.New("authn: AccessKey 格式非法或 SecretKey 为空")
	}
	return &AKSKSigner{accessKey: accessKey, secret: slices.Clone(secret), clk: clk}, nil
}

// Sign 读取请求体计算摘要（并替换为可重复读取的副本），生成随机 nonce，设置全部签名头。
func (s *AKSKSigner) Sign(r *http.Request) error {
	body, err := readBody(r, 0)
	if err != nil {
		return err
	}
	ts := strconv.FormatInt(s.clk.Now().Unix(), 10)
	nonce := crypto.RandomToken(18) // 24 个 base64url 字符
	in := SigningInput{
		Method: r.Method, Path: r.URL.Path, RawQuery: r.URL.RawQuery, Host: requestHost(r),
		ContentType: r.Header.Get("Content-Type"), Timestamp: ts, Nonce: nonce,
		BodySHA256: crypto.SHA256Hex(body),
	}
	sig, err := in.Sign(s.secret)
	if err != nil {
		return err
	}
	r.Header.Set(HeaderAccessKey, s.accessKey)
	r.Header.Set(HeaderTimestamp, ts)
	r.Header.Set(HeaderNonce, nonce)
	r.Header.Set(HeaderSignatureVersion, SignatureVersion1)
	r.Header.Set(HeaderSignature, sig)
	return nil
}

// SecretLookup 按 AccessKey 返回明文 SK（iam 客户端实现，SK 以信封加密存储）。
// AccessKey 不存在或已禁用时返回 NOT_FOUND 类别的错误，校验方统一映射为 ErrSignatureInvalid，避免枚举。
type SecretLookup interface {
	SecretKey(ctx context.Context, accessKey string) ([]byte, error)
}

// AKSKConfig 是 AK/SK 校验配置。
type AKSKConfig struct {
	// Window 为允许的时间偏差，默认 5m；nonce 的去重时长为 2 × Window。
	Window time.Duration `koanf:"window"`
	// MaxBodyBytes 为读取请求体的上限，默认 10 MiB。
	MaxBodyBytes int64 `koanf:"max_body_bytes"`
}

// DefaultAKSKConfig 返回默认配置。
func DefaultAKSKConfig() AKSKConfig {
	return AKSKConfig{Window: DefaultSignatureWindow, MaxBodyBytes: DefaultMaxSignedBodyBytes}
}

// AKSKVerifier 校验 AK/SK 签名请求（apigw 使用）。可并发使用。
type AKSKVerifier struct {
	cfg       AKSKConfig
	secrets   SecretLookup
	nonces    NonceStore
	clk       clock.Clock
	postCheck PostSignatureCheck
}

// PostSignatureCheck 是签名校验通过之后、占用 nonce 之前执行的检查（如应用的来源 IP 白名单）。
// 返回的错误由 Verify 原样返回，且不占用 nonce：只有持有 SK 的调用方能看到该错误，不能借此探测 AccessKey 是否存在。
type PostSignatureCheck func(ctx context.Context, r *http.Request, accessKey string) error

// AKSKOption 定制 AKSKVerifier。
type AKSKOption func(*AKSKVerifier)

// WithPostSignatureCheck 设置签名校验通过后的检查。
func WithPostSignatureCheck(check PostSignatureCheck) AKSKOption {
	return func(v *AKSKVerifier) { v.postCheck = check }
}

// NewAKSKVerifier 创建校验器。
func NewAKSKVerifier(cfg AKSKConfig, secrets SecretLookup, nonces NonceStore, clk clock.Clock, opts ...AKSKOption,
) (*AKSKVerifier, error) {
	if cfg.Window <= 0 || cfg.MaxBodyBytes <= 0 {
		return nil, errors.New("authn: AK/SK 时间窗与请求体上限必须为正数")
	}
	if secrets == nil || nonces == nil || clk == nil {
		return nil, errors.New("authn: AK/SK 校验器的 SecretLookup、NonceStore、Clock 不能为空")
	}
	v := &AKSKVerifier{cfg: cfg, secrets: secrets, nonces: nonces, clk: clk}
	for _, o := range opts {
		o(v)
	}
	return v, nil
}

// Verify 校验请求签名，成功时返回 AccessKey；请求体被替换为可重复读取的副本，供后续处理使用。
//
// 校验顺序：头部格式 → 时间窗 → 查 SK → 常量时间比较签名 → 签名后检查（WithPostSignatureCheck）→ nonce 去重。
// nonce 在签名与签名后检查都通过后才占用，避免攻击者用伪造请求消耗合法客户端的 nonce。
func (v *AKSKVerifier) Verify(ctx context.Context, r *http.Request) (string, error) {
	ak, ts, nonce, sig, err := v.parseHeaders(r)
	if err != nil {
		return "", err
	}
	if err := v.checkTimestamp(ts); err != nil {
		return "", err
	}
	secret, err := v.secrets.SecretKey(ctx, ak)
	if err != nil {
		if errorx.IsCode(err, errorx.CodeNotFound) {
			return "", ErrSignatureInvalid.WithCause(err)
		}
		return "", fmt.Errorf("authn: 查询 AccessKey: %w", err)
	}
	body, err := readBody(r, v.cfg.MaxBodyBytes)
	if err != nil {
		return "", err
	}
	in := SigningInput{
		Method: r.Method, Path: r.URL.Path, RawQuery: r.URL.RawQuery, Host: requestHost(r),
		ContentType: r.Header.Get("Content-Type"), Timestamp: ts, Nonce: nonce, BodySHA256: crypto.SHA256Hex(body),
	}
	want, err := in.Sign(secret)
	if err != nil {
		return "", ErrSignatureInvalid.WithCause(err)
	}
	if !crypto.EqualString(want, sig) {
		return "", ErrSignatureInvalid
	}
	if v.postCheck != nil {
		if err := v.postCheck(ctx, r, ak); err != nil {
			return "", err
		}
	}
	fresh, err := v.nonces.Claim(ctx, ak+":"+nonce, 2*v.cfg.Window)
	if err != nil {
		return "", fmt.Errorf("authn: 记录 nonce: %w", err)
	}
	if !fresh {
		return "", ErrNonceReplayed
	}
	return ak, nil
}

func (v *AKSKVerifier) parseHeaders(r *http.Request) (ak, ts, nonce, sig string, err error) {
	h := r.Header
	ak, ts, nonce, sig = h.Get(HeaderAccessKey), h.Get(HeaderTimestamp), h.Get(HeaderNonce), h.Get(HeaderSignature)
	if h.Get(HeaderSignatureVersion) != SignatureVersion1 {
		return "", "", "", "", ErrSignatureInvalid.WithCause(errors.New("authn: 签名版本不支持"))
	}
	if !accessKeyRe.MatchString(ak) || !nonceRe.MatchString(nonce) || !signatureRe.MatchString(sig) {
		return "", "", "", "", ErrSignatureInvalid.WithCause(errors.New("authn: 签名头缺失或格式非法"))
	}
	return ak, ts, nonce, sig, nil
}

func (v *AKSKVerifier) checkTimestamp(ts string) error {
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return ErrSignatureInvalid.WithCause(errors.New("authn: 时间戳格式非法"))
	}
	skew := v.clk.Now().Sub(time.Unix(sec, 0))
	if skew > v.cfg.Window || skew < -v.cfg.Window {
		return ErrSignatureExpired
	}
	return nil
}
