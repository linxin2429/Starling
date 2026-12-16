package crypto

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
)

const (
	transitKeyType          = "aes256-gcm96"
	transitCiphertextPrefix = "vault:v"
	transitMaxResponseBytes = 1 << 20
)

// ErrTransitKeyNotFound 表示 Transit 中不存在配置的密钥（需先由 iotctl 或 EnsureKey 创建）。
var ErrTransitKeyNotFound = errors.New("crypto: Transit 密钥不存在")

// TransitConfig 是 OpenBao / Vault Transit 配置。
type TransitConfig struct {
	// Address 为服务地址，如 https://openbao.iot-system.svc:8200。
	Address string `koanf:"address" secret:"dsn"`
	// Mount 为 Transit 引擎挂载路径，默认 transit。
	Mount string `koanf:"mount"`
	// KeyName 为 KEK 名称，默认 iot-kek。密钥必须是 derived 的 aes256-gcm96（EnsureKey 按此创建）。
	KeyName string `koanf:"key_name"`
	// Token 为访问令牌，应通过 *_FILE secret 文件注入；与 TokenFile 二选一，非空时生产环境执行密钥检查。
	Token string `koanf:"token" secret:"optional"`
	// TokenFile 为令牌文件路径，每次请求重新读取，配合 OpenBao Agent 自动续期的令牌使用。
	TokenFile string `koanf:"token_file" secret:"file"`
	// Namespace 为命名空间（X-Vault-Namespace），为空表示根命名空间。
	Namespace string `koanf:"namespace"`
	// Timeout 为单次请求超时，默认 5s。
	Timeout time.Duration `koanf:"timeout"`
	// CAFile 为校验服务端证书的 CA 文件，为空时使用系统根证书。
	CAFile string `koanf:"ca_file" secret:"ca"`
	// AllowInsecureHTTP 允许生产模式使用 http:// 地址。令牌与 DEK 明文会以明文 HTTP 传输，
	// 仅当链路已由服务网格 mTLS 或本机 OpenBao Agent（回环地址）保护时才可开启，并须在部署配置中注明理由。
	AllowInsecureHTTP bool `koanf:"allow_insecure_http"`
}

// DefaultTransitConfig 返回默认 Transit 配置。
func DefaultTransitConfig() TransitConfig {
	return TransitConfig{Mount: "transit", KeyName: "iot-kek", Timeout: 5 * time.Second}
}

// transitKeyNameRe 与 OpenBao / Vault 路由的密钥名规则一致（framework.GenericNameRegex）：
// 首尾为 \w，中间可含 - 与 .；不匹配的名称（如以 - 结尾）会被路由成 404。
var transitKeyNameRe = regexp.MustCompile(`^\w([\w.-]*\w)?$`)

// Validate 校验 Transit 配置。
func (c TransitConfig) Validate() error {
	u, err := url.Parse(c.Address)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("crypto: Transit 地址非法")
	}
	if strings.Trim(c.Mount, "/") == "" || !transitKeyNameRe.MatchString(c.KeyName) {
		return errors.New("crypto: Transit 的 mount 不能为空，key_name 只能由字母、数字、_ - . 组成，且首尾必须是字母、数字或 _")
	}
	if (c.Token == "") == (c.TokenFile == "") {
		return errors.New("crypto: Transit 的 token 与 token_file 必须且只能配置一个")
	}
	if c.Timeout <= 0 {
		return errors.New("crypto: Transit 超时必须为正数")
	}
	return nil
}

// TransitKMS 是基于 OpenBao / Vault Transit 的 KMS 实现，直接调用 HTTP API。
//
// KEK 使用 derived 密钥：aad 作为 Transit 的 context 参与密钥派生，datakey、decrypt、rewrap 都要求
// 相同的 context，因此 wrapped DEK 与租户、DEK 版本绑定；Rewrap 在 KMS 内完成，DEK 明文不出 KMS。
// （Transit 的 associated_data 参数不被 rewrap 支持，所以不使用它。）
type TransitKMS struct {
	cfg    TransitConfig
	base   string
	client *http.Client
}

var _ KMS = (*TransitKMS)(nil)

// NewTransitKMS 创建 Transit KMS。client 为 nil 时按配置创建（超时、CA）。
// Transit 地址属于平台基础设施而非租户提供的地址，因此不经过 pkg/egress。
func NewTransitKMS(cfg TransitConfig, client *http.Client) (*TransitKMS, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if client == nil {
		var err error
		if client, err = newTransitHTTPClient(cfg); err != nil {
			return nil, err
		}
	}
	base := strings.TrimRight(cfg.Address, "/") + "/v1/" + strings.Trim(cfg.Mount, "/")
	return &TransitKMS{cfg: cfg, base: base, client: client}, nil
}

func newTransitHTTPClient(cfg TransitConfig) (*http.Client, error) {
	tr, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("crypto: 默认 HTTP Transport 类型异常")
	}
	tr = tr.Clone()
	tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	if cfg.CAFile != "" {
		pem, err := os.ReadFile(filepath.Clean(cfg.CAFile))
		if err != nil {
			return nil, fmt.Errorf("crypto: 读取 Transit CA 证书: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("crypto: Transit CA 证书格式非法")
		}
		tr.TLSClientConfig.RootCAs = pool
	}
	return &http.Client{Transport: tr, Timeout: cfg.Timeout}, nil
}

type transitData struct {
	Ciphertext    string `json:"ciphertext"`
	Plaintext     string `json:"plaintext"`
	LatestVersion uint32 `json:"latest_version"`
	Derived       bool   `json:"derived"`
	Type          string `json:"type"`
}

// GenerateDataKey 调用 datakey/plaintext 生成 256 位数据密钥。
func (t *TransitKMS) GenerateDataKey(ctx context.Context, aad []byte) (plaintext, wrapped []byte, err error) {
	if len(aad) == 0 {
		return nil, nil, errEmptyTransitContext
	}
	var d transitData
	err = t.do(ctx, http.MethodPost, "/datakey/plaintext/"+t.key(),
		map[string]any{"context": b64(aad), "bits": KeySize * 8}, &d)
	if err != nil {
		return nil, nil, err
	}
	pt, err := base64.StdEncoding.DecodeString(d.Plaintext)
	if err != nil || len(pt) != KeySize || d.Ciphertext == "" {
		return nil, nil, errors.New("crypto: Transit datakey 响应格式非法")
	}
	return pt, []byte(d.Ciphertext), nil
}

// Wrap 调用 encrypt 加密数据密钥。
func (t *TransitKMS) Wrap(ctx context.Context, plaintext, aad []byte) ([]byte, error) {
	if len(aad) == 0 {
		return nil, errEmptyTransitContext
	}
	var d transitData
	if err := t.do(ctx, http.MethodPost, "/encrypt/"+t.key(),
		map[string]any{"plaintext": b64(plaintext), "context": b64(aad)}, &d); err != nil {
		return nil, err
	}
	if d.Ciphertext == "" {
		return nil, errors.New("crypto: Transit encrypt 响应格式非法")
	}
	return []byte(d.Ciphertext), nil
}

// Unwrap 调用 decrypt 解密数据密钥；context 不匹配或密文被篡改时返回 ErrDecrypt。
func (t *TransitKMS) Unwrap(ctx context.Context, wrapped, aad []byte) ([]byte, error) {
	if len(aad) == 0 {
		return nil, errEmptyTransitContext
	}
	var d transitData
	if err := t.do(ctx, http.MethodPost, "/decrypt/"+t.key(),
		map[string]any{"ciphertext": string(wrapped), "context": b64(aad)}, &d); err != nil {
		return nil, err
	}
	pt, err := base64.StdEncoding.DecodeString(d.Plaintext)
	if err != nil {
		return nil, errors.New("crypto: Transit decrypt 响应格式非法")
	}
	return pt, nil
}

// Rewrap 调用 rewrap 把数据密钥重新加密到最新 KEK 版本。
func (t *TransitKMS) Rewrap(ctx context.Context, wrapped, aad []byte) ([]byte, error) {
	if len(aad) == 0 {
		return nil, errEmptyTransitContext
	}
	var d transitData
	if err := t.do(ctx, http.MethodPost, "/rewrap/"+t.key(),
		map[string]any{"ciphertext": string(wrapped), "context": b64(aad)}, &d); err != nil {
		return nil, err
	}
	if d.Ciphertext == "" {
		return nil, errors.New("crypto: Transit rewrap 响应格式非法")
	}
	return []byte(d.Ciphertext), nil
}

// CurrentVersion 读取密钥的 latest_version。
func (t *TransitKMS) CurrentVersion(ctx context.Context) (uint32, error) {
	var d transitData
	if err := t.do(ctx, http.MethodGet, "/keys/"+t.key(), nil, &d); err != nil {
		return 0, err
	}
	return d.LatestVersion, nil
}

// WrappedVersion 解析 "vault:v<版本>:<密文>" 中的版本号。
func (t *TransitKMS) WrappedVersion(wrapped []byte) (uint32, error) {
	rest, ok := strings.CutPrefix(string(wrapped), transitCiphertextPrefix)
	if !ok {
		return 0, ErrCiphertextMalformed
	}
	ver, _, ok := strings.Cut(rest, ":")
	if !ok {
		return 0, ErrCiphertextMalformed
	}
	v, err := strconv.ParseUint(ver, 10, 32)
	if err != nil || v == 0 {
		return 0, ErrCiphertextMalformed
	}
	return uint32(v), nil
}

// EnsureKey 确保 KEK 存在：不存在时创建 derived 的 aes256-gcm96 密钥；已存在但类型或 derived 属性不符时返回错误。
// 供 iotctl 初始化与测试使用，需要令牌具备 keys 路径的写权限。
func (t *TransitKMS) EnsureKey(ctx context.Context) error {
	var d transitData
	err := t.do(ctx, http.MethodGet, "/keys/"+t.key(), nil, &d)
	switch {
	case errors.Is(err, ErrTransitKeyNotFound):
		return t.do(ctx, http.MethodPost, "/keys/"+t.key(),
			map[string]any{"type": transitKeyType, "derived": true}, nil)
	case err != nil:
		return err
	case !d.Derived || d.Type != transitKeyType:
		return fmt.Errorf("crypto: Transit 密钥 %s 已存在，但不是 derived 的 %s（实际 type=%s derived=%t）",
			t.cfg.KeyName, transitKeyType, d.Type, d.Derived)
	default:
		return nil
	}
}

// Rotate 轮换 KEK（生成新版本）；之后应执行 Envelope.RewrapDEKs 把已有 DEK 升级到新版本。
func (t *TransitKMS) Rotate(ctx context.Context) error {
	return t.do(ctx, http.MethodPost, "/keys/"+t.key()+"/rotate", nil, nil)
}

var errEmptyTransitContext = errors.New("crypto: Transit derived 密钥要求非空的 aad（context）")

func (t *TransitKMS) key() string { return url.PathEscape(t.cfg.KeyName) }

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

func (t *TransitKMS) token() (string, error) {
	if t.cfg.TokenFile == "" {
		return t.cfg.Token, nil
	}
	b, err := os.ReadFile(filepath.Clean(t.cfg.TokenFile))
	if err != nil {
		return "", fmt.Errorf("crypto: 读取 Transit 令牌文件: %w", err)
	}
	return strings.TrimSpace(string(b)), nil
}

// do 发送请求并把响应的 data 字段解码到 out；按状态码归类错误。
func (t *TransitKMS) do(ctx context.Context, method, path string, body, out any) error {
	req, err := t.newRequest(ctx, method, path, body)
	if err != nil {
		return err
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return errorx.Unavailable(errorx.ReasonUnavailable, "KMS 暂不可用").WithCause(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, transitMaxResponseBytes))
	if err != nil {
		return errorx.Unavailable(errorx.ReasonUnavailable, "KMS 暂不可用").WithCause(err)
	}
	if resp.StatusCode/100 != 2 {
		return transitStatusError(path, resp.StatusCode, raw)
	}
	if out == nil {
		return nil
	}
	var env struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil || len(env.Data) == 0 {
		return fmt.Errorf("crypto: Transit %s 响应格式非法", path)
	}
	if err := json.Unmarshal(env.Data, out); err != nil {
		return fmt.Errorf("crypto: 解析 Transit %s 响应: %w", path, err)
	}
	return nil
}

func (t *TransitKMS) newRequest(ctx context.Context, method, path string, body any) (*http.Request, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("crypto: 编码 Transit 请求: %w", err)
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, t.base+path, rd)
	if err != nil {
		return nil, fmt.Errorf("crypto: 构造 Transit 请求: %w", err)
	}
	tok, err := t.token()
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Vault-Token", tok)
	req.Header.Set("Content-Type", "application/json")
	if t.cfg.Namespace != "" {
		req.Header.Set("X-Vault-Namespace", t.cfg.Namespace)
	}
	return req, nil
}

// transitStatusError 把非 2xx 响应归类：5xx 与 429 为可重试的 UNAVAILABLE；decrypt / rewrap 的 400 为 ErrDecrypt；
// 404 为 ErrTransitKeyNotFound；其余保留状态码与错误信息（Transit 的错误信息不含密钥材料）。
func transitStatusError(path string, status int, raw []byte) error {
	var body struct {
		Errors []string `json:"errors"`
	}
	_ = json.Unmarshal(raw, &body) // 错误响应体不一定是 JSON，解析失败时只保留状态码
	msg := strings.Join(body.Errors, "; ")
	switch {
	case status >= http.StatusInternalServerError || status == http.StatusTooManyRequests:
		return errorx.Unavailable(errorx.ReasonUnavailable, "KMS 暂不可用").
			WithCause(fmt.Errorf("transit %s 返回 %d: %s", path, status, msg))
	case status == http.StatusBadRequest &&
		(strings.HasPrefix(path, "/decrypt/") || strings.HasPrefix(path, "/rewrap/")):
		return fmt.Errorf("%w: transit 返回 %s", ErrDecrypt, msg)
	case status == http.StatusNotFound:
		return fmt.Errorf("%w: %s", ErrTransitKeyNotFound, path)
	default:
		return fmt.Errorf("crypto: transit %s 返回 %d: %s", path, status, msg)
	}
}
