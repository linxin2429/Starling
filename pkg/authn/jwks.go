package authn

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/singleflight"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/metrics"
)

const (
	jwkKeyType   = "OKP"
	jwkCurve     = "Ed25519"
	jwkUseSig    = "sig"
	jwtAlgorithm = "EdDSA"

	maxJWKSBytes = 1 << 20
)

// JWK 是 Ed25519 公钥的 JSON Web Key 表示（RFC 8037）。
type JWK struct {
	// Kty 固定为 OKP。
	Kty string `json:"kty"`
	// Crv 固定为 Ed25519。
	Crv string `json:"crv"`
	// X 为公钥的 base64url（无填充）编码。
	X string `json:"x"`
	// Kid 为密钥标识。
	Kid string `json:"kid"`
	// Use 为用途，固定为 sig。
	Use string `json:"use,omitempty"`
	// Alg 为算法，固定为 EdDSA。
	Alg string `json:"alg,omitempty"`
}

// JWKS 是 JSON Web Key Set。
type JWKS struct {
	// Keys 为公钥列表。
	Keys []JWK `json:"keys"`
}

// JWKS 返回密钥集中全部公钥的 JWKS 表示（按加入顺序）。
func (s *KeySet) JWKS() JWKS { return jwksOf(s.publicKeys()) }

// jwksOf 把 Ed25519 公钥列表按原顺序转换为 JWKS。
func jwksOf(pubs []PublicKey) JWKS {
	out := JWKS{Keys: make([]JWK, 0, len(pubs))}
	for _, p := range pubs {
		out.Keys = append(out.Keys, JWK{
			Kty: jwkKeyType, Crv: jwkCurve, X: base64.RawURLEncoding.EncodeToString(p.Key),
			Kid: p.ID, Use: jwkUseSig, Alg: jwtAlgorithm,
		})
	}
	return out
}

// PublicKeys 解析 JWKS 中的 Ed25519 签名公钥；忽略其他类型、曲线或用途的密钥，kid 重复或公钥非法时返回错误。
func (j JWKS) PublicKeys() ([]PublicKey, error) {
	out := make([]PublicKey, 0, len(j.Keys))
	seen := make(map[string]bool, len(j.Keys))
	for _, k := range j.Keys {
		if k.Kty != jwkKeyType || k.Crv != jwkCurve || (k.Use != "" && k.Use != jwkUseSig) ||
			(k.Alg != "" && k.Alg != jwtAlgorithm) {
			continue
		}
		x, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil || len(x) != ed25519.PublicKeySize || k.Kid == "" {
			return nil, fmt.Errorf("authn: JWKS 中的密钥 %q 非法", k.Kid)
		}
		if seen[k.Kid] {
			return nil, fmt.Errorf("authn: JWKS 中的密钥标识 %q 重复", k.Kid)
		}
		seen[k.Kid] = true
		out = append(out, PublicKey{ID: k.Kid, Key: x})
	}
	return out, nil
}

// JWKSHandler 返回发布密钥集公钥的 HTTP 处理器（GET / HEAD），响应带 Cache-Control: max-age。
// 每次请求读取 KeySet 的当前状态，因此轮换后立即生效。
func JWKSHandler(ks *KeySet, maxAge time.Duration) http.Handler {
	cacheControl := cacheControlOf(maxAge)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		if err := writeJWKS(w, r, ks.JWKS(), cacheControl); err != nil {
			http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		}
	})
}

// RemoteJWKSHandler 返回转发发布远程 JWKS 缓存内容的 HTTP 处理器（GET / HEAD，apigw 北向 /.well-known/jwks.json），
// 响应带 Cache-Control: max-age。内容取自 (*RemoteJWKS).JWKS，不反向代理上游。
// 非 GET / HEAD 请求（METHOD_NOT_ALLOWED，带 Allow 头）与 JWKS 不可用（UNAVAILABLE）交给 onError 写出，
// 调用方通常传 httpx.ErrorWriter.Write，以统一错误体响应。
func RemoteJWKSHandler(rj *RemoteJWKS, maxAge time.Duration,
	onError func(w http.ResponseWriter, r *http.Request, err error),
) http.Handler {
	cacheControl := cacheControlOf(maxAge)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			onError(w, r, errorx.Unimplemented(errorx.ReasonMethodNotAllowed, "请求方法不被允许"))
			return
		}
		set, err := rj.JWKS(r.Context())
		if err == nil {
			err = writeJWKS(w, r, set, cacheControl)
		}
		if err != nil {
			onError(w, r, err)
		}
	})
}

func cacheControlOf(maxAge time.Duration) string {
	return "public, max-age=" + strconv.Itoa(int(maxAge.Seconds()))
}

// writeJWKS 以 application/jwk-set+json 写出 JWKS；只有编码失败时返回错误（此时尚未写出任何内容）。
func writeJWKS(w http.ResponseWriter, r *http.Request, set JWKS, cacheControl string) error {
	body, err := json.Marshal(set)
	if err != nil {
		return fmt.Errorf("authn: 编码 JWKS: %w", err)
	}
	w.Header().Set("Content-Type", "application/jwk-set+json")
	w.Header().Set("Cache-Control", cacheControl)
	if r.Method == http.MethodHead {
		return nil
	}
	_, _ = w.Write(body) // 写响应失败说明客户端已断开，无需处理
	return nil
}

// RemoteJWKSConfig 是远程 JWKS 配置。
type RemoteJWKSConfig struct {
	// URL 为 JWKS 地址，如 http://iam.iot-system.svc:8080/.well-known/jwks.json。
	URL string `koanf:"url" secret:"dsn"`
	// RefreshInterval 为正常刷新周期，默认 10m。
	RefreshInterval time.Duration `koanf:"refresh_interval"`
	// MinRefreshInterval 为两次拉取之间的最小间隔，默认 30s；遇到未知 kid 时也不会比它更频繁地拉取。
	MinRefreshInterval time.Duration `koanf:"min_refresh_interval"`
	// MaxStale 为拉取失败时继续使用旧数据的最长时间（自上次成功拉取起算），默认 24h。
	MaxStale time.Duration `koanf:"max_stale"`
	// Timeout 为单次拉取超时，默认 5s。
	Timeout time.Duration `koanf:"timeout"`
}

// DefaultRemoteJWKSConfig 返回默认配置。
func DefaultRemoteJWKSConfig(url string) RemoteJWKSConfig {
	return RemoteJWKSConfig{
		URL: url, RefreshInterval: 10 * time.Minute, MinRefreshInterval: 30 * time.Second,
		MaxStale: 24 * time.Hour, Timeout: 5 * time.Second,
	}
}

// RemoteJWKS 远程拉取并缓存 JWKS，实现 KeyResolver：
//
//   - 缓存超过 RefreshInterval 或遇到未知 kid 时刷新；成功拉取后至少间隔 MinRefreshInterval 才再次拉取；
//   - 拉取失败后按指数退避重试（从 jwksRetryBase 起翻倍，上限 MinRefreshInterval），避免冷启动时一次失败就长时间不可用；
//   - 并发刷新合并为一次请求；按需刷新在合并后的拉取函数内重新检查拉取间隔，
//     调用方读取缓存状态之后刚完成的拉取不会被重复发起（L-41，见 refreshIfDue）；
//   - 拉取失败时在 MaxStale 内继续使用旧数据。
//
// 刷新方式为按需刷新加可选的后台 Run：Run 按 RefreshInterval 周期刷新，使没有请求的副本缓存与拉取指标也保持新鲜。
//
// 拉取由调用方按需触发，但与调用方的 ctx 解耦：使用 context.WithoutCancel 加 Timeout 作为拉取的 ctx，
// 单个请求被取消只会让该调用方提前返回，拉取在后台继续完成（至多持续 Timeout），结果供后续调用使用。
type RemoteJWKS struct {
	cfg    RemoteJWKSConfig
	client *http.Client
	clk    clock.Clock
	sf     singleflight.Group

	metrics   *jwksMetrics // 可为 nil
	mu        sync.RWMutex
	keys      map[string]ed25519.PublicKey // 由 mu 保护
	set       JWKS                         // 由 mu 保护：与 keys 对应的公钥列表（保持上游顺序），供北向发布
	fetchedAt time.Time                    // 由 mu 保护：上次成功拉取时间
	nextFetch time.Time                    // 由 mu 保护：最早允许下次拉取的时间（拉取完成后更新）
	failures  int                          // 由 mu 保护：连续拉取失败次数
	lastErr   error                        // 由 mu 保护：最近一次拉取的错误（成功为 nil）
}

// jwksRetryBase 是拉取失败后的首次重试间隔，之后翻倍，上限为 MinRefreshInterval。
const jwksRetryBase = time.Second

// JWKS 拉取结果（iot_authn_jwks_fetches_total 的 result 标签）。
const (
	jwksResultSuccess = "success"
	jwksResultError   = "error"
)

var _ KeyResolver = (*RemoteJWKS)(nil)

// jwksMetrics 是远程 JWKS 的拉取指标。
type jwksMetrics struct {
	fetches     *prometheus.CounterVec
	lastSuccess prometheus.Gauge
}

// RemoteJWKSOption 定制 RemoteJWKS。
type RemoteJWKSOption func(*remoteJWKSOptions)

type remoteJWKSOptions struct {
	reg prometheus.Registerer
}

// WithRemoteJWKSMetrics 注册拉取指标：iot_authn_jwks_fetches_total{result="success|error"} 与
// iot_authn_jwks_last_success_timestamp_seconds（最近一次成功拉取的 Unix 时间，从未成功为 0），用于 JWKS 陈旧告警。
func WithRemoteJWKSMetrics(reg prometheus.Registerer) RemoteJWKSOption {
	return func(o *remoteJWKSOptions) { o.reg = reg }
}

func newJWKSMetrics(reg prometheus.Registerer) (*jwksMetrics, error) {
	m := &jwksMetrics{
		fetches: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "authn", Name: "jwks_fetches_total",
			Help: "远程 JWKS 拉取次数，result 为 success / error。",
		}, []string{"result"}),
		lastSuccess: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: "authn", Name: "jwks_last_success_timestamp_seconds",
			Help: "最近一次成功拉取远程 JWKS 的 Unix 时间（秒），从未成功为 0。",
		}),
	}
	for _, c := range []prometheus.Collector{m.fetches, m.lastSuccess} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("authn: 注册 JWKS 指标: %w", err)
		}
	}
	m.fetches.WithLabelValues(jwksResultSuccess)
	m.fetches.WithLabelValues(jwksResultError)
	return m, nil
}

// NewRemoteJWKS 创建远程 JWKS 缓存。client 为 nil 时使用带超时的默认客户端；
// 平台内部地址（iam）可直接访问，访问外部身份源（OIDC）时调用方应传入 pkg/egress 的客户端。
func NewRemoteJWKS(cfg RemoteJWKSConfig, client *http.Client, clk clock.Clock, opts ...RemoteJWKSOption,
) (*RemoteJWKS, error) {
	if cfg.URL == "" {
		return nil, errors.New("authn: JWKS 地址不能为空")
	}
	if cfg.RefreshInterval <= 0 || cfg.MinRefreshInterval <= 0 || cfg.MaxStale <= 0 || cfg.Timeout <= 0 {
		return nil, errors.New("authn: JWKS 的刷新周期、最小间隔、最长沿用时间与超时必须为正数")
	}
	var o remoteJWKSOptions
	for _, opt := range opts {
		opt(&o)
	}
	if client == nil {
		client = &http.Client{Timeout: cfg.Timeout}
	}
	r := &RemoteJWKS{cfg: cfg, client: client, clk: clk}
	if o.reg != nil {
		m, err := newJWKSMetrics(o.reg)
		if err != nil {
			return nil, err
		}
		r.metrics = m
	}
	return r, nil
}

// JWKS 返回缓存的 JWKS（与上游内容、顺序一致），供北向重新发布；按与 PublicKey 相同的规则按需刷新。
// 缓存超过 RefreshInterval 时先尝试刷新，刷新失败但仍在 MaxStale 内时返回旧数据；
// 从未成功拉取或已超过 MaxStale 时返回 UNAVAILABLE；调用方 ctx 先结束且没有可用数据时返回 ctx 的错误。
func (r *RemoteJWKS) JWKS(ctx context.Context) (JWKS, error) {
	now := r.clk.Now()
	r.mu.RLock()
	fresh := !r.fetchedAt.IsZero() && now.Sub(r.fetchedAt) < r.cfg.RefreshInterval
	r.mu.RUnlock()
	var refreshErr error
	if !fresh {
		refreshErr = r.refreshIfDue(ctx)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !r.fetchedAt.IsZero() && r.clk.Since(r.fetchedAt) < r.cfg.MaxStale {
		return JWKS{Keys: slices.Clone(r.set.Keys)}, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return JWKS{}, ctxErr
	}
	if refreshErr == nil {
		refreshErr = r.lastErr
	}
	if refreshErr == nil {
		refreshErr = errors.New("authn: JWKS 尚未成功拉取")
	}
	return JWKS{}, errJWKSUnavailable(refreshErr)
}

// PublicKey 返回 kid 对应的公钥，按需刷新缓存。
func (r *RemoteJWKS) PublicKey(ctx context.Context, kid string) (ed25519.PublicKey, error) {
	now := r.clk.Now()
	r.mu.RLock()
	key, found := r.keys[kid]
	fresh := !r.fetchedAt.IsZero() && now.Sub(r.fetchedAt) < r.cfg.RefreshInterval
	canFetch := !now.Before(r.nextFetch)
	hasData := !r.fetchedAt.IsZero() && now.Sub(r.fetchedAt) < r.cfg.MaxStale
	r.mu.RUnlock()

	if found && fresh {
		return key, nil
	}
	if !canFetch {
		return r.fallback(kid, found && hasData, key)
	}
	if err := r.refreshIfDue(ctx); err != nil {
		if found && hasData {
			return key, nil // 拉取失败或调用方已取消，沿用旧数据
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr // 调用方已取消，拉取在后台继续
		}
		if hasData {
			return nil, ErrKeyNotFound
		}
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if key, ok := r.keys[kid]; ok {
		return key, nil
	}
	return nil, ErrKeyNotFound
}

// fallback 处理处于最小拉取间隔内的情况：有可用旧数据时使用，否则视为未知 kid 或不可用。
func (r *RemoteJWKS) fallback(kid string, usable bool, key ed25519.PublicKey) (ed25519.PublicKey, error) {
	if usable {
		return key, nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.fetchedAt.IsZero() || r.clk.Since(r.fetchedAt) >= r.cfg.MaxStale {
		return nil, errJWKSUnavailable(fmt.Errorf("authn: JWKS 尚未成功拉取，kid=%s", kid))
	}
	return nil, ErrKeyNotFound
}

// Run 在后台周期刷新 JWKS，直到 ctx 结束时返回 nil：缓存距上次成功拉取达到 RefreshInterval 时拉取，
// 失败后按退避（nextFetch）重试；定时器到期时重新计算，期间有按需拉取成功时顺延，不重复拉取。
// 这样空闲副本的缓存与 iot_authn_jwks_last_success_timestamp_seconds 也能保持新鲜。
// 拉取结果由 lastErr 与指标反映，Run 不因拉取失败退出。
func (r *RemoteJWKS) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		if r.untilNextRefresh() == 0 {
			// 失败已由 complete 记录到 lastErr、指标与退避，这里不再单独处理
			_ = r.refreshIfDue(ctx)
		}
		t := r.clk.NewTimer(r.untilNextRefresh())
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C():
		}
	}
	return nil
}

// untilNextRefresh 返回距离下次后台刷新的时间：最近一次拉取成功时为 max(fetchedAt+RefreshInterval, nextFetch)，
// 失败时为 nextFetch（退避）；已到期时返回 0。
func (r *RemoteJWKS) untilNextRefresh() time.Duration {
	r.mu.RLock()
	defer r.mu.RUnlock()
	at := r.nextFetch
	if r.lastErr == nil && !r.fetchedAt.IsZero() {
		if due := r.fetchedAt.Add(r.cfg.RefreshInterval); due.After(at) {
			at = due
		}
	}
	return max(r.clk.Until(at), 0)
}

// Refresh 立即拉取 JWKS（并发调用合并为一次），可在启动时预热；不受 MinRefreshInterval 与退避限制。
// 拉取不受 ctx 取消影响（见 RemoteJWKS 说明）；ctx 先结束时返回 ctx 的错误，拉取在后台继续完成。
// 恰有按需刷新进行中时与其合并，返回该次的结果。
func (r *RemoteJWKS) Refresh(ctx context.Context) error { return r.refresh(ctx, true) }

// refreshIfDue 是 PublicKey 使用的按需刷新：与 Refresh 相同，但在合并后的拉取函数内重新检查
// MinRefreshInterval / 退避，未到期时不发起请求，直接返回最近一次拉取的结果。
//
// PublicKey 先在读锁下取缓存快照、再进入 singleflight，两步之间不持锁。若另一次拉取恰好在这两步之间
// 完成（complete 已更新缓存，singleflight 也已移除该键），按快照判断「需要拉取」的调用方会再发起一次
// 请求——即 L-41 中 TestRemoteJWKSCallerCancelDuringFetch 偶发「拉取 2 次」的根因，生产中表现为
// 突破 MinRefreshInterval（或退避）的重复拉取。在拉取函数内复查即可消除该窗口：complete 在
// singleflight 移除键之前执行，因此新发起的拉取函数一定能看到已完成拉取的结果。
func (r *RemoteJWKS) refreshIfDue(ctx context.Context) error { return r.refresh(ctx, false) }

func (r *RemoteJWKS) refresh(ctx context.Context, force bool) error {
	ch := r.sf.DoChan("refresh", func() (any, error) {
		if !force {
			if due, lastErr := r.due(); !due {
				return nil, lastErr
			}
		}
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.Timeout)
		defer cancel()
		pubs, err := r.fetch(fetchCtx)
		r.complete(pubs, err)
		return nil, err
	})
	select {
	case res := <-ch:
		return res.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// due 报告当前是否允许拉取；不允许时同时返回最近一次拉取的错误。
func (r *RemoteJWKS) due() (bool, error) {
	now := r.clk.Now()
	r.mu.RLock()
	defer r.mu.RUnlock()
	if now.Before(r.nextFetch) {
		return false, r.lastErr
	}
	return true, nil
}

// complete 记录一次拉取的结果：成功时替换缓存并按 MinRefreshInterval 限制下次拉取；失败时按指数退避。
func (r *RemoteJWKS) complete(pubs []PublicKey, err error) {
	now := r.clk.Now()
	r.observe(now, err)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lastErr = err
	if err == nil {
		keys := make(map[string]ed25519.PublicKey, len(pubs))
		for _, p := range pubs {
			keys[p.ID] = p.Key
		}
		r.keys, r.set, r.fetchedAt, r.failures = keys, jwksOf(pubs), now, 0
		r.nextFetch = now.Add(r.cfg.MinRefreshInterval)
		return
	}
	r.failures++
	r.nextFetch = now.Add(retryBackoff(r.failures, r.cfg.MinRefreshInterval))
}

// observe 记录一次拉取的指标（未启用指标时无操作）。
func (r *RemoteJWKS) observe(now time.Time, err error) {
	if r.metrics == nil {
		return
	}
	if err != nil {
		r.metrics.fetches.WithLabelValues(jwksResultError).Inc()
		return
	}
	r.metrics.fetches.WithLabelValues(jwksResultSuccess).Inc()
	r.metrics.lastSuccess.Set(float64(now.UnixMilli()) / 1000)
}

// retryBackoff 返回第 failures 次连续失败后的重试间隔：jwksRetryBase·2^(failures-1)，上限 maxInterval。
func retryBackoff(failures int, maxInterval time.Duration) time.Duration {
	d := min(jwksRetryBase, maxInterval)
	for i := 1; i < failures && d < maxInterval; i++ {
		d *= 2
	}
	return min(d, maxInterval)
}

func (r *RemoteJWKS) fetch(ctx context.Context) ([]PublicKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.cfg.URL, http.NoBody)
	if err != nil {
		return nil, errJWKSUnavailable(fmt.Errorf("authn: 构造 JWKS 请求: %w", err))
	}
	req.Header.Set("Accept", "application/jwk-set+json, application/json")
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, errJWKSUnavailable(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, errJWKSUnavailable(fmt.Errorf("authn: 拉取 JWKS 返回 %d", resp.StatusCode))
	}
	var set JWKS
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxJWKSBytes)).Decode(&set); err != nil {
		return nil, errJWKSUnavailable(fmt.Errorf("authn: 解析 JWKS: %w", err))
	}
	pubs, err := set.PublicKeys()
	if err != nil {
		return nil, errJWKSUnavailable(err)
	}
	if len(pubs) == 0 {
		return nil, errJWKSUnavailable(errors.New("authn: JWKS 中没有可用的 Ed25519 公钥"))
	}
	return pubs, nil
}

// errJWKSUnavailable 把 JWKS 拉取、解析或校验失败统一归类为 UNAVAILABLE（认证公钥暂不可用）。
func errJWKSUnavailable(cause error) error {
	return errorx.Unavailable(errorx.ReasonUnavailable, "认证公钥暂不可用").WithCause(cause)
}
