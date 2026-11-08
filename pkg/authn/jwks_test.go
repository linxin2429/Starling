package authn

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

func TestJWKSHandler(t *testing.T) {
	t.Parallel()
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	h := JWKSHandler(ks, 5*time.Minute)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/.well-known/jwks.json", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/jwk-set+json", rec.Header().Get("Content-Type"))
	assert.Equal(t, "public, max-age=300", rec.Header().Get("Cache-Control"))
	var set JWKS
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &set))
	require.Len(t, set.Keys, 1)
	assert.Equal(t, JWK{Kty: "OKP", Crv: "Ed25519", X: set.Keys[0].X, Kid: k.ID, Use: "sig", Alg: "EdDSA"}, set.Keys[0])
	pubs, err := set.PublicKeys()
	require.NoError(t, err)
	require.Len(t, pubs, 1)
	assert.True(t, k.Public().Key.Equal(pubs[0].Key))

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodHead, "/", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Empty(t, rec.Body.Bytes())

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil))
	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
}

func TestJWKSPublicKeys(t *testing.T) {
	t.Parallel()
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	good := ks.JWKS().Keys[0]

	set := JWKS{Keys: []JWK{
		good,
		{Kty: "RSA", Kid: "rsa"},
		{Kty: "OKP", Crv: "X25519", Kid: "x"},
		{Kty: "OKP", Crv: "Ed25519", Use: "enc", Kid: "enc"},
		{Kty: "OKP", Crv: "Ed25519", Alg: "ES256", Kid: "es"},
	}}
	pubs, err := set.PublicKeys()
	require.NoError(t, err)
	assert.Len(t, pubs, 1, "忽略不支持的密钥")

	bad := good
	bad.X = "!!!"
	_, err = JWKS{Keys: []JWK{bad}}.PublicKeys()
	require.Error(t, err)
	_, err = JWKS{Keys: []JWK{good, good}}.PublicKeys()
	require.Error(t, err, "kid 重复")
}

// jwksServer 是内存中的 JWKS 端点（http.RoundTripper），不访问网络。
type jwksServer struct {
	mu     sync.Mutex
	body   []byte // 由 mu 保护
	status int    // 由 mu 保护
	err    error  // 由 mu 保护
	hits   int    // 由 mu 保护

	// started 非 nil 时，每次请求先发送到 started，再阻塞到 release 关闭（模拟慢请求）。
	started chan struct{}
	release chan struct{}
}

func (s *jwksServer) set(ks *KeySet, status int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ks != nil {
		s.body, _ = json.Marshal(ks.JWKS())
	}
	s.status, s.err = status, err
}

func (s *jwksServer) setBody(body string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.body, s.status, s.err = []byte(body), http.StatusOK, nil
}

func (s *jwksServer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hits
}

func (s *jwksServer) RoundTrip(req *http.Request) (*http.Response, error) {
	if s.started != nil {
		s.started <- struct{}{}
		<-s.release
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hits++
	if err := req.Context().Err(); err != nil {
		return nil, err // 与真实传输一致：请求 ctx 已取消则失败
	}
	if s.err != nil {
		return nil, s.err
	}
	return &http.Response{StatusCode: s.status, Body: io.NopCloser(bytes.NewReader(s.body)), Header: http.Header{}}, nil
}

func newRemote(t *testing.T, srv *jwksServer, clk clock.Clock) *RemoteJWKS {
	t.Helper()
	r, err := NewRemoteJWKS(DefaultRemoteJWKSConfig("http://iam/.well-known/jwks.json"),
		&http.Client{Transport: srv}, clk)
	require.NoError(t, err)
	return r
}

func TestRemoteJWKS(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	clk := clock.NewFake(testStart)
	k1, k2 := mustKey(t), mustKey(t)
	ks, err := NewKeySet(&k1)
	require.NoError(t, err)
	srv := &jwksServer{}
	srv.set(ks, http.StatusOK, nil)
	r := newRemote(t, srv, clk)

	_, err = r.PublicKey(ctx, k1.ID)
	require.NoError(t, err)
	_, err = r.PublicKey(ctx, k1.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, srv.count(), "缓存命中")

	// 未知 kid：最小间隔内不拉取
	_, err = r.PublicKey(ctx, k2.ID)
	require.ErrorIs(t, err, ErrKeyNotFound)
	assert.Equal(t, 1, srv.count())

	// 轮换后发布新公钥；超过最小间隔后未知 kid 触发刷新
	require.NoError(t, ks.Rotate(k2))
	srv.set(ks, http.StatusOK, nil)
	clk.Advance(30 * time.Second)
	_, err = r.PublicKey(ctx, k2.ID)
	require.NoError(t, err)
	assert.Equal(t, 2, srv.count())
	_, err = r.PublicKey(ctx, "nope")
	require.ErrorIs(t, err, ErrKeyNotFound, "拉取后仍不存在")

	// 正常过期刷新失败：沿用旧数据
	srv.set(nil, http.StatusInternalServerError, nil)
	clk.Advance(11 * time.Minute)
	_, err = r.PublicKey(ctx, k1.ID)
	require.NoError(t, err, "拉取失败时沿用旧数据")
	_, err = r.PublicKey(ctx, "nope")
	require.ErrorIs(t, err, ErrKeyNotFound)

	// 超过 MaxStale：不再使用旧数据
	clk.Advance(25 * time.Hour)
	_, err = r.PublicKey(ctx, k1.ID)
	assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "err=%v", err)
	_, err = r.PublicKey(ctx, k1.ID)
	assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "最小间隔内且无可用数据")
}

func TestRemoteJWKSFetchErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		setup func(*jwksServer)
	}{
		{name: "transport", setup: func(s *jwksServer) { s.set(nil, 0, errors.New("dial")) }},
		{name: "status", setup: func(s *jwksServer) { s.set(nil, http.StatusNotFound, nil) }},
		{name: "json", setup: func(s *jwksServer) { s.setBody("{") }},
		{name: "empty", setup: func(s *jwksServer) { s.setBody(`{"keys":[]}`) }},
		{name: "invalid_key", setup: func(s *jwksServer) {
			s.setBody(`{"keys":[{"kty":"OKP","crv":"Ed25519","x":"AA","kid":"a"}]}`)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			srv := &jwksServer{}
			tt.setup(srv)
			r := newRemote(t, srv, clock.NewFake(testStart))
			require.Error(t, r.Refresh(t.Context()))
			_, err := r.PublicKey(t.Context(), "a")
			require.Error(t, err)
		})
	}
}

func TestNewRemoteJWKSValidation(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	_, err := NewRemoteJWKS(RemoteJWKSConfig{}, nil, clk)
	require.Error(t, err)
	cfg := DefaultRemoteJWKSConfig("http://iam")
	cfg.Timeout = 0
	_, err = NewRemoteJWKS(cfg, nil, clk)
	require.Error(t, err)
	r, err := NewRemoteJWKS(DefaultRemoteJWKSConfig("http://iam"), nil, clk)
	require.NoError(t, err)
	assert.Equal(t, 5*time.Second, r.client.Timeout)
	bad, err := NewRemoteJWKS(DefaultRemoteJWKSConfig("http://bad host/"), nil, clk)
	require.NoError(t, err)
	require.Error(t, bad.Refresh(t.Context()), "非法 URL")
}

// 回归：触发拉取的首个请求 ctx 已取消，不应让拉取失败并阻止后续请求。
func TestRemoteJWKSCanceledCallerDoesNotPoison(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	srv := &jwksServer{}
	srv.set(ks, http.StatusOK, nil)
	r := newRemote(t, srv, clk)

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.PublicKey(canceled, k.ID); err != nil {
		require.ErrorIs(t, err, context.Canceled, "调用方取消时只返回取消错误")
	}
	_, err = r.PublicKey(t.Context(), k.ID)
	require.NoError(t, err, "正常 ctx 紧接着就能拿到公钥")
	assert.Equal(t, 1, srv.count(), "拉取未因调用方取消而失败，也不重复拉取")
}

// 调用方在拉取进行中取消：调用方提前返回，拉取在后台完成并供后续调用使用。
// close(release) 之后的 PublicKey 可能与后台拉取的收尾任意交错（合并进行中的拉取、读到已完成的缓存，
// 或读到旧快照后才进入 singleflight），三种情况都只能拉取 1 次（L-41）。
func TestRemoteJWKSCallerCancelDuringFetch(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	srv := &jwksServer{started: make(chan struct{}, 1), release: make(chan struct{})}
	srv.set(ks, http.StatusOK, nil)
	r := newRemote(t, srv, clk)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := r.PublicKey(ctx, k.ID)
		done <- err
	}()
	<-srv.started
	cancel()
	require.ErrorIs(t, <-done, context.Canceled, "调用方取消后立即返回")

	close(srv.release)
	_, err = r.PublicKey(t.Context(), k.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, srv.count())
}

// TestRemoteJWKSRefreshIfDueRechecksAfterSnapshot 确定性地构造 L-41 的交错：调用方按旧快照判断需要拉取，
// 进入 singleflight 之前另一次拉取已经完成（直接调用 refreshIfDue 模拟「快照之后、合并之前」）。
// 按需刷新必须复用刚完成的结果，不得突破 MinRefreshInterval / 退避再拉一次；显式 Refresh 不受限制。
func TestRemoteJWKSRefreshIfDueRechecksAfterSnapshot(t *testing.T) {
	t.Parallel()
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	tests := []struct {
		name    string
		status  int
		wantErr bool
	}{
		{"上次拉取成功", http.StatusOK, false},
		{"上次拉取失败（退避期内）", http.StatusServiceUnavailable, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			clk := clock.NewFake(testStart)
			srv := &jwksServer{}
			srv.set(ks, tt.status, nil)
			r := newRemote(t, srv, clk)

			_, firstErr := r.PublicKey(t.Context(), k.ID)
			require.Equal(t, 1, srv.count())

			err := r.refreshIfDue(t.Context())
			assert.Equal(t, 1, srv.count(), "刚完成的拉取不被重复发起")
			if tt.wantErr {
				require.Error(t, firstErr)
				assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "返回最近一次拉取的错误：%v", err)
			} else {
				require.NoError(t, firstErr)
				require.NoError(t, err)
			}

			clk.Advance(r.cfg.MinRefreshInterval) // 不小于成功后的最小间隔与首次失败的退避
			_ = r.refreshIfDue(t.Context())
			assert.Equal(t, 2, srv.count(), "到期后按需刷新照常拉取")

			_ = r.Refresh(t.Context())
			assert.Equal(t, 3, srv.count(), "显式 Refresh 不受最小间隔限制")
		})
	}
}

func TestRemoteJWKSRetryBackoff(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	srv := &jwksServer{}
	srv.set(nil, http.StatusServiceUnavailable, nil)
	r := newRemote(t, srv, clk)

	// 连续失败：1s、2s、4s… 退避，上限 MinRefreshInterval（30s）
	hits := 0
	for _, wait := range []time.Duration{
		time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second,
		16 * time.Second, 30 * time.Second, 30 * time.Second,
	} {
		_, err := r.PublicKey(ctx, k.ID)
		assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "err=%v", err)
		hits++
		require.Equal(t, hits, srv.count())
		clk.Advance(wait - time.Millisecond)
		_, err = r.PublicKey(ctx, k.ID)
		assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "退避期内不拉取")
		require.Equal(t, hits, srv.count())
		clk.Advance(time.Millisecond)
	}

	// 恢复后成功，失败计数清零，之后按 MinRefreshInterval 限制
	srv.set(ks, http.StatusOK, nil)
	_, err = r.PublicKey(ctx, k.ID)
	require.NoError(t, err)
	_, err = r.PublicKey(ctx, "unknown")
	require.ErrorIs(t, err, ErrKeyNotFound)
	assert.Equal(t, hits+1, srv.count(), "成功后最小间隔内不拉取")
}

func TestRetryBackoff(t *testing.T) {
	t.Parallel()
	tests := []struct {
		failures int
		max      time.Duration
		want     time.Duration
	}{
		{failures: 1, max: 30 * time.Second, want: time.Second},
		{failures: 3, max: 30 * time.Second, want: 4 * time.Second},
		{failures: 100, max: 30 * time.Second, want: 30 * time.Second},
		{failures: 1, max: 500 * time.Millisecond, want: 500 * time.Millisecond},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, retryBackoff(tt.failures, tt.max), "failures=%d", tt.failures)
	}
}
