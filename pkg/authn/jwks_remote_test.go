package authn

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

func TestRemoteJWKSExport(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	clk := clock.NewFake(testStart)
	k1, k2 := mustKey(t), mustKey(t)
	ks, err := NewKeySet(&k1)
	require.NoError(t, err)
	require.NoError(t, ks.Rotate(k2))
	srv := &jwksServer{}
	r := newRemote(t, srv, clk)

	srv.set(nil, http.StatusInternalServerError, nil)
	_, err = r.JWKS(ctx)
	assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "从未成功拉取：err=%v", err)

	srv.set(ks, http.StatusOK, nil)
	clk.Advance(time.Second) // 越过首次失败后的退避
	set, err := r.JWKS(ctx)
	require.NoError(t, err)
	assert.Equal(t, ks.JWKS(), set, "内容与顺序与上游一致")
	set.Keys[0].Kid = "mutated"
	again, err := r.JWKS(ctx)
	require.NoError(t, err)
	assert.Equal(t, ks.JWKS(), again, "返回副本，调用方修改不影响缓存")
	assert.Equal(t, 2, srv.count(), "缓存新鲜时不拉取")

	// 过了 RefreshInterval 刷新失败：在 MaxStale 内沿用旧数据。
	srv.set(nil, http.StatusInternalServerError, nil)
	clk.Advance(11 * time.Minute)
	set, err = r.JWKS(ctx)
	require.NoError(t, err)
	assert.Equal(t, ks.JWKS(), set)

	clk.Advance(25 * time.Hour)
	_, err = r.JWKS(ctx)
	assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "超过 MaxStale：err=%v", err)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	clk.Advance(time.Hour)
	_, err = r.JWKS(canceled)
	require.ErrorIs(t, err, context.Canceled, "没有可用数据时返回调用方 ctx 的错误")
}

func TestRemoteJWKSHandler(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	srv := &jwksServer{}
	srv.set(nil, http.StatusInternalServerError, nil)
	r := newRemote(t, srv, clk)
	var gotErr error
	h := RemoteJWKSHandler(r, 5*time.Minute, func(w http.ResponseWriter, _ *http.Request, err error) {
		gotErr = err
		w.WriteHeader(errorx.CodeOf(err).HTTPStatus())
	})
	serve := func(method string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), method, "/.well-known/jwks.json", nil))
		return rec
	}

	rec := serve(http.MethodGet)
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "JWKS 不可用交给 onError")
	assert.True(t, errorx.IsCode(gotErr, errorx.CodeUnavailable))

	srv.set(ks, http.StatusOK, nil)
	require.NoError(t, r.Refresh(t.Context()))
	rec = serve(http.MethodGet)
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/jwk-set+json", rec.Header().Get("Content-Type"))
	assert.Equal(t, "public, max-age=300", rec.Header().Get("Cache-Control"))
	var set JWKS
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &set))
	assert.Equal(t, ks.JWKS(), set)

	rec = serve(http.MethodHead)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Empty(t, rec.Body.Bytes())

	rec = serve(http.MethodPost)
	assert.Equal(t, "GET, HEAD", rec.Header().Get("Allow"))
	assert.True(t, errorx.IsReason(gotErr, errorx.ReasonMethodNotAllowed))
}

func TestRemoteJWKSMetrics(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	srv := &jwksServer{}
	reg := prometheus.NewRegistry()
	r, err := NewRemoteJWKS(DefaultRemoteJWKSConfig("http://iam/.well-known/jwks.json"),
		&http.Client{Transport: srv}, clk, WithRemoteJWKSMetrics(reg))
	require.NoError(t, err)

	want := func(success, errs int, last float64) string {
		return fmt.Sprintf(`
# HELP iot_authn_jwks_fetches_total 远程 JWKS 拉取次数，result 为 success / error。
# TYPE iot_authn_jwks_fetches_total counter
iot_authn_jwks_fetches_total{result="error"} %d
iot_authn_jwks_fetches_total{result="success"} %d
# HELP iot_authn_jwks_last_success_timestamp_seconds 最近一次成功拉取远程 JWKS 的 Unix 时间（秒），从未成功为 0。
# TYPE iot_authn_jwks_last_success_timestamp_seconds gauge
iot_authn_jwks_last_success_timestamp_seconds %g
`, errs, success, last)
	}
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(want(0, 0, 0))), "预置为 0")

	srv.set(nil, http.StatusInternalServerError, nil)
	require.Error(t, r.Refresh(t.Context()))
	srv.set(ks, http.StatusOK, nil)
	clk.Advance(2 * time.Second)
	require.NoError(t, r.Refresh(t.Context()))
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(
		want(1, 1, float64(testStart.Add(2*time.Second).Unix())))))

	_, err = NewRemoteJWKS(DefaultRemoteJWKSConfig("http://iam/.well-known/jwks.json"), nil, clk,
		WithRemoteJWKSMetrics(reg))
	require.Error(t, err, "重复注册指标报错")
}

// startJWKSRun 在后台运行 r.Run，返回停止函数（取消 ctx 并返回 Run 的结果）。
func startJWKSRun(t *testing.T, r *RemoteJWKS) func() error {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	t.Cleanup(cancel)
	return func() error {
		cancel()
		return <-done
	}
}

// waitRunFetches 等待上游累计收到 n 次请求，且 Run 已登记下一次刷新的定时器（即本轮拉取已完成）。
func waitRunFetches(t *testing.T, srv *jwksServer, clk *clock.Fake, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return srv.count() == n && clk.Waiters() == 1 },
		5*time.Second, time.Millisecond, "等待第 %d 次拉取", n)
}

func TestRemoteJWKSRunRefreshesPeriodically(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	srv := &jwksServer{}
	srv.set(ks, http.StatusOK, nil)
	cfg := DefaultRemoteJWKSConfig("http://iam/.well-known/jwks.json")
	r, err := NewRemoteJWKS(cfg, &http.Client{Transport: srv}, clk, WithRemoteJWKSMetrics(prometheus.NewRegistry()))
	require.NoError(t, err)
	stop := startJWKSRun(t, r)

	waitRunFetches(t, srv, clk, 1)
	assert.InDelta(t, float64(testStart.Unix()), testutil.ToFloat64(r.metrics.lastSuccess), 0)

	clk.Advance(cfg.RefreshInterval - time.Second)
	assert.Equal(t, 1, srv.count(), "未到 RefreshInterval 不拉取")
	clk.Advance(time.Second)
	waitRunFetches(t, srv, clk, 2)
	assert.InDelta(t, float64(testStart.Add(cfg.RefreshInterval).Unix()), testutil.ToFloat64(r.metrics.lastSuccess), 0,
		"没有请求的副本也按周期刷新指标")
	require.NoError(t, stop())
}

func TestRemoteJWKSRunRetriesAfterFailure(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	srv := &jwksServer{}
	srv.set(nil, http.StatusInternalServerError, nil)
	r := newRemote(t, srv, clk)
	stop := startJWKSRun(t, r)

	waitRunFetches(t, srv, clk, 1)
	clk.Advance(jwksRetryBase - time.Millisecond)
	assert.Equal(t, 1, srv.count(), "退避期内不拉取")
	assert.Equal(t, 1, clk.Waiters())

	srv.set(ks, http.StatusOK, nil)
	clk.Advance(time.Millisecond)
	waitRunFetches(t, srv, clk, 2)
	assert.Equal(t, r.cfg.RefreshInterval, r.untilNextRefresh(), "成功后按 RefreshInterval 安排下一次")
	require.NoError(t, stop())
}

func TestRemoteJWKSRunStopsOnCancel(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	srv := &jwksServer{started: make(chan struct{}), release: make(chan struct{})}
	srv.set(ks, http.StatusOK, nil)
	r := newRemote(t, srv, clk)
	stop := startJWKSRun(t, r)

	<-srv.started
	require.NoError(t, stop(), "拉取进行中取消也返回 nil")
	close(srv.release)

	// 等待定时器时取消同样返回 nil。
	srv2 := &jwksServer{}
	srv2.set(ks, http.StatusOK, nil)
	clk2 := clock.NewFake(testStart)
	r2 := newRemote(t, srv2, clk2)
	stop2 := startJWKSRun(t, r2)
	waitRunFetches(t, srv2, clk2, 1)
	require.NoError(t, stop2())
	assert.Zero(t, clk2.Waiters(), "退出时停止定时器")
}

func TestRemoteJWKSRunDefersAfterOnDemandFetch(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	srv := &jwksServer{}
	srv.set(ks, http.StatusOK, nil)
	r := newRemote(t, srv, clk)
	stop := startJWKSRun(t, r)
	waitRunFetches(t, srv, clk, 1)

	half := r.cfg.RefreshInterval / 2
	clk.Advance(half)
	require.NoError(t, r.Refresh(t.Context()), "期间发生一次按需拉取")
	require.Equal(t, 2, srv.count())

	// 原定时器到期：距上次成功拉取未满 RefreshInterval，顺延而不拉取。
	clk.Advance(half)
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, 2, srv.count(), "按需拉取顺延了后台刷新")

	clk.Advance(half)
	waitRunFetches(t, srv, clk, 3)
	require.NoError(t, stop())
}
