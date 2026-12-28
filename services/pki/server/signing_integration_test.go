//go:build integration

package server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/emptypb"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/pki/conf"
)

// switchKMS 保留真实密封与解封，只切换解封通道的故障。
type switchKMS struct {
	crypto.KMS
	down   atomic.Bool
	failed atomic.Int32
}

func (k *switchKMS) Unwrap(ctx context.Context, wrapped, aad []byte) ([]byte, error) {
	if k.down.Load() {
		k.failed.Add(1)
		return nil, errors.New("模拟 KMS 不可用")
	}
	return k.KMS.Unwrap(ctx, wrapped, aad)
}

// probeClock 单独推进签发材料的复核周期；仅在验证运行时过期的探针时切换到 CA 到期时刻。
type probeClock struct {
	clock.Clock
	ticker  *clock.Fake
	expired atomic.Pointer[time.Time]
}

func (c *probeClock) Now() time.Time {
	if expiry := c.expired.Load(); expiry != nil {
		return *expiry
	}
	return c.Clock.Now()
}

func (c *probeClock) NewTicker(d time.Duration) clock.Ticker {
	if d == signerCheckInterval {
		return c.ticker.NewTicker(d)
	}
	return c.Clock.NewTicker(d)
}

func TestPKISigningHealth(t *testing.T) {
	e := startServer(t)
	// 先按值班手册演练，再用其中一张仍有效的证书核对 KMS 中断和恢复。
	c := e.rollback(t)
	t.Run("connector only", func(t *testing.T) { e.internalCallers(t, c) })
	t.Run("platform pool and KMS unavailable", func(t *testing.T) { e.signerUnavailable(t, c) })
	t.Run("startup checks", e.checkStartup)
}

func (e *testEnv) internalCallers(t *testing.T, c *pkiv1.DeviceCertificate) {
	t.Helper()
	gw := e.signed(t, e.gw, &principal.Principal{Type: principal.TypeService, ID: "apigw"})
	_, err := e.internal.ResolveCertificateBinding(gw, &pkiv1.ResolveCertificateBindingRequest{
		TenantId: e.tenant, FingerprintSha256: c.GetFingerprintSha256(),
	})
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(grpcx.FromError(err)))
	_, err = e.internal.ResolveCertificateRevocationList(gw, &pkiv1.ResolveCertificateRevocationListRequest{IssuerId: c.GetIssuerId()})
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(grpcx.FromError(err)))
	// 契约先行期间，尚未开放的方法即使由 connector 调用也须在参数校验之前拒绝。
	conn, err := grpcx.Dial(grpcx.DefaultClientConfig(e.handle.GRPCAddr()), nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })
	enabled := func(name string) bool {
		return name == pkiv1.InternalService_ResolveCertificateBinding_FullMethodName ||
			name == pkiv1.InternalService_ResolveCertificateRevocationList_FullMethodName
	}
	for _, name := range internalMethods() {
		if enabled(name) {
			continue
		}
		for _, ctx := range []context.Context{gw, e.backend(t)} {
			err := conn.Invoke(ctx, name, &emptypb.Empty{}, &emptypb.Empty{})
			require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(grpcx.FromError(err)), name)
		}
	}
	metrics := e.adminGet(t, "/metrics")
	for _, name := range internalMethods() {
		assert.Contains(t, metrics, `iot_pki_internal_calls_total{caller="unknown",method="`+name+`",result="denied"} 1`)
		if enabled(name) {
			assert.Contains(t, metrics, `iot_pki_internal_calls_total{caller="connector",method="`+name+`",result="allowed"} `)
		} else {
			assert.Contains(t, metrics, `iot_pki_internal_calls_total{caller="connector",method="`+name+`",result="denied"} 1`)
		}
	}
}

func (e *testEnv) signerUnavailable(t *testing.T, c *pkiv1.DeviceCertificate) {
	t.Helper()
	cfg := *e.cfg
	cfg.App.Env = app.EnvStaging
	ctx := t.Context()
	clk := &probeClock{Clock: clock.Real(), ticker: clock.NewFake(time.Unix(0, 0))}
	a, err := app.New(ctx, cfg.App, app.WithoutDefaultLogger(), app.WithClock(clk), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, a.Close(context.WithoutCancel(ctx))) })
	in, err := openInfra(ctx, a, &cfg)
	require.NoError(t, err)
	kms := &switchKMS{KMS: in.kms}
	kms.down.Store(true)
	in.kms = kms
	h, err := register(ctx, a, &cfg, in)
	require.NoError(t, err, "共享环境中 KMS 不可用仍可重启")
	replica := *e
	replica.serve(t, h)
	require.Eventually(t, func() bool {
		return kms.failed.Load() > 0 && strings.Contains(replica.adminGet(t, "/metrics"), "iot_pki_signer_ready 0")
	}, 5*time.Second, 20*time.Millisecond)
	require.NotContains(t, replica.adminGet(t, "/readyz"), "postgres-platform")
	t.Run("all four platform connections occupied", func(t *testing.T) {
		pool, err := in.platform.Gorm().DB()
		require.NoError(t, err)
		timeout, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		require.EqualValues(t, 4, cfg.DBPlatform.MaxConns)
		for range cfg.DBPlatform.MaxConns {
			conn, err := pool.Conn(timeout)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, conn.Close()) })
		}
		// 确认连接池已耗尽，同时让启动时缓存的就绪报告过期。
		blocked, stop := context.WithTimeout(t.Context(), 1100*time.Millisecond)
		defer stop()
		require.Error(t, in.platform.Ping(blocked))
		require.ErrorIs(t, blocked.Err(), context.DeadlineExceeded)
		status, body := replica.adminResponse(t, "/readyz")
		require.Equal(t, http.StatusOK, status, body)
		_, err = replica.binding(t, c, e.tenant)
		require.NoError(t, err)
	})
	replica.checkKMSErrors(t, c)
	kms.down.Store(false)
	clk.ticker.Advance(signerCheckInterval)
	require.Eventually(t, func() bool {
		return strings.Contains(replica.adminGet(t, "/metrics"), "iot_pki_signer_ready 1")
	}, 5*time.Second, 20*time.Millisecond)
	replica.generated(t)
	replica.csr(t)
	_, err = replica.internal.ResolveCertificateRevocationList(replica.backend(t), &pkiv1.ResolveCertificateRevocationListRequest{IssuerId: c.GetIssuerId()})
	require.NoError(t, err)
	var expiry time.Time
	require.NoError(t, e.admin.QueryRow(ctx, "SELECT expire_time FROM pki_ca WHERE active").Scan(&expiry))
	clk.expired.Store(&expiry)
	require.Eventually(t, func() bool {
		status, body := replica.adminResponse(t, "/readyz")
		return status == http.StatusServiceUnavailable && strings.Contains(body, "pki-issuer")
	}, 5*time.Second, 20*time.Millisecond)
	clk.expired.Store(nil)
	require.Eventually(t, func() bool {
		return replica.adminGet(t, "/readyz") != ""
	}, 5*time.Second, 20*time.Millisecond)
	in.db.Close()
	require.Eventually(t, func() bool {
		status, body := replica.adminResponse(t, "/readyz")
		return status == http.StatusServiceUnavailable && strings.Contains(body, "postgres:postgres")
	}, 5*time.Second, 20*time.Millisecond)
}

func (e *testEnv) checkKMSErrors(t *testing.T, c *pkiv1.DeviceCertificate) {
	t.Helper()
	ctx := e.clientContext(t, principal.ScopeAll)
	_, err := e.api.GetDeviceCertificate(ctx, &pkiv1.GetDeviceCertificateRequest{Name: c.GetName()})
	require.NoError(t, err)
	csr, _ := newCSRRequest(t)
	_, err = e.api.IssueDeviceCertificate(ctx, csr)
	reason(t, err, errorx.ReasonUnavailable)
	_, err = e.api.GenerateDeviceCertificate(ctx, &pkiv1.GenerateDeviceCertificateRequest{ProductKey: productKey, DeviceName: deviceName})
	reason(t, err, errorx.ReasonUnavailable)
	_, err = e.internal.ResolveCertificateRevocationList(e.backend(t), &pkiv1.ResolveCertificateRevocationListRequest{IssuerId: c.GetIssuerId()})
	reason(t, err, errorx.ReasonUnavailable)
	revoked, err := e.api.RevokeDeviceCertificate(ctx, &pkiv1.RevokeDeviceCertificateRequest{Name: c.GetName()})
	require.NoError(t, err)
	require.Equal(t, pkiv1.DeviceCertificate_STATE_REVOKED, revoked.GetState())
	_, err = e.binding(t, c, e.tenant)
	reason(t, err, "PKI_CERTIFICATE_NOT_FOUND")
}

func (e *testEnv) checkStartup(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	cfg := *e.cfg
	cfg.App.Env = app.EnvStaging
	startFailure := func(cfg *conf.Config, clk clock.Clock, want string) {
		t.Helper()
		_, err := New(ctx, cfg, app.WithClock(clk), app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
		require.ErrorContains(t, err, want)
	}
	bad := cfg
	bad.DBPlatform.Password += "incorrect"
	startFailure(&bad, clock.Real(), "启动时平台连接池检查失败")
	var expiry time.Time
	require.NoError(t, e.admin.QueryRow(ctx, "SELECT expire_time FROM pki_ca WHERE active").Scan(&expiry))
	startFailure(&cfg, clock.NewFake(expiry), "启动时签发链检查失败")
	_, err := e.admin.Exec(ctx, "UPDATE pki_ca SET active=false WHERE active")
	require.NoError(t, err)
	startFailure(&cfg, clock.Real(), "启动时签发链检查失败")
	require.Eventually(t, func() bool {
		status, body := e.adminResponse(t, "/readyz")
		return status == http.StatusServiceUnavailable && strings.Contains(body, "pki-issuer")
	}, 5*time.Second, 20*time.Millisecond)
}
