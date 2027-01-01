//go:build integration && load

package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/apigw/conf"
)

const (
	loadTenants = 15
	// 四个 command 副本各 2000 个名额，三个网关副本，向上取整到每副本 2700 个请求。
	syncWaiters = 2700
	// 与 Helm values.yaml 的 resources.limits.memory 对应。
	gatewayLimitMiB = 1024
)

// waitingBackend 只替代下游的设备等待，计数进入 gRPC 服务方法且尚未返回的真实请求。
type waitingBackend struct {
	commandv1.UnimplementedCommandServiceServer
	active  atomic.Int64
	release chan struct{}
}

func (b *waitingBackend) FetchDeviceProperties(ctx context.Context, _ *commandv1.FetchDevicePropertiesRequest,
) (*commandv1.Command, error) {
	return b.wait(ctx)
}

func (b *waitingBackend) InvokeDeviceService(ctx context.Context, _ *commandv1.InvokeDeviceServiceRequest,
) (*commandv1.Command, error) {
	return b.wait(ctx)
}

func (b *waitingBackend) wait(ctx context.Context) (*commandv1.Command, error) {
	b.active.Add(1)
	defer b.active.Add(-1)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.release:
		return &commandv1.Command{Name: "commands/" + sampleID}, nil
	}
}

type gatewayLoad struct {
	api, admin string
	client     *http.Client
	backend    *waitingBackend
	users      []string
}

// loadGateway 将压测驱动、下游服务与被测网关分进程，避免把客户端连接和 gRPC 服务端栈计入网关。
func loadGateway(t *testing.T) *gatewayLoad {
	t.Helper()
	enableAOF(t)
	dir := t.TempDir()
	binary := filepath.Join(dir, "apigw")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binary, "./cmd/apigw")
	build.Dir = ".."
	output, err := build.CombinedOutput()
	require.NoError(t, err, "%s", output)
	jwks := newJWKS(t)
	issuer, err := authn.NewUserTokenIssuer(authn.DefaultUserTokenConfig(), jwks.keys, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	internal := newFakeInternal()
	tenants := make([]string, loadTenants)
	for i := range tenants {
		id := idgen.New()
		internal.set(id, iamv1.Tenant_STATE_ACTIVE, 1)
		tenants[i] = id.String()
	}
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	backend := &waitingBackend{release: make(chan struct{})}
	server := grpc.NewServer()
	commandv1.RegisterCommandServiceServer(server, backend)
	iamv1.RegisterUserServiceServer(server, &fakeIAM{})
	devicev1.RegisterDeviceServiceServer(server, &fakeDevice{})
	iamv1.RegisterInternalServiceServer(server, internal)
	go func() { _ = server.Serve(l) }()
	t.Cleanup(server.Stop)
	g := &gatewayLoad{
		api: freeAddr(t), admin: freeAddr(t), backend: backend,
		client: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}, Timeout: 35 * time.Second},
	}
	t.Cleanup(g.client.CloseIdleConnections)
	g.launch(t, binary, l.Addr().String(), jwks.srv.URL+"/.well-known/jwks.json")
	// 等待吊销纪元写入、时钟余量过去并完成租户状态同步后再发放测量用令牌。
	token := func(tenant string) (string, error) {
		tok, _, err := issuer.Issue(authn.UserClaims{
			Subject: idgen.NewString(), TenantID: tenant, SessionID: idgen.NewString(),
			Roles: []string{"tenant_admin"}, UserVersion: 1,
		})
		return "Bearer " + tok, err
	}
	g.users = make([]string, len(tenants))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		fresh, issueErr := token(tenants[0])
		if assert.NoError(c, issueErr) {
			g.users[0] = fresh
			assert.NoError(c, g.request(t.Context(), 0, usersPath, ""))
		}
	}, 20*time.Second, 100*time.Millisecond, "普通路由未就绪")
	for i, tenant := range tenants {
		g.users[i], err = token(tenant)
		require.NoError(t, err)
	}
	return g
}

func (g *gatewayLoad) launch(t *testing.T, binary, backend, jwks string) {
	t.Helper()
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	private, err := key.MarshalPEM()
	require.NoError(t, err)
	dir := filepath.Dir(binary)
	keyPath, passwordPath := filepath.Join(dir, "gateway.key"), filepath.Join(dir, "valkey.password")
	require.NoError(t, os.WriteFile(keyPath, private, 0o600))
	require.NoError(t, os.WriteFile(passwordPath, []byte(valkey.Password), 0o600))
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	cmd := exec.CommandContext(ctx, binary, "serve", "--config", filepath.Join(dir, "apigw.yaml"))
	cmd.Env = []string{
		"GOMAXPROCS=1",
		"IOT_APIGW_HTTP__ADDR=" + g.api, "IOT_APIGW_APP__ADMIN__ADDR=" + g.admin,
		"IOT_APIGW_GATEWAY__TRUSTED_PROXIES=127.0.0.1/32",
		"IOT_APIGW_APP__SHUTDOWN__DRAIN_DELAY=0s",
		"IOT_APIGW_CACHE__ADDRS=" + valkey.Addr, "IOT_APIGW_CACHE__DB=" + strconv.Itoa(allocDB(t)),
		"IOT_APIGW_CACHE__USERNAME=default",
		"IOT_APIGW_CACHE__PASSWORD_FILE=" + passwordPath,
		"IOT_APIGW_NATS__SERVERS=" + newNATS(t), "IOT_APIGW_JWKS__URL=" + jwks,
		"IOT_APIGW_PRINCIPAL_TOKEN__KEYS__APIGWDEV1__PRIVATE_KEY_FILE=" + keyPath,
		"IOT_APIGW_IAM_INTERNAL__TARGET=" + backend,
	}
	for name := range conf.DefaultConfig().Backends {
		cmd.Env = append(cmd.Env, "IOT_APIGW_BACKENDS__"+strings.ToUpper(name)+"__TARGET="+backend)
	}
	cmd.Stderr = os.Stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 15 * time.Second
	t.Cleanup(cancel)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		cancel()
		if err := cmd.Wait(); !errors.Is(err, context.Canceled) {
			assert.NoError(t, err)
		}
	})
}

func (g *gatewayLoad) request(ctx context.Context, i int, path, body string) error {
	method := http.MethodGet
	if body != "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://"+g.api+path, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", g.users[i%loadTenants])
	// 使用独立租户、主体和来源 IP，不提高默认限流阈值。
	req.Header.Set("X-Forwarded-For", fmt.Sprintf("192.0.2.%d", i%loadTenants+1))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", idgen.NewString())
	}
	res, err := g.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		return err
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("%s %s 返回 HTTP %d", method, path, res.StatusCode)
	}
	return nil
}

type gatewaySample struct {
	p99        time.Duration
	rssMiB     float64
	goroutines int
}

func (g *gatewayLoad) metrics(ctx context.Context, sample *gatewaySample) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+g.admin+"/metrics", http.NoBody)
	if err != nil {
		return err
	}
	res, err := g.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	var rss, goroutines float64
	for line := range strings.Lines(string(data)) {
		name, value, _ := strings.Cut(strings.TrimSpace(line), " ")
		switch name {
		case "go_goroutines":
			goroutines, err = strconv.ParseFloat(value, 64)
		case "process_resident_memory_bytes":
			rss, err = strconv.ParseFloat(value, 64)
		}
		if err != nil {
			return err
		}
	}
	if rss <= 0 || goroutines <= 0 {
		return fmt.Errorf("管理端口 HTTP %d，缺少进程指标", res.StatusCode)
	}
	sample.rssMiB = max(sample.rssMiB, rss/(1<<20))
	sample.goroutines = max(sample.goroutines, int(goroutines))
	return nil
}

// readLoad 在相同发起速率下交替读取用户列表和设备详情，每秒采样网关进程的 RSS 与 goroutine 数。
func (g *gatewayLoad) readLoad(t *testing.T, seconds int, expected int64) gatewaySample {
	t.Helper()
	const perSecond = 25
	var sample gatewaySample
	latency := make([]time.Duration, seconds*loadTenants*perSecond)
	start := time.Now()
	group, ctx := errgroup.WithContext(t.Context())
	group.Go(func() error {
		for i := range seconds {
			if err := gatewayWait(ctx, start.Add(time.Duration(i)*time.Second)); err != nil {
				return err
			}
			if n := g.backend.active.Load(); n != expected {
				return fmt.Errorf("在途请求 %d，预期 %d", n, expected)
			}
			if err := g.metrics(ctx, &sample); err != nil {
				return err
			}
		}
		return nil
	})
	for worker := range loadTenants {
		group.Go(func() error {
			for i := worker; i < len(latency); i += loadTenants {
				if err := gatewayWait(ctx, start.Add(time.Duration(i)*time.Second/(loadTenants*perSecond))); err != nil {
					return err
				}
				path := usersPath
				if i%2 == 1 {
					path = "/api/v1/devices/" + sampleID
				}
				began := time.Now()
				if err := g.request(ctx, i, path, ""); err != nil {
					return err
				}
				latency[i] = time.Since(began)
			}
			return nil
		})
	}
	require.NoError(t, group.Wait())
	require.Equal(t, expected, g.backend.active.Load())
	slices.Sort(latency)
	sample.p99 = latency[(len(latency)*99+99)/100-1]
	t.Logf("同步等待 %d，普通路由 %d 次，P99 %s，网关最高 RSS %.2f MiB、goroutine %d",
		expected, len(latency), sample.p99, sample.rssMiB, sample.goroutines)
	return sample
}

func gatewayWait(ctx context.Context, at time.Time) error {
	if delay := time.Until(at); delay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return ctx.Err()
}

// TestGatewayInFlight 对应 GW-P2-11。通过独立进程的真实 HTTP、Valkey、转码和 gRPC 流测量同步等待成本。
func TestGatewayInFlight(t *testing.T) {
	g := loadGateway(t)
	waiters, seconds := syncWaiters, 10
	if testing.Short() {
		waiters, seconds = 150, 2
	}
	g.readLoad(t, 1, 0) // 预热两个后端连接和限流键，不计入基线。
	baseline := g.readLoad(t, seconds, 0)
	group, ctx := errgroup.WithContext(t.Context())
	defer func() {
		close(g.backend.release)
		assert.NoError(t, group.Wait())
	}()
	start := time.Now()
	for i := range waiters {
		group.Go(func() error {
			if err := gatewayWait(ctx, start.Add(time.Duration(i)*time.Second/450)); err != nil {
				return err
			}
			path := "/api/v1/devices/" + idgen.NewString()
			if i%2 == 0 {
				return g.request(ctx, i, path+":fetchProperties", `{"propertyIds":["temperature"],"timeout":"30s"}`)
			}
			return g.request(ctx, i, path+":invokeService", `{"serviceId":"read","timeout":"30s"}`)
		})
	}
	require.Eventually(t, func() bool {
		return g.backend.active.Load() == int64(waiters) || ctx.Err() != nil
	}, 15*time.Second, 20*time.Millisecond)
	require.Equal(t, int64(waiters), g.backend.active.Load(), "请求未到达预定并发")
	full := g.readLoad(t, seconds, int64(waiters))
	t.Logf("RSS 占 1 GiB 上限 %.2f%%，普通路由 P99 变化 %+.2f%%",
		full.rssMiB*100/gatewayLimitMiB, 100*(float64(full.p99)/float64(baseline.p99)-1))
	assert.LessOrEqual(t, full.rssMiB, 0.7*gatewayLimitMiB)
	if !testing.Short() {
		assert.LessOrEqual(t, full.p99, baseline.p99*12/10, "普通路由 P99 增幅超过 20%%")
	}
}

// freeAddr 返回一个当前空闲的本地地址，供调用方随后监听。
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx // 取一个空闲端口后立即关闭
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}
