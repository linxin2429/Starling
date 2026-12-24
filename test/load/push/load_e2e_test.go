//go:build e2e

package push

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	chaos "github.com/linxin2429/Starling/test/chaos/push"
	"github.com/linxin2429/Starling/test/internal/pushclient"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

// TestPushLoad 由外层脚本负责将代理端口映射替换为宿主网络及在退出时恢复。
func TestPushLoad(t *testing.T) {
	if os.Getenv("IOT_TEST_SUITE") != "load" {
		t.Skip("仅在隔离的 SIM-6 压测项目执行")
	}
	mode := os.Getenv("IOT_PUSH_CASE")
	require.NotEmpty(t, os.Getenv("IOT_PUSH_RUN"), "请通过 test/load/push/run.sh 运行")
	l, err := prepare(t.Context(), mode)
	require.NoError(t, err)
	defer l.gateway.http.CloseIdleConnections()
	err = l.execute(t.Context())
	b, merr := json.Marshal(l.result)
	require.NoError(t, merr)
	t.Logf("push 指标 %s", b)
	require.NoError(t, err)
	require.NoError(t, l.result.persist(l.dir))
}

type experiment struct {
	mode, scenario, root, dir string
	clk                       clock.Clock
	fixture                   pipeline.Fixture
	users                     map[string]*accounts
	logins                    map[string][]*login
	gateway                   *gateway
	prom                      metricsQuery
	pages                     []page
	conns                     []observation
	index                     timeIndex
	measuring                 atomic.Bool
	result                    report
	proxy                     chaos.Proxy
	targets                   *targets
	timing                    *source
}

func localURL(key string, defaultPort int) (string, error) {
	port := os.Getenv(key)
	if port == "" {
		port = strconv.Itoa(defaultPort)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return "", fmt.Errorf("端口 %s 无效", key)
	}
	return "http://" + net.JoinHostPort("127.0.0.1", port), nil
}

func simScenario(mode string) string {
	switch mode {
	case "adapter":
		return "p2-tdengine-outage"
	case "connector":
		return "p2-connector-kill"
	case "single":
		return "p2-baseline-single"
	default:
		return "p2-baseline"
	}
}

func prepare(ctx context.Context, mode string) (*experiment, error) {
	ports, err := chaos.LoadPorts()
	if err != nil {
		return nil, err
	}
	scenario := simScenario(mode)
	fixture, err := pipeline.Prepare(ctx, scenario)
	if err != nil {
		return nil, err
	}
	root := os.Getenv("IOT_LOAD_ROOT")
	client := &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: 32}, Timeout: 15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	gw, err := localURL("IOT_APIGW_HTTP_PORT", 18082)
	if err != nil {
		return nil, err
	}
	clk := clock.Real()
	l := &experiment{
		mode: mode, scenario: scenario, root: root, clk: clk, fixture: fixture,
		dir: filepath.Join(root, "tmp", "load", "push"), gateway: newGateway(gw, client, clk),
		prom: pipeline.QueryMetric, users: make(map[string]*accounts), logins: make(map[string][]*login),
		result: report{Mode: mode}, proxy: chaos.Proxy{Client: client, Ports: ports}, targets: newTargets(mode, ports),
	}
	if mode == "slow" {
		if _, err := controlReport(l.dir); err != nil {
			return nil, fmt.Errorf("请先运行 control 对照场景: %w", err)
		}
	}
	if mode == "blackhole" {
		if err := l.proxy.Route(ctx); err != nil {
			return nil, err
		}
	}
	if err := l.preparePages(ctx); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *experiment) preparePages(ctx context.Context) error {
	f, err := os.Open(filepath.Clean(l.fixture.CredentialsPath))
	if err != nil {
		return err
	}
	owner := make(map[string]string)
	for _, p := range l.fixture.Products {
		owner[p.ID] = p.Tenant
	}
	pools, err := devices(f, owner)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	l.pages, err = pages(l.mode, pools)
	if err != nil {
		return err
	}
	l.result.Pages = len(l.pages)
	l.conns = make([]observation, len(l.pages))
	for _, alias := range tenants(l.mode) {
		path := l.accountPath(alias)
		a, err := loadAccounts(path, l.fixture.TenantCodes[alias])
		if err != nil {
			return err
		}
		admin, err := pipeline.AdminToken(ctx, l.scenario, alias)
		if err != nil {
			return err
		}
		if err := l.gateway.setupUsers(ctx, admin, path, a, pools[alias][:departmentPool], tenantUsers); err != nil {
			return err
		}
		l.users[alias] = a
	}
	// 双租户 500 次登录约需 17 分钟，放在 simulator 的三分钟预热之前。
	for _, alias := range tenants(l.mode) {
		l.logins[alias], err = l.gateway.signIn(ctx, l.accountPath(alias), l.users[alias])
		if err != nil {
			return err
		}
	}
	return nil
}

func (l *experiment) accountPath(alias string) string {
	return filepath.Join(filepath.Dir(l.fixture.CredentialsPath), "push-"+alias+".json")
}

func (l *experiment) execute(ctx context.Context) error {
	switch l.mode {
	case "nats", "device", "revoke":
		// 这三种注入会主动使上行暂停或使已有账号失效，独立核对 push 行为。
		s, err := pipeline.StartSession(ctx, l.scenario)
		if err != nil {
			return err
		}
		if err := l.observe(ctx, s.SteadyStart, s.SteadyEnd); err != nil {
			return errors.Join(err, s.Close())
		}
		return s.Wait()
	default:
		return pipeline.RunObserved(ctx, l.scenario, l.observe)
	}
}

func (l *experiment) observe(ctx context.Context, start, end time.Time) (err error) {
	if l.mode == "adapter" {
		// 只计实际故障的 30 分钟，排除 SIM-6 留给恢复验证的最后 15 分钟。
		end = start.Add(30 * time.Minute)
	}
	preflight := &pacing{clk: l.clk, delay: 100 * time.Millisecond}
	for _, alias := range tenants(l.mode) {
		if err := prepareLogins(ctx, preflight, l.logins[alias], start.Add(3*time.Minute)); err != nil {
			return err
		}
	}
	l.timing, err = l.openSource(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, l.timing.close(ctx)) }()
	var group errgroup.Group
	ctx, cancel := context.WithCancelCause(ctx)
	defer func() {
		cancel(nil)
		if runErr := group.Wait(); runErr != nil {
			err = errors.Join(err, runErr)
		}
	}()
	ramp := l.clk.NewTicker(2 * time.Millisecond)
	defer ramp.Stop()
	for _, p := range l.pages {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ramp.C():
			group.Go(func() error {
				if err := l.runPage(ctx, p); err != nil {
					cancel(err)
					return err
				}
				return nil
			})
		}
	}
	ramp.Stop()
	if err := l.until(ctx, start); err != nil {
		return err
	}
	for i := range l.conns {
		if c := l.conns[i].snapshot(); c.firstReady.IsZero() || !c.active {
			return fmt.Errorf("预热结束时连接 %d 未完成订阅", i)
		}
	}
	if err := l.steady(ctx, start, end); err != nil {
		return err
	}
	return l.evaluate(ctx, start, end)
}

func (l *experiment) until(ctx context.Context, at time.Time) error {
	if d := l.clk.Until(at); d > 0 {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-l.clk.After(d):
		}
	}
	return context.Cause(ctx)
}

func (l *experiment) runPage(ctx context.Context, p page) error {
	o := &l.conns[p.index]
	w := &wire{page: p, clk: l.clk, targets: l.targets, probe: l.mode == "blackhole" && p.index == 0}
	w.proxy.Store(w.probe)
	login := l.logins[p.tenant][p.user]
	transport := w.client()
	defer transport.CloseIdleConnections()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	c := pushclient.Client{
		HTTP: transport, Clock: l.clk, Login: login.shared, Baseline: login.baseline,
		Endpoints:     l.targets.endpoints,
		Subscriptions: []*pushv1.Subscription{p.sub},
		OnFrame:       func(f *pushv1.ServerFrame) { l.arrived(o, p, w, f) },
		OnBaseline:    o.baseline,
		OnStatus: func(s *pushv1.SubscriptionStatus, missing []pushv1.UpdateType) {
			if len(missing) > 0 || len(s.GetDeniedTypes()) > 0 || len(s.GetUnavailableDevices()) > 0 {
				cancel(fmt.Errorf("连接 %d 的订阅未全部生效", p.index))
				return
			}
			o.ready(l.clk.Now())
		},
		OnDisconnect: func(reason error) {
			if ctx.Err() != nil {
				return
			}
			o.interrupted(l.clk.Now(), websocket.CloseStatus(reason) == 4408)
			w.proxy.Store(false)
			w.reduce.Store(false)
		},
	}
	err := c.Run(ctx)
	if cause := context.Cause(ctx); cause != nil {
		if errors.Is(cause, context.Canceled) {
			return nil
		}
		return cause
	}
	if f, ok := errors.AsType[*pushclient.Failure](err); ok {
		o.stop(l.clk.Now(), f.Reason)
		if l.mode == "revoke" && p.revoked() && login.forbidden.Load() {
			return nil
		}
	}
	return fmt.Errorf("推送连接 %d 退出: %w", p.index, err)
}

func (l *experiment) arrived(o *observation, p page, w *wire, f *pushv1.ServerFrame) {
	if !l.measuring.Load() {
		return
	}
	if p.pace != normal && f.GetProperty() != nil {
		w.reduce.Store(true)
	}
	now := l.clk.Now()
	o.updated(f, now)
	if u := f.GetProperty(); u != nil && p.pace == normal && (l.mode != "overload" || p.tenant != first) {
		l.index.arrival(u.GetMid(), now)
	}
	if l.mode == "connector" && f.GetStatus() != nil {
		l.timing.status.arrived(f, now)
	}
}
