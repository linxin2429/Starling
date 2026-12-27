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
	"strings"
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

// members 是一套压测租户的用户与登录会话。同一次执行的多个场景共用，500 次登录只做一次。
type members struct {
	users  map[string]*accounts
	logins map[string][]*login
}

// TestPushLoad 依次执行 IOT_PUSH_CASES 列出的场景。外层脚本停止 Compose 的 push，并在退出时恢复。
func TestPushLoad(t *testing.T) {
	if os.Getenv("IOT_TEST_SUITE") != "load" {
		t.Skip("仅在隔离的 SIM-6 压测项目执行")
	}
	require.NotEmpty(t, os.Getenv("IOT_PUSH_RUN"), "请通过 test/load/push/run.sh 运行")
	modes := strings.Fields(os.Getenv("IOT_PUSH_CASES"))
	require.NotEmpty(t, modes)
	signed := make(map[string]*members)
	for i, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			if i > 0 {
				// 两轮 10 万连接之间须间隔 2 分钟，等待上一轮的 TIME_WAIT 释放。
				select {
				case <-t.Context().Done():
					t.Fatal(t.Context().Err())
				case <-clock.Real().After(125 * time.Second):
				}
			}
			runMode(t, mode, signed)
		})
	}
}

func runMode(t *testing.T, mode string, signed map[string]*members) {
	t.Helper()
	l, err := prepare(t.Context(), mode, signed)
	require.NoError(t, err)
	defer l.gateway.http.CloseIdleConnections()
	err = errors.Join(l.start(t.Context()), l.stop(t.Context()))
	b, merr := json.Marshal(l.result)
	require.NoError(t, merr)
	t.Logf("push 指标 %s", b)
	require.NoError(t, err)
	require.NoError(t, l.result.persist(l.dir))
}

type experiment struct {
	plan
	*members
	mode, root, dir string
	clk             clock.Clock
	fixture         pipeline.Fixture
	gateway         *gateway
	prom            metricsQuery
	pages           []page
	conns           []observation
	index           timeIndex
	measuring       atomic.Bool
	result          report
	proxy           chaos.Proxy
	targets         *targets
	timing          *source
}

// start 启动本场景的副本并执行。每个场景使用新的副本，关闭原因等计数从零开始。
func (l *experiment) start(ctx context.Context) error {
	for slot := range l.replicas {
		if err := l.action(ctx, "start", slot); err != nil {
			return err
		}
	}
	return l.execute(ctx)
}

func (l *experiment) stop(ctx context.Context) (err error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Minute)
	defer cancel()
	for slot := range l.targets.active {
		err = errors.Join(err, l.action(ctx, "stop", slot))
	}
	return err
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

func prepare(ctx context.Context, mode string, signed map[string]*members) (*experiment, error) {
	p, ok := plans[mode]
	if !ok {
		return nil, fmt.Errorf("未知推送场景 %q", mode)
	}
	ports, err := chaos.LoadPorts()
	if err != nil {
		return nil, err
	}
	fixture, err := pipeline.Prepare(ctx, p.scenario)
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
		plan: p, mode: mode, root: root, clk: clk, fixture: fixture,
		dir: filepath.Join(root, "tmp", "load", "push"), gateway: newGateway(gw, client, clk),
		prom: pipeline.QueryMetric, result: report{Mode: mode},
		proxy: chaos.Proxy{Client: client, Ports: ports}, targets: newTargets(ports),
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
	if err := l.preparePages(ctx, signed); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *experiment) preparePages(ctx context.Context, signed map[string]*members) error {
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
	l.members = signed[l.scenario]
	if l.members == nil {
		l.members = &members{users: make(map[string]*accounts), logins: make(map[string][]*login)}
		if err := l.signIn(ctx, pools); err != nil {
			return err
		}
		signed[l.scenario] = l.members
	}
	if l.mode == "revoke" {
		// 吊销后的会话不能再用，后续场景重新登录。
		delete(signed, l.scenario)
	}
	// 每轮开始前换一次令牌，清零上一轮的刷新计数，并使到期前的换令牌落在观测窗口内。
	limit := &pacing{clk: l.clk, delay: 100 * time.Millisecond}
	for _, alias := range tenants(l.mode) {
		if err := prepareLogins(ctx, limit, l.logins[alias], l.clk.Now().Add(time.Hour)); err != nil {
			return err
		}
	}
	return nil
}

// signIn 准备用户并登录，双租户 500 次登录约需 17 分钟，放在 simulator 启动之前。
func (l *experiment) signIn(ctx context.Context, pools map[string][]string) error {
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
	var err error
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
	if l.verified {
		return pipeline.RunObserved(ctx, l.scenario, l.steady, l.observe)
	}
	s, err := pipeline.StartSession(ctx, l.scenario, l.steady, disrupted[l.mode]...)
	if err != nil {
		return err
	}
	if err := l.observe(ctx, s.SteadyStart, s.SteadyEnd); err != nil {
		return errors.Join(err, s.Close())
	}
	return s.Wait()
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
	if err := l.measure(ctx, start, end); err != nil {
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
	defer w.release()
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
