package iamclient

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// fakeObserver 记录 ObserveVersionBounded 与 Purge 调用。
type fakeObserver struct {
	mu       sync.Mutex
	versions map[string]int64
	purges   int
}

func (f *fakeObserver) ObserveVersionBounded(tenantID string, version, maxJump int64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.versions == nil {
		f.versions = map[string]int64{}
	}
	cur := f.versions[tenantID]
	if version <= cur || version-cur > maxJump {
		return false
	}
	f.versions[tenantID] = version
	return true
}

func (f *fakeObserver) Purge() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.purges++
	clear(f.versions)
}

func (f *fakeObserver) state() (map[string]int64, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]int64, len(f.versions))
	for k, v := range f.versions {
		out[k] = v
	}
	return out, f.purges
}

// fakeAKCache 记录 AK 缓存失效调用。
type fakeAKCache struct {
	mu     sync.Mutex
	keys   []string
	tenant []string
	purges int
}

func (f *fakeAKCache) InvalidateAccessKeys(tenantID string, ids []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range ids {
		f.keys = append(f.keys, tenantID+"/"+id)
	}
}

func (f *fakeAKCache) InvalidateTenant(tenantID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tenant = append(f.tenant, tenantID)
}

func (f *fakeAKCache) Purge() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.purges++
}

func (f *fakeAKCache) snapshot() ([]string, []string, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.keys...), append([]string(nil), f.tenant...), f.purges
}

type broadcastEnv struct {
	t     *testing.T // 读取指标出错时在此报告
	pub   *nats.Conn
	conn  *mq.Conn
	proxy *mqtest.Proxy
	reg   *prometheus.Registry
	obs   *fakeObserver
	exp   *OrgExpander
	ak    *fakeAKCache
	b     *Broadcast
}

func newBroadcastEnv(t *testing.T) *broadcastEnv {
	t.Helper()
	url := mqtest.RunServer(t)
	proxy := mqtest.NewProxy(t, strings.TrimPrefix(url, "nats://"))
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{"nats://" + proxy.Addr()}
	cfg.Name = "iamclient-test"
	cfg.ReconnectWait = 20 * time.Millisecond
	cfg.ReconnectJitter = time.Millisecond
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	conn, err := mq.Connect(t.Context(), cfg, mq.WithLogger(logger))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	pub, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(pub.Close)

	e := &broadcastEnv{
		t: t, pub: pub, conn: conn, proxy: proxy, reg: prometheus.NewRegistry(),
		obs: &fakeObserver{}, exp: NewOrgExpander(&fakeExpander{version: 1}), ak: &fakeAKCache{},
	}
	e.b, err = NewBroadcast(conn, logger, []Handler{
		NewPermissionHandler(e.obs, e.exp, 0), NewAppChangedHandler(e.ak),
	}, WithRegisterer(e.reg))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.b.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	// 等订阅建立：发送一条无关消息直到被计数。
	require.Eventually(t, func() bool {
		e.publish(t, SubjectAppChanged, TypeAppChanged, tenantA, &iamv1.AppChangedPayload{})
		return e.count(SubjectAppChanged, resultApplied) > 0
	}, 5*time.Second, 20*time.Millisecond)
	// 订阅经服务器确认之后，Run 重置全部处理器（不计入 resets 指标）
	require.Eventually(t, func() bool {
		_, permPurges := e.obs.state()
		_, _, akPurges := e.ak.snapshot()
		return permPurges == 1 && akPurges == 1
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 4, e.resetSeries(t), "两个 subject 各预置两个重置原因")
	for _, subject := range []string{SubjectPermissionChanged, SubjectAppChanged} {
		for _, reason := range []string{broadcast.ResetReconnected, broadcast.ResetSlowConsumer} {
			assert.Zero(t, e.resets(subject, reason), "订阅确认后的重置不计入 resets")
		}
	}
	return e
}

// publish 以 iam outbox 的格式发布一条领域事件（ce 头 + DomainEvent）。
func (e *broadcastEnv) publish(t *testing.T, subject, ceType, tenant string, payload proto.Message) {
	t.Helper()
	body, err := anypb.New(payload)
	require.NoError(t, err)
	data, err := proto.Marshal(&eventv1.DomainEvent{Id: "e1", TenantId: tenant, Source: "iam", Payload: body})
	require.NoError(t, err)
	msg := nats.NewMsg(subject)
	msg.Header.Set(mq.HeaderType, ceType)
	msg.Header.Set(mq.HeaderTenant, tenant)
	msg.Data = data
	require.NoError(t, e.pub.PublishMsg(msg))
	require.NoError(t, e.pub.Flush())
}

// 广播组件的结果与重置原因（标签取值）。
const (
	resultApplied = broadcast.ResultApplied
	resultIgnored = broadcast.ResultIgnored
	resultInvalid = broadcast.ResultInvalid
)

// 已登记的 iam 广播指标名（组件抽取到 pkg/mq/broadcast 后不变）。
const (
	metricMessages = "iot_iamclient_broadcast_messages_total"
	metricResets   = "iot_iamclient_broadcast_resets_total"
)

func (e *broadcastEnv) count(subject, result string) float64 {
	return counterValue(e.t, e.reg, metricMessages, "result", subject, result)
}

func (e *broadcastEnv) resets(subject, reason string) float64 {
	return counterValue(e.t, e.reg, metricResets, "reason", subject, reason)
}

// resetSeries 返回 resets 指标的序列数。
func (e *broadcastEnv) resetSeries(t *testing.T) int {
	t.Helper()
	n, err := testutil.GatherAndCount(e.reg, metricResets)
	require.NoError(t, err)
	return n
}

// slowConsumer 经 NATS 连接的异步错误回调模拟订阅 subject 发生 slow consumer。
func (e *broadcastEnv) slowConsumer(t *testing.T, subject string) {
	t.Helper()
	nc := e.conn.NATS()
	sub, err := nc.SubscribeSync(subject)
	require.NoError(t, err)
	require.NoError(t, sub.Unsubscribe())
	nc.ErrorHandler()(nc, sub, nats.ErrSlowConsumer)
}

// disconnected 经 NATS 连接的断开回调模拟连接断开。
func (e *broadcastEnv) disconnected() {
	nc := e.conn.NATS()
	nc.DisconnectErrHandler()(nc, nil)
}

// counterValue 从注册表读取计数器（标签 subject 与 key）的值；不存在时为 0。
// 会在 require.Eventually 的条件 goroutine 中调用，收集失败用 assert 报告（不能 FailNow）并返回 -1。
func counterValue(t *testing.T, reg *prometheus.Registry, name, key, subject, value string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if !assert.NoError(t, err, "收集指标") {
		return -1
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["subject"] == subject && labels[key] == value {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestBroadcastPermissionChanged(t *testing.T) {
	t.Parallel()
	e := newBroadcastEnv(t)
	perm := func(pv, otv int64) *iamv1.PermissionChangedPayload {
		return &iamv1.PermissionChangedPayload{PermVersion: pv, OrgTreeVersion: otv}
	}
	e.publish(t, SubjectPermissionChanged, TypePermissionChanged, tenantA, perm(5, 2))
	require.Eventually(t, func() bool {
		v, _ := e.obs.state()
		return v[tenantA] == 5
	}, 5*time.Second, 10*time.Millisecond)

	// 重复与更旧的版本：ignored。
	e.publish(t, SubjectPermissionChanged, TypePermissionChanged, tenantA, perm(5, 2))
	require.Eventually(t, func() bool { return e.count(SubjectPermissionChanged, resultIgnored) == 1 },
		5*time.Second, 10*time.Millisecond)

	// 超过默认跳变上限：不提升版本。
	e.publish(t, SubjectPermissionChanged, TypePermissionChanged, tenantA, perm(5+DefaultMaxVersionJump+1, 2))
	require.Eventually(t, func() bool { return e.count(SubjectPermissionChanged, resultIgnored) == 2 },
		5*time.Second, 10*time.Millisecond)
	v, _ := e.obs.state()
	assert.Equal(t, int64(5), v[tenantA])

	// 非法消息：ce-type 不符、ce-tenant 与消息体不一致、消息体损坏、缺少租户。
	e.publish(t, SubjectPermissionChanged, "iot.iam.other.v1", tenantA, perm(6, 2))
	e.publish(t, SubjectPermissionChanged, TypePermissionChanged, "", perm(6, 2))
	bad := nats.NewMsg(SubjectPermissionChanged)
	bad.Header.Set(mq.HeaderType, TypePermissionChanged)
	bad.Data = []byte{0xff, 0x01}
	require.NoError(t, e.pub.PublishMsg(bad))
	mismatch := nats.NewMsg(SubjectPermissionChanged)
	body, _ := anypb.New(perm(6, 2))
	mismatch.Data, _ = proto.Marshal(&eventv1.DomainEvent{TenantId: tenantA, Payload: body})
	mismatch.Header.Set(mq.HeaderType, TypePermissionChanged)
	mismatch.Header.Set(mq.HeaderTenant, "0190f3c2-7a4b-7c3d-8e5f-ffffffffffff")
	require.NoError(t, e.pub.PublishMsg(mismatch))
	wrongPayload := nats.NewMsg(SubjectPermissionChanged)
	body, _ = anypb.New(&iamv1.AppChangedPayload{})
	wrongPayload.Data, _ = proto.Marshal(&eventv1.DomainEvent{TenantId: tenantA, Payload: body})
	wrongPayload.Header.Set(mq.HeaderType, TypePermissionChanged)
	wrongPayload.Header.Set(mq.HeaderTenant, tenantA)
	require.NoError(t, e.pub.PublishMsg(wrongPayload))
	require.Eventually(t, func() bool { return e.count(SubjectPermissionChanged, resultInvalid) == 5 },
		5*time.Second, 10*time.Millisecond)

	// 只有部门树版本变大：清展开缓存，计为 applied。
	before := e.count(SubjectPermissionChanged, resultApplied)
	e.publish(t, SubjectPermissionChanged, TypePermissionChanged, tenantA, perm(5, 9))
	require.Eventually(t, func() bool { return e.count(SubjectPermissionChanged, resultApplied) == before+1 },
		5*time.Second, 10*time.Millisecond)
}

func TestBroadcastAppChanged(t *testing.T) {
	t.Parallel()
	e := newBroadcastEnv(t)
	e.publish(t, SubjectAppChanged, TypeAppChanged, tenantA, &iamv1.AppChangedPayload{
		AppId: "app1", AccessKeyIds: []string{"ak1", "ak2"}, Change: iamv1.AppChangedPayload_CHANGE_DISABLED,
	})
	e.publish(t, SubjectAppChanged, TypeAppChanged, tenantA, &iamv1.AppChangedPayload{
		Change: iamv1.AppChangedPayload_CHANGE_TENANT_APPS_DISABLED,
	})
	e.publish(t, SubjectAppChanged, TypeAppChanged, tenantA, &iamv1.AppChangedPayload{
		AppId: "app2", Change: iamv1.AppChangedPayload_CHANGE_UPDATED,
	})
	require.Eventually(t, func() bool { return e.count(SubjectAppChanged, resultIgnored) == 1 },
		5*time.Second, 10*time.Millisecond)
	keys, tenants, _ := e.ak.snapshot()
	assert.Equal(t, []string{tenantA + "/ak1", tenantA + "/ak2"}, keys)
	assert.Contains(t, tenants, tenantA, "app_id 为空时清整个租户（含订阅建立时的探测消息）")
}

func TestBroadcastResetsOnReconnectAndSlowConsumer(t *testing.T) {
	t.Parallel()
	e := newBroadcastEnv(t)
	e.publish(t, SubjectPermissionChanged, TypePermissionChanged, tenantA,
		&iamv1.PermissionChangedPayload{PermVersion: 3})
	require.Eventually(t, func() bool {
		v, _ := e.obs.state()
		return v[tenantA] == 3
	}, 5*time.Second, 10*time.Millisecond)

	// 断线重连：全部处理器重置。
	_, permStart := e.obs.state()
	_, _, akStart := e.ak.snapshot()
	e.proxy.Cut()
	e.proxy.Restore()
	require.Eventually(t, func() bool {
		v, purges := e.obs.state()
		_, _, akPurges := e.ak.snapshot()
		return purges > permStart && akPurges > akStart && v[tenantA] == 0
	}, 10*time.Second, 10*time.Millisecond)
	assert.GreaterOrEqual(t, e.resets(SubjectPermissionChanged, "reconnected"), 1.0)

	// slow consumer 只重置对应 subject 的处理器。
	_, permBefore := e.obs.state()
	_, _, akBefore := e.ak.snapshot()
	e.slowConsumer(t, SubjectAppChanged)
	_, permAfter := e.obs.state()
	_, _, akAfter := e.ak.snapshot()
	assert.Equal(t, permBefore, permAfter)
	assert.Equal(t, akBefore+1, akAfter)
	e.disconnected()
	_, permAfter = e.obs.state()
	assert.Equal(t, permBefore, permAfter, "断开时不重置，等重连后重置")
}

func TestNewBroadcastValidation(t *testing.T) {
	t.Parallel()
	_, err := NewBroadcast(nil, slog.Default(), []Handler{NewAppChangedHandler(&fakeAKCache{})})
	require.Error(t, err)

	url := mqtest.RunServer(t)
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{url}
	conn, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	_, err = NewBroadcast(conn, slog.Default(), nil)
	require.Error(t, err)

	reg := prometheus.NewRegistry()
	b, err := NewBroadcast(conn, slog.Default(), []Handler{NewAppChangedHandler(&fakeAKCache{})}, WithRegisterer(reg))
	require.NoError(t, err)
	assert.Equal(t, "iam-broadcast", b.Name())
	_, err = NewBroadcast(conn, slog.Default(), []Handler{NewAppChangedHandler(&fakeAKCache{})}, WithRegisterer(reg))
	require.Error(t, err, "重复注册指标")

	// 订阅失败（非法 subject）时 Run 返回错误。
	bad, err := NewBroadcast(conn, slog.Default(), []Handler{badSubject{}})
	require.NoError(t, err)
	require.Error(t, bad.Run(t.Context()))

	// 订阅未经服务器确认（ctx 已取消）时返回错误，不重置处理器。
	ak := &fakeAKCache{}
	unconfirmed, err := NewBroadcast(conn, slog.Default(), []Handler{NewAppChangedHandler(ak)})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorContains(t, unconfirmed.Run(ctx), "确认订阅")
	_, _, purges := ak.snapshot()
	assert.Zero(t, purges)

	h := NewPermissionHandler(nil, nil, 5)
	h.Reset() // nil 依赖时无操作
	assert.Equal(t, int64(5), h.maxJump)
}

// TestBroadcastMetricContract 守护已登记的指标名与帮助文本（看板、告警与 observability.md 依赖它们）。
func TestBroadcastMetricContract(t *testing.T) {
	t.Parallel()
	e := newBroadcastEnv(t)
	e.slowConsumer(t, SubjectAppChanged)
	help := map[string]string{}
	mfs, err := e.reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		help[mf.GetName()] = mf.GetHelp()
	}
	assert.Equal(t, map[string]string{
		metricMessages: "iam 缓存失效广播的处理次数，result 为 applied / ignored / invalid。",
		metricResets:   "因 NATS 重连或 slow consumer 通知处理器的次数，reason 为 reconnected / slow_consumer。",
	}, help)
}

type badSubject struct{ Handler }

func (badSubject) Subject() string { return "bad subject" }
