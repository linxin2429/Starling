package broadcast

import (
	"context"
	"errors"
	"fmt"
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
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

const (
	subjectA = "dom.test.thing.changed"
	subjectB = "dom.test.other.changed"
	typeA    = "iot.test.thing.changed.v1"
	tenantA  = "0190f3c2-7a4b-7c3d-8e5f-0123456789ab"
	tenantB  = "0190f3c2-7a4b-7c3d-8e5f-ffffffffffff"
)

var testConfig = Config{Name: "test-broadcast", Subsystem: "testclient", Description: "测试缓存失效广播"}

// fakeHandler 解码 StringValue 载荷：值为 "ignore" 时返回包装的 ErrIgnored，其余记录下来。
type fakeHandler struct {
	subject string
	mu      sync.Mutex
	values  []string
	resets  int
}

func (h *fakeHandler) Subject() string { return h.subject }

func (h *fakeHandler) Handle(_ context.Context, m *mq.Message) error {
	var p wrapperspb.StringValue
	if _, err := DecodeDomainEvent(m, typeA, &p); err != nil {
		return err
	}
	if p.GetValue() == "ignore" {
		return fmt.Errorf("版本未变大: %w", ErrIgnored)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.values = append(h.values, p.GetValue())
	return nil
}

func (h *fakeHandler) Reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.resets++
}

func (h *fakeHandler) state() ([]string, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.values...), h.resets
}

type env struct {
	pub   *nats.Conn
	conn  *mq.Conn
	proxy *mqtest.Proxy
	reg   *prometheus.Registry
	a, b  *fakeHandler
	bc    *Broadcast
}

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func connect(t *testing.T, url string) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{url}
	cfg.Name = "broadcast-test"
	cfg.ReconnectWait = 20 * time.Millisecond
	cfg.ReconnectJitter = time.Millisecond
	conn, err := mq.Connect(t.Context(), cfg, mq.WithLogger(discard()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func newEnv(t *testing.T) *env {
	t.Helper()
	url := mqtest.RunServer(t)
	proxy := mqtest.NewProxy(t, strings.TrimPrefix(url, "nats://"))
	conn := connect(t, "nats://"+proxy.Addr())
	pub, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(pub.Close)

	e := &env{
		pub: pub, conn: conn, proxy: proxy, reg: prometheus.NewRegistry(),
		a: &fakeHandler{subject: subjectA}, b: &fakeHandler{subject: subjectB},
	}
	e.bc, err = New(conn, discard(), testConfig, []Handler{e.a, e.b}, WithRegisterer(e.reg))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.bc.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	// 订阅经服务器确认之后，Run 重置全部处理器（不计入 resets 指标）。
	require.Eventually(t, func() bool {
		_, ra := e.a.state()
		_, rb := e.b.state()
		return ra == 1 && rb == 1
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 4, testutil.CollectAndCount(e.bc.resets), "每个 subject 与原因均预置")
	for _, subject := range []string{subjectA, subjectB} {
		for _, reason := range []string{ResetReconnected, ResetSlowConsumer} {
			assert.Zero(t, testutil.ToFloat64(e.bc.resets.WithLabelValues(subject, reason)), "订阅确认后的重置不计入 resets")
		}
	}
	return e
}

// publish 以 outbox 的格式发布一条领域事件（ce 头 + DomainEvent）。
func (e *env) publish(t *testing.T, subject, ceType, tenant, bodyTenant string, payload proto.Message) {
	t.Helper()
	body, err := anypb.New(payload)
	require.NoError(t, err)
	data, err := proto.Marshal(&eventv1.DomainEvent{Id: "e1", TenantId: bodyTenant, Source: "test", Payload: body})
	require.NoError(t, err)
	e.publishRaw(t, subject, ceType, tenant, data)
}

func (e *env) publishRaw(t *testing.T, subject, ceType, tenant string, data []byte) {
	t.Helper()
	msg := nats.NewMsg(subject)
	msg.Header.Set(mq.HeaderType, ceType)
	if tenant != "" {
		msg.Header.Set(mq.HeaderTenant, tenant)
	}
	msg.Data = data
	require.NoError(t, e.pub.PublishMsg(msg))
	require.NoError(t, e.pub.Flush())
}

func (e *env) count(subject, result string) float64 {
	return testutil.ToFloat64(e.bc.messages.WithLabelValues(subject, result))
}

func TestBroadcastDispatchResults(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	str := wrapperspb.String
	e.publish(t, subjectA, typeA, tenantA, tenantA, str("v1"))
	e.publish(t, subjectA, typeA, tenantA, tenantA, str("ignore"))
	e.publish(t, subjectA, "iot.test.other.v1", tenantA, tenantA, str("v2")) // ce-type 不符
	e.publish(t, subjectA, typeA, tenantA, "", str("v3"))                    // 缺少 tenant_id
	e.publish(t, subjectA, typeA, tenantB, tenantA, str("v4"))               // ce-tenant 与消息体不一致
	e.publish(t, subjectA, typeA, tenantA, tenantA, durationpb.New(time.Second))
	e.publishRaw(t, subjectA, typeA, tenantA, []byte{0xff, 0x01}) // 消息体损坏

	require.Eventually(t, func() bool { return e.count(subjectA, ResultInvalid) == 5 }, 5*time.Second, 10*time.Millisecond)
	assert.InDelta(t, 1, e.count(subjectA, ResultApplied), 0)
	assert.InDelta(t, 1, e.count(subjectA, ResultIgnored), 0, "包装的 ErrIgnored 计为 ignored")
	values, _ := e.a.state()
	assert.Equal(t, []string{"v1"}, values)
	bValues, _ := e.b.state()
	assert.Empty(t, bValues, "只分发给订阅该 subject 的处理器")
}

func TestBroadcastResets(t *testing.T) {
	t.Parallel()
	e := newEnv(t)

	// 断线重连：全部处理器重置并计数。
	e.proxy.Cut()
	e.proxy.Restore()
	require.Eventually(t, func() bool {
		_, ra := e.a.state()
		_, rb := e.b.state()
		return ra > 1 && rb > 1
	}, 10*time.Second, 10*time.Millisecond)
	assert.GreaterOrEqual(t, testutil.ToFloat64(e.bc.resets.WithLabelValues(subjectA, ResetReconnected)), 1.0)
	assert.GreaterOrEqual(t, testutil.ToFloat64(e.bc.resets.WithLabelValues(subjectB, ResetReconnected)), 1.0)

	// slow consumer 只重置对应 subject 的处理器（经 NATS 连接的异步错误回调触发）。
	_, aBefore := e.a.state()
	_, bBefore := e.b.state()
	nc := e.conn.NATS()
	sub, err := nc.SubscribeSync(subjectB)
	require.NoError(t, err)
	require.NoError(t, sub.Unsubscribe())
	nc.ErrorHandler()(nc, sub, nats.ErrSlowConsumer)
	_, aAfter := e.a.state()
	_, bAfter := e.b.state()
	assert.Equal(t, aBefore, aAfter)
	assert.Equal(t, bBefore+1, bAfter)
	assert.InDelta(t, 1, testutil.ToFloat64(e.bc.resets.WithLabelValues(subjectB, ResetSlowConsumer)), 0)

	// 断开时不重置，等重连后重置。
	nc.DisconnectErrHandler()(nc, nil)
	_, aAfter = e.a.state()
	assert.Equal(t, aBefore, aAfter)
}

func TestBroadcastMetrics(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.publish(t, subjectA, typeA, tenantA, tenantA, wrapperspb.String("v1"))
	require.Eventually(t, func() bool { return e.count(subjectA, ResultApplied) == 1 }, 5*time.Second, 10*time.Millisecond)
	e.bc.onConnEvent(mq.ConnEvent{Kind: mq.ConnSlowConsumer, Subject: subjectA})
	mfs, err := e.reg.Gather()
	require.NoError(t, err)
	help := map[string]string{}
	for _, mf := range mfs {
		help[mf.GetName()] = mf.GetHelp()
	}
	assert.Equal(t, map[string]string{
		"iot_testclient_broadcast_messages_total": "测试缓存失效广播的处理次数，result 为 applied / ignored / invalid。",
		"iot_testclient_broadcast_resets_total":   "因 NATS 重连或 slow consumer 通知处理器的次数，reason 为 reconnected / slow_consumer。",
	}, help, "指标名由子系统给出，帮助文本由说明拼出")
	assert.Equal(t, testConfig.Name, e.bc.Name())
}

func TestNewValidation(t *testing.T) {
	t.Parallel()
	url := mqtest.RunServer(t)
	conn := connect(t, url)
	h := []Handler{&fakeHandler{subject: subjectA}}

	tests := []struct {
		name     string
		conn     *mq.Conn
		logger   *slog.Logger
		cfg      Config
		handlers []Handler
	}{
		{name: "nil_conn", logger: discard(), cfg: testConfig, handlers: h},
		{name: "nil_logger", conn: conn, cfg: testConfig, handlers: h},
		{name: "no_handlers", conn: conn, logger: discard(), cfg: testConfig},
		{name: "empty_name", conn: conn, logger: discard(), cfg: Config{Subsystem: "x", Description: "d"}, handlers: h},
		{name: "empty_description", conn: conn, logger: discard(), cfg: Config{Name: "n", Subsystem: "x"}, handlers: h},
		{name: "empty_subsystem", conn: conn, logger: discard(), cfg: Config{Name: "n", Description: "d"}, handlers: h},
		{
			name: "bad_subsystem", conn: conn, logger: discard(),
			cfg: Config{Name: "n", Subsystem: "Bad-Sub", Description: "d"}, handlers: h,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := New(tt.conn, tt.logger, tt.cfg, tt.handlers)
			require.Error(t, err)
		})
	}

	reg := prometheus.NewRegistry()
	_, err := New(conn, discard(), testConfig, h, WithRegisterer(reg))
	require.NoError(t, err)
	_, err = New(conn, discard(), testConfig, h, WithRegisterer(reg))
	require.Error(t, err, "重复注册指标")
	_, err = New(conn, discard(), testConfig, h)
	require.NoError(t, err, "不指定注册表时不导出指标")
}

func TestRunErrors(t *testing.T) {
	t.Parallel()
	url := mqtest.RunServer(t)
	conn := connect(t, url)

	// 订阅失败（非法 subject）时 Run 返回错误。
	bad, err := New(conn, discard(), testConfig, []Handler{&fakeHandler{subject: "bad subject"}})
	require.NoError(t, err)
	require.ErrorContains(t, bad.Run(t.Context()), "订阅 bad subject")

	// 订阅未经服务器确认（ctx 已取消）时返回错误，不重置处理器。
	h := &fakeHandler{subject: subjectA}
	unconfirmed, err := New(conn, discard(), testConfig, []Handler{h})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = unconfirmed.Run(ctx)
	require.ErrorContains(t, err, "确认订阅")
	require.ErrorIs(t, err, context.Canceled)
	_, resets := h.state()
	assert.Zero(t, resets)
}

func TestDecodeDomainEvent(t *testing.T) {
	t.Parallel()
	payload, err := anypb.New(wrapperspb.String("v"))
	require.NoError(t, err)
	body, err := proto.Marshal(&eventv1.DomainEvent{Id: "e1", TenantId: tenantA, Payload: payload})
	require.NoError(t, err)
	msg := func(ceType, tenant string, data []byte) *mq.Message {
		h := nats.Header{}
		h.Set(mq.HeaderType, ceType)
		h.Set(mq.HeaderTenant, tenant)
		return &mq.Message{Subject: subjectA, Header: h, Data: data}
	}
	var p wrapperspb.StringValue
	ev, err := DecodeDomainEvent(msg(typeA, tenantA, body), typeA, &p)
	require.NoError(t, err)
	assert.Equal(t, "e1", ev.GetId())
	assert.Equal(t, "v", p.GetValue())

	tests := []struct {
		name string
		m    *mq.Message
		want string
	}{
		{name: "wrong_type", m: msg("iot.test.other.v1", tenantA, body), want: "ce-type"},
		{name: "tenant_mismatch", m: msg(typeA, tenantB, body), want: "不一致"},
		{name: "corrupt_body", m: msg(typeA, tenantA, []byte{0xff, 0x01})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var p wrapperspb.StringValue
			_, err := DecodeDomainEvent(tt.m, typeA, &p)
			require.Error(t, err)
			assert.False(t, errors.Is(err, ErrIgnored))
			if tt.want != "" {
				assert.ErrorContains(t, err, tt.want)
			}
		})
	}
}
