package mqttspike

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/eclipse/paho.golang/paho/session"
	"github.com/eclipse/paho.golang/paho/session/state"
	pahov3 "github.com/eclipse/paho.mqtt.golang"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 等待上限与轮询间隔（eventually 断言，禁止 sleep）。
const (
	waitFor = 10 * time.Second
	tick    = 10 * time.Millisecond
)

// testPartitions 是测试使用的 UPLINK 分区数。
const testPartitions = 2

// env 是一组测试依赖：NATS（JetStream）与 Valkey。每个测试用独立的 key 前缀与 stream。
type env struct {
	natsURL      string
	rdb          redis.UniversalClient
	js           jetstream.JetStream
	prefix       string
	quiet        *slog.Logger
	replicas     int
	clientOption mq.Option
}

var envSeq atomic.Int64

// newEnv 在给定的 NATS 与 Valkey 上准备测试环境：重建 UPLINK 分区流，生成独立的注册表前缀。
func newEnv(t testing.TB, natsURL string, rdb redis.UniversalClient) *env {
	t.Helper()
	e := &env{
		natsURL: natsURL,
		rdb:     rdb,
		prefix:  fmt.Sprintf("t%d:iot:sess:", envSeq.Add(1)),
		quiet:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	conn := e.connect(t, natsURL)
	e.js = conn.JetStream()
	e.resetStreams(t)
	return e
}

// resetStreams 删除并重建 UPLINK 分区流。
func (e *env) resetStreams(t testing.TB) {
	t.Helper()
	ctx := context.Background()
	cfgs := make([]jetstream.StreamConfig, 0, testPartitions)
	for p := range testPartitions {
		name := mq.PartitionStreamName(mq.StreamUplink, p)
		if err := e.js.DeleteStream(ctx, name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			require.NoError(t, err)
		}
		cfgs = append(cfgs, mq.UplinkStream(p, mq.StreamOptions{Replicas: e.replicas}))
	}
	require.NoError(t, mq.EnsureStreams(ctx, e.js, cfgs...))
	if e.replicas == 3 {
		for i := range cfgs {
			cfg := &cfgs[i]
			require.Eventually(t, func() bool {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				stream, err := e.js.Stream(ctx, cfg.Name)
				if err != nil {
					return false
				}
				info := stream.CachedInfo()
				cluster := info.Cluster
				if info.Config.Replicas != 3 || cluster == nil || cluster.Leader == "" || len(cluster.Replicas) != 2 {
					return false
				}
				for _, peer := range cluster.Replicas {
					if peer.Offline || !peer.Current {
						return false
					}
				}
				return true
			}, 30*time.Second, 100*time.Millisecond, "等待 %s 三副本同步", cfg.Name)
		}
	}
}

// connect 建立 NATS 连接（url 可以指向故障代理），测试结束时关闭。
func (e *env) connect(t testing.TB, url string) *mq.Conn {
	t.Helper()
	opts := []mq.Option{mq.WithLogger(e.quiet)}
	if e.clientOption != nil {
		opts = append(opts, e.clientOption)
	}
	conn, err := mq.Connect(context.Background(), mq.Config{
		Servers: []string{url}, Name: "spike-mqtt", ReconnectWait: 50 * time.Millisecond,
		ReconnectJitter: time.Millisecond, ConnectTimeout: time.Second, PingInterval: time.Second,
		MaxPingsOut: 2, Partitions: testPartitions,
	}, opts...)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(ctx)
	})
	return conn
}

// startNode 启动节点；natsURL 为空时直连 NATS。
func (e *env) startNode(t testing.TB, cfg Config, natsURL string, onReceipt func(Receipt)) *Node {
	t.Helper()
	if natsURL == "" {
		natsURL = e.natsURL
	}
	if cfg.Partitions == 0 {
		cfg.Partitions = testPartitions
	}
	n, err := NewNode(cfg, Deps{
		Conn: e.connect(t, natsURL), Redis: e.rdb, KeyPrefix: e.prefix, Logger: e.quiet, OnReceipt: onReceipt,
	})
	require.NoError(t, err)
	require.NoError(t, n.Start(context.Background()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, n.Close(ctx))
	})
	return n
}

// uplink 是从 UPLINK 流中读出的一条消息。
type uplink struct {
	env       *eventv1.UplinkEnvelope
	msgID     string
	ceID      string
	stream    string
	sequence  uint64
	requestID string // 报文中的 JSON id
}

// uplinks 读出全部 UPLINK 分区流中的消息（WorkQueue 流，测试中没有消费者，消息保留）。
func (e *env) uplinks(t testing.TB) []uplink {
	t.Helper()
	ctx := context.Background()
	var out []uplink
	for p := range testPartitions {
		s, err := e.js.Stream(ctx, mq.PartitionStreamName(mq.StreamUplink, p))
		require.NoError(t, err)
		info, err := s.Info(ctx)
		require.NoError(t, err)
		for seq := info.State.FirstSeq; info.State.Msgs > 0 && seq <= info.State.LastSeq; seq++ {
			raw, err := s.GetMsg(ctx, seq)
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				continue
			}
			require.NoError(t, err)
			var env eventv1.UplinkEnvelope
			require.NoError(t, proto.Unmarshal(raw.Data, &env))
			out = append(out, uplink{
				env: &env, msgID: raw.Header.Get(mq.HeaderMsgID), ceID: raw.Header.Get(mq.HeaderID),
				stream: raw.Subject, sequence: raw.Sequence, requestID: requestID(env.GetPayload()),
			})
		}
	}
	return out
}

// uplinkCount 返回 UPLINK 分区流中的消息总数。
func (e *env) uplinkCount(t testing.TB) uint64 {
	t.Helper()
	var total uint64
	for p := range testPartitions {
		s, err := e.js.Stream(context.Background(), mq.PartitionStreamName(mq.StreamUplink, p))
		require.NoError(t, err)
		info, err := s.Info(context.Background())
		require.NoError(t, err)
		total += info.State.Msgs
	}
	return total
}

// dedupe 模拟 processor 的去重（协议规范 4.9 节）：键为（deviceId、Topic、报文 id、报文 SHA-256）。
// 返回去重后的报文 id 集合（按设备分组）与原始条数。
func dedupe(list []uplink) (logical map[string]map[string]int, raw int) {
	logical = map[string]map[string]int{}
	seen := map[string]bool{}
	for _, u := range list {
		sum := sha256.Sum256(u.env.GetPayload())
		key := strings.Join([]string{u.env.GetDeviceId(), u.env.GetTopic(), u.requestID, hex.EncodeToString(sum[:])}, "|")
		raw++
		if seen[key] {
			continue
		}
		seen[key] = true
		dev := u.env.GetDeviceName()
		if logical[dev] == nil {
			logical[dev] = map[string]int{}
		}
		logical[dev][u.requestID]++
	}
	return logical, raw
}

// payload 构造协议规范 4.1 节形式的请求报文；size 大于 0 时用填充字段补齐到大约 size 字节。
func payload(id string, size int) []byte {
	body := map[string]any{"id": id, "version": "1.0", "params": map[string]any{"temp": 25.5}}
	b, _ := json.Marshal(body)
	if pad := size - len(b) - len(`,"pad":""`); pad > 0 {
		body["pad"] = strings.Repeat("x", pad)
		b, _ = json.Marshal(body)
	}
	return b
}

func requestID(p []byte) string {
	var v struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(p, &v) != nil {
		return ""
	}
	return v.ID
}

func postTopic(clientID string) string {
	pk, dn, _ := strings.Cut(clientID, ".")
	return "/sys/" + pk + "/" + dn + "/thing/property/post"
}

func serviceTopic(clientID string) string {
	pk, dn, _ := strings.Cut(clientID, ".")
	return "/sys/" + pk + "/" + dn + "/thing/service/reboot"
}

func subFilter(clientID string) string {
	pk, dn, _ := strings.Cut(clientID, ".")
	return "/sys/" + pk + "/" + dn + "/#"
}

// v3Options 构造 paho.mqtt.golang（MQTT 3.1.1）客户端选项：cleanSession=1、默认不自动重连。
func v3Options(addr, clientID string) *pahov3.ClientOptions {
	return pahov3.NewClientOptions().
		AddBroker("tcp://" + addr).
		SetClientID(clientID).
		SetUsername(clientID).
		SetProtocolVersion(4).
		SetCleanSession(true).
		SetAutoReconnect(false).
		SetConnectRetry(false).
		SetKeepAlive(30 * time.Second).
		SetOrderMatters(false)
}

// dialV3 连接 MQTT 3.1.1 客户端并在测试结束时断开。
func dialV3(t testing.TB, opts *pahov3.ClientOptions) pahov3.Client {
	t.Helper()
	c := pahov3.NewClient(opts)
	tok := c.Connect()
	require.True(t, tok.WaitTimeout(waitFor), "连接超时")
	require.NoError(t, tok.Error())
	t.Cleanup(func() { c.Disconnect(0) })
	return c
}

// v5Client 是 paho.golang（MQTT 5）客户端及其收到的报文、断开通知。
type v5Client struct {
	*paho.Client
	mu          sync.Mutex
	received    []*paho.Publish
	disconnects []byte
	connack     *paho.Connack
}

// v5Config 是 MQTT 5 客户端的可选参数。
type v5Config struct {
	receiveMaximum uint16
	manualAck      bool
	// session 非 nil 时请求保持会话（Clean Start=0、Session Expiry 1 小时）并使用这份客户端会话状态，
	// 模拟 autopaho 跨连接复用同一份会话状态的重连方式。
	session *state.State
}

// dialV5 连接 MQTT 5 客户端并在测试结束时断开；CONNACK 被拒绝时返回错误与 CONNACK。
func dialV5(t testing.TB, addr, clientID string, cfg v5Config) (*v5Client, error) {
	t.Helper()
	vc, err := connectV5(context.Background(), addr, clientID, cfg)
	if err == nil {
		t.Cleanup(func() { _ = vc.Disconnect(&paho.Disconnect{ReasonCode: 0}) })
	}
	return vc, err
}

// connectV5 连接 MQTT 5 客户端（不依赖 testing.TB，可在设备协程中使用）。
func connectV5(ctx context.Context, addr, clientID string, cfg v5Config) (*v5Client, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("连接 %s: %w", addr, err)
	}
	vc := &v5Client{}
	vc.Client = paho.NewClient(paho.ClientConfig{
		ClientID: clientID,
		Conn:     conn,
		OnPublishReceived: []func(paho.PublishReceived) (bool, error){func(r paho.PublishReceived) (bool, error) {
			vc.mu.Lock()
			vc.received = append(vc.received, r.Packet)
			vc.mu.Unlock()
			return true, nil
		}},
		OnServerDisconnect: func(d *paho.Disconnect) {
			vc.mu.Lock()
			vc.disconnects = append(vc.disconnects, d.ReasonCode)
			vc.mu.Unlock()
		},
		OnClientError:              func(error) {},
		EnableManualAcknowledgment: cfg.manualAck,
		Session:                    sessionOrNil(cfg.session),
	})
	props := &paho.ConnectProperties{}
	if cfg.session != nil {
		expiry := uint32(time.Hour / time.Second)
		props.SessionExpiryInterval = &expiry
	}
	if cfg.receiveMaximum > 0 {
		rm := cfg.receiveMaximum
		props.ReceiveMaximum = &rm
	}
	ctx, cancel := context.WithTimeout(ctx, waitFor)
	defer cancel()
	ca, err := vc.Connect(ctx, &paho.Connect{
		ClientID: clientID, Username: clientID, UsernameFlag: true, KeepAlive: 30, CleanStart: cfg.session == nil,
		Properties: props,
	})
	vc.connack = ca
	if err != nil {
		_ = conn.Close()
		return vc, err
	}
	return vc, nil
}

// sessionOrNil 避免把类型为 *state.State 的 nil 装进接口（paho 以接口是否为 nil 决定是否自建会话状态）。
func sessionOrNil(s *state.State) session.SessionManager {
	if s == nil {
		return nil
	}
	return s
}

func (vc *v5Client) receivedCopy() []*paho.Publish {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	return append([]*paho.Publish(nil), vc.received...)
}

// gotDisconnect 判断是否收到过指定原因码的 DISCONNECT（paho 先结束连接、再异步回调 OnServerDisconnect）。
func (vc *v5Client) gotDisconnect(code byte) func() bool {
	return func() bool { return slices.Equal(vc.disconnectCodes(), []byte{code}) }
}

func (vc *v5Client) disconnectCodes() []byte {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	return append([]byte(nil), vc.disconnects...)
}

// closed 判断客户端连接是否已结束。
func (vc *v5Client) closed() bool {
	select {
	case <-vc.Done():
		return true
	default:
		return false
	}
}

// publishV5 以 MQTT 5 发布并返回 PUBACK 的原因码。
func publishV5(t testing.TB, vc *v5Client, topic string, body []byte, qos byte) (byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	resp, err := vc.Publish(ctx, &paho.Publish{Topic: topic, QoS: qos, Payload: body})
	if resp != nil {
		return resp.ReasonCode, err
	}
	return 0, err
}

// receipts 收集「已送达」回执。
type receipts struct {
	mu   sync.Mutex
	list []Receipt
}

func (r *receipts) add(rc Receipt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.list = append(r.list, rc)
}

func (r *receipts) mids() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.list))
	for _, rc := range r.list {
		out = append(out, rc.Mid)
	}
	return out
}

// downlink 构造发给 clientID 的下行。
func downlink(mid, clientID string, qos int32) *eventv1.DownlinkMessage {
	pk, dn, _ := strings.Cut(clientID, ".")
	return &eventv1.DownlinkMessage{
		Mid: mid, Kind: eventv1.DownlinkKind_DOWNLINK_KIND_SERVICE_INVOKE, ProductKey: pk, DeviceName: dn,
		Topic: serviceTopic(clientID), Payload: payload(mid, 0), Qos: qos,
	}
}

// testProxy 是测试用的故障代理，测试结束时关闭。
type testProxy struct{ *FaultProxy }

// newProxy 在 natsURL（nats://host:port）前放置故障代理。
func newProxy(t testing.TB, natsURL string) *testProxy {
	t.Helper()
	p, err := NewFaultProxy(context.Background(), strings.TrimPrefix(natsURL, "nats://"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	return &testProxy{p}
}

func (p *testProxy) url() string { return "nats://" + p.Addr() }

// subscribe 构造单个过滤器的 SUBSCRIBE。
func subscribe(filter string, qos byte) *paho.Subscribe {
	return &paho.Subscribe{Subscriptions: []paho.SubscribeOptions{{Topic: filter, QoS: qos}}}
}

// pollUntil 是不判失败的 eventually：按 tick 轮询 cond，timeout 内成立返回 true。
func pollUntil(cond func() bool, timeout time.Duration) bool {
	if cond() {
		return true
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		select {
		case <-deadline.C:
			return cond()
		case <-ticker.C:
			if cond() {
				return true
			}
		}
	}
}
