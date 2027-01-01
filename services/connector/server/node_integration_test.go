//go:build integration

package server

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	tcvalkey "github.com/testcontainers/testcontainers-go/modules/valkey"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/downlink"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

const (
	testUp   = "/sys/" + nodeProduct + "/" + nodeDevice + "/thing/event/property/post"
	testDown = "/sys/" + nodeProduct + "/" + nodeDevice + "/thing/property/set"
)

type platform struct {
	cfg    conf.Config
	id     *testIdentity
	kv     *redis.Client
	bus    *mq.Conn
	uplink *nats.Subscription
}

func launchPlatform(t *testing.T) *platform {
	t.Helper()
	c := serviceConfig(t)
	// 每次写入都等刷盘。取配置允许的上限，避免把 CI 磁盘或调度的停顿当作 Valkey 故障。
	c.Registry.OpTimeout = time.Second
	c.Cache.ReadTimeout, c.Cache.WriteTimeout = c.Registry.OpTimeout, c.Registry.OpTimeout
	id := launchBackend(t, &c)
	ctx := t.Context()
	cacheNode, err := tcvalkey.Run(ctx, testutil.ValkeyImage,
		testcontainers.WithCmdArgs("--appendonly", "yes", "--appendfsync", "always"))
	require.NoError(t, err)
	testcontainers.CleanupContainer(t, cacheNode)
	uri, err := cacheNode.ConnectionString(ctx)
	require.NoError(t, err)
	c.Cache.Addrs = []string{strings.TrimPrefix(uri, "redis://")}
	kv := redis.NewClient(&redis.Options{Addr: c.Cache.Addrs[0]})
	t.Cleanup(func() { require.NoError(t, kv.Close()) })
	require.NoError(t, kv.Do(ctx, "ACL", "SETUSER", c.Cache.Username, "on", ">"+c.Cache.Password,
		"resetkeys", "~iot:sess:*", "~iot:node:*", "~iot:rl:connector:*", "+@all", "-@admin", "-@dangerous",
		"-keys", "-scan", "-randomkey", "resetchannels").Err())
	natsNode, err := tcnats.Run(ctx, testutil.NATSImage, testcontainers.WithCmd("-js"), testutil.NATSReady(),
		tcnats.WithUsername(c.NATS.User), tcnats.WithPassword(c.NATS.Password))
	require.NoError(t, err)
	testcontainers.CleanupContainer(t, natsNode)

	url, err := natsNode.ConnectionString(ctx)
	require.NoError(t, err)
	c.NATS.Servers = []string{url}
	bus, err := mq.Connect(ctx, c.NATS)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, bus.Close(context.Background())) })
	require.NoError(t, mq.EnsureStreams(ctx, bus.JetStream(), streams(c.NATS.Partitions)...))
	sub, err := bus.NATS().SubscribeSync("iot.up.*")
	require.NoError(t, err)
	require.NoError(t, bus.Flush(ctx))
	return &platform{cfg: c, id: id, kv: kv, bus: bus, uplink: sub}
}

type running struct {
	*Handle
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

func startNode(t *testing.T, c conf.Config) *running {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	h, err := New(ctx, &c, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	require.NotEmpty(t, h.GRPCAddr())
	require.Empty(t, h.MQTTAddr("tcp"))
	require.Error(t, h.node.check(ctx))
	r := &running{Handle: h, cancel: cancel, done: make(chan struct{})}
	go func() { r.err = h.Run(ctx); close(r.done) }()
	t.Cleanup(func() { cancel(); <-r.done })
	require.Eventually(t, func() bool {
		select {
		case <-r.done:
			return true
		default:
			return h.node.check(ctx) == nil
		}
	}, 15*time.Second, 10*time.Millisecond)
	select {
	case <-r.done:
		t.Fatalf("节点提前停止: %v", r.err)
	default:
	}
	require.NotEmpty(t, r.AdminAddr())
	require.NotEmpty(t, r.MQTTAddr("tcp"))
	require.Regexp(t, "^"+c.Node.Name+"-[a-z0-9]{6}$", r.NodeID())
	return r
}

func (r *running) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	select {
	case <-r.done:
		require.NoError(t, r.err)
	case <-time.After(20 * time.Second):
		t.Fatal("节点摘流超时")
	}
}

func (p *platform) event(t *testing.T, kind eventv1.UplinkKind) *eventv1.UplinkEnvelope {
	t.Helper()
	raw, err := p.uplink.NextMsg(7 * time.Second)
	require.NoError(t, err)
	var e eventv1.UplinkEnvelope
	require.NoError(t, proto.Unmarshal(raw.Data, &e))
	require.Equal(t, e.GetMid(), raw.Header.Get(mq.HeaderMsgID))
	if kind != 0 {
		require.Equal(t, kind, e.GetKind())
	}
	require.Equal(t, p.id.tenantID, e.GetTenantId())
	require.Equal(t, p.id.deviceID, e.GetDeviceId())
	return &e
}

func login(t *testing.T, node *running, secret string, version, result byte) *mqtt.Client {
	t.Helper()
	var d net.Dialer
	conn, err := d.DialContext(t.Context(), "tcp", node.MQTTAddr("tcp"))
	require.NoError(t, err)
	require.NoError(t, conn.SetDeadline(time.Now().Add(20*time.Second)))
	server := mqtt.New(&mqtt.Options{Logger: slog.New(slog.DiscardHandler)})
	client := server.NewClient(conn, "client", nodeClient, false)
	t.Cleanup(func() { client.Stop(nil); require.NoError(t, server.Close()) })
	client.Properties.ProtocolVersion = version
	pass := devicesign.NewPassword(nodeClient, nodeClient, time.Now().Add(time.Minute).Unix(), []byte(secret))
	pk := packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Connect},
		Connect: packets.ConnectParams{
			ProtocolName: []byte("MQTT"), ClientIdentifier: nodeClient, Username: []byte(nodeClient),
			UsernameFlag: true, PasswordFlag: true, Password: []byte(pass), Keepalive: 5,
		},
		Properties: packets.Properties{ReceiveMaximum: 1},
	}
	require.NoError(t, client.WritePacket(pk))
	ack := readPacket(t, client, packets.Connack)
	require.Equal(t, result, ack.ReasonCode)
	return client
}

func readPacket(t *testing.T, c *mqtt.Client, kind byte) packets.Packet {
	t.Helper()
	var h packets.FixedHeader
	require.NoError(t, c.ReadFixedHeader(&h))
	require.Equal(t, kind, h.Type)
	pk, err := c.ReadPacket(&h)
	require.NoError(t, err)
	return pk
}

func (p *platform) up(t *testing.T, c *mqtt.Client) {
	t.Helper()
	require.NoError(t, c.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, PacketID: 9, TopicName: testUp, Payload: []byte("payload"),
	}))
	ack := readPacket(t, c, packets.Puback)
	require.Zero(t, ack.ReasonCode)
	require.Equal(t, uint16(9), ack.PacketID)
	u := p.event(t, eventv1.UplinkKind_UPLINK_KIND_PUBLISH)
	require.Equal(t, testUp, u.GetTopic())
	require.Equal(t, []byte("payload"), u.GetPayload())
	id, err := idgen.Parse(p.id.deviceID)
	require.NoError(t, err)
	stream, err := p.bus.JetStream().Stream(t.Context(), mq.PartitionStreamName(mq.StreamUplink,
		mq.Partition(id, p.cfg.NATS.Partitions)))
	require.NoError(t, err)
	stored, err := stream.GetMsg(t.Context(), 2)
	require.NoError(t, err)
	require.Equal(t, u.GetMid(), stored.Header.Get(mq.HeaderID))
}

func (p *platform) down(t *testing.T, c *mqtt.Client, node string) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, c.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, PacketID: 21,
		Filters: []packets.Subscription{{Filter: testDown, Qos: 1}, {Filter: "/sys/+/+/thing/property/set", Qos: 1}},
	}))
	require.Equal(t, []byte{1, 0x87}, readPacket(t, c, packets.Suback).ReasonCodes)
	delivery := downlink.NewClient(p.bus, downlink.ClientOptions{Service: "command"})
	request := &eventv1.DownlinkMessage{
		Mid: idgen.NewString(), TenantId: p.id.tenantID, DeviceId: p.id.deviceID,
		Kind: eventv1.DownlinkKind_DOWNLINK_KIND_PROPERTY_SET, ProductKey: nodeProduct, DeviceName: nodeDevice,
		Topic: testDown, Qos: 1, Payload: []byte("command"), ExpireTime: timestamppb.New(time.Now().Add(time.Minute)),
	}
	ack, err := delivery.Send(ctx, node, request)
	require.NoError(t, err)
	require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, ack.GetResult())
	pk := readPacket(t, c, packets.Publish)
	require.Equal(t, testDown, pk.TopicName)
	require.Equal(t, request.GetPayload(), pk.Payload)
	require.Equal(t, byte(1), pk.FixedHeader.Qos)
	// 设备只允许一条在途。尚未回执时拒绝第二条，不得保留待发记录。
	denied, err := delivery.Send(ctx, node, request)
	require.NoError(t, err)
	require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_RATE_LIMITED, denied.GetResult())
	require.NoError(t, c.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: pk.PacketID,
	}))
	e := p.event(t, eventv1.UplinkKind_UPLINK_KIND_DELIVERED)
	require.Equal(t, request.GetMid(), e.GetDownlinkMid())
	require.Equal(t, testDown, e.GetTopic())
	request.DeviceId = idgen.NewString()
	ack, err = delivery.Send(ctx, node, request)
	require.NoError(t, err)
	require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION, ack.GetResult())
}

func TestConnectorNode(t *testing.T) {
	p := launchPlatform(t)
	ctx := t.Context()
	first := startNode(t, p.cfg)
	second := startNode(t, p.cfg)
	require.NotEqual(t, first.NodeID(), second.NodeID())
	login(t, first, idgen.NewString(), 5, 0x86)
	c := login(t, first, p.id.secret, 5, 0)
	require.Greater(t, p.id.syncs.Load(), int64(0))
	active := p.event(t, eventv1.UplinkKind_UPLINK_KIND_CONNECT)
	require.Equal(t, first.NodeID(), active.GetNode())
	require.Equal(t, "30", active.GetProperties()["mqtt.keepalive"])
	p.up(t, c)
	p.down(t, c, first.NodeID())
	next := login(t, second, p.id.secret, 5, 0)
	require.Equal(t, byte(0x8e), readPacket(t, c, packets.Disconnect).ReasonCode)
	p.assertTransition(t, active, second)
	require.GreaterOrEqual(t, p.id.resolves.Load(), int64(2))
	require.GreaterOrEqual(t, p.id.products.Load(), int64(2))

	result := first.node.control.Send(ctx, second.NodeID(), biz.Control{Action: biz.Drain, Reason: string(biz.NodeDrain)})
	require.Equal(t, biz.Done, result)
	require.Equal(t, byte(0x8b), readPacket(t, next, packets.Disconnect).ReasonCode)
	off := p.event(t, eventv1.UplinkKind_UPLINK_KIND_DISCONNECT)
	require.Equal(t, string(biz.NodeDrain), off.GetReason())
	require.Eventually(t, func() bool {
		n, err := p.kv.Exists(ctx, "iot:node:"+second.NodeID(), session.Key(nodeProduct, nodeDevice)).Result()
		return err == nil && n == 0
	}, 9*time.Second, 25*time.Millisecond)
	require.Error(t, second.node.check(ctx))
	select {
	case <-second.done:
		t.Fatalf("运维摘流不得退出: %v", second.err)
	default:
	}
	second.stop(t)
	p.reset(t)
	legacy := login(t, first, p.id.secret, 4, 0)
	e := p.event(t, eventv1.UplinkKind_UPLINK_KIND_CONNECT)
	require.Equal(t, "3.1.1", e.GetProperties()["mqtt.version"])
	require.NoError(t, legacy.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Disconnect}}))
	last := p.event(t, eventv1.UplinkKind_UPLINK_KIND_DISCONNECT)
	require.Equal(t, string(biz.Disconnect), last.GetReason())
	first.stop(t)
	require.Zero(t, p.kv.ZCard(ctx, session.NodeIndexKey()).Val())
}

func (p *platform) assertTransition(t *testing.T, old *eventv1.UplinkEnvelope, n *running) {
	t.Helper()
	seen := map[eventv1.UplinkKind]*eventv1.UplinkEnvelope{}
	for range 2 {
		e := p.event(t, 0)
		seen[e.GetKind()] = e
	}
	off := seen[eventv1.UplinkKind_UPLINK_KIND_DISCONNECT]
	require.Equal(t, old.GetConnectionId(), off.GetConnectionId())
	require.Equal(t, string(biz.SessionTakenOver), off.GetReason())
	next := seen[eventv1.UplinkKind_UPLINK_KIND_CONNECT]
	require.Greater(t, next.GetEpoch(), old.GetEpoch())
	current, err := session.NewReader(n.node.in.cache).Lookup(t.Context(), nodeProduct, nodeDevice)
	require.NoError(t, err)
	require.Equal(t, next.GetConnectionId(), current.ConnectionID)
	require.Equal(t, n.NodeID(), current.Node)
}

func (p *platform) reset(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	key := "iot:sess:gen:{" + cache.SlotTag(0) + "}"
	prior, err := p.kv.Get(ctx, key).Result()
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), "key")
	c := p.cfg
	require.NoError(t, os.WriteFile(file, []byte(c.ServiceToken.Keys[c.ServiceToken.Active].PrivateKey), 0o600))
	t.Setenv("IOT_CONNECTOR_SERVICE_TOKEN__KEYS__CONNECTORDEV1__PRIVATE_KEY_FILE", file)
	t.Setenv("IOT_CONNECTOR_PRINCIPAL_TOKEN__KEYS__APIGWDEV1__PUBLIC_KEY", c.PrincipalToken.Keys["apigwtest1"].PublicKey)

	t.Setenv("IOT_CONNECTOR_CACHE__ADDRS", c.Cache.Addrs[0])
	t.Setenv("IOT_CONNECTOR_CACHE__PASSWORD", c.Cache.Password)
	t.Setenv("IOT_CONNECTOR_NATS__PASSWORD", c.NATS.Password)
	t.Setenv("IOT_CONNECTOR_NODE__NAME", c.Node.Name)
	require.NoError(t, ResetGenerations(ctx, "../../../configs/connector.yaml"))
	after, err := p.kv.Get(ctx, key).Result()
	require.NoError(t, err)
	require.NotEqual(t, prior, after)
}

func TestNodeFailureHandling(t *testing.T) {
	p := launchPlatform(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := p.cfg
	var lc net.ListenConfig
	occupied, err := lc.Listen(ctx, "tcp", testAddr)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, occupied.Close()) })
	c.MQTT.TCPAddr = occupied.Addr().String()
	h, err := New(ctx, &c, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	require.ErrorContains(t, h.Run(ctx), "mqtt")
	require.Zero(t, p.kv.Exists(ctx, "iot:node:"+h.NodeID()).Val())

	// 进程停顿到墓碑过期后恢复。租约已不存在，上次签发过久，不能以原 ID 继续服务。
	// 签发时刻由续约保存，只把它提前，没有保存时会被当作首次签发而不拒绝。
	stale, err := New(ctx, &p.cfg, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	require.NoError(t, stale.node.renew(ctx, time.Now()))
	stale.node.issued -= (12 * time.Hour).Milliseconds()
	require.NoError(t, p.kv.Del(ctx, "iot:node:"+stale.NodeID()).Err())
	require.ErrorIs(t, stale.Run(ctx), errReaped)
	require.Zero(t, p.kv.Exists(ctx, "iot:node:"+stale.NodeID()).Val())

	r := startNode(t, p.cfg)
	device := login(t, r, p.id.secret, 5, 0)
	active := p.event(t, eventv1.UplinkKind_UPLINK_KIND_CONNECT)
	key := "iot:node:" + r.NodeID()
	require.NoError(t, p.kv.Set(ctx, key, "reaped", time.Minute).Err())
	require.Equal(t, byte(0x8b), readPacket(t, device, packets.Disconnect).ReasonCode)
	offline := p.event(t, eventv1.UplinkKind_UPLINK_KIND_DISCONNECT)
	require.Equal(t, active.GetEpoch(), offline.GetEpoch())
	require.Equal(t, string(biz.NodeDrain), offline.GetReason())
	select {
	case <-r.done:
		require.ErrorIs(t, r.err, errReaped)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.Equal(t, "reaped", p.kv.Get(ctx, key).Val())
	require.Error(t, r.node.check(ctx))
}

// TestNodeRecoveryAndRevocation 只删除本用例专属 Valkey 中的租约、会话与索引，等待续租和常规对账修复。
// 随后的吊销仅发送 durable 事件，验证不能依赖缓存失效广播才能拒绝旧上下文。
func TestNodeRecoveryAndRevocation(t *testing.T) {
	p := launchPlatform(t)
	p.cfg.Registry.ReconcileInterval = 250 * time.Millisecond
	n := startNode(t, p.cfg)
	ctx := t.Context()
	device := login(t, n, p.id.secret, 5, 0)
	online := p.event(t, eventv1.UplinkKind_UPLINK_KIND_CONNECT)
	reg := session.Key(nodeProduct, nodeDevice)
	set := session.NodeSessionsKey(n.NodeID())
	index, lease := session.NodeIndexKey(), "iot:node:"+n.NodeID()
	require.NoError(t, p.kv.Del(ctx, reg, set, index, lease).Err())
	require.Eventually(t, func() bool {
		conn, err := p.kv.HGet(ctx, reg, "conn").Result()
		return err == nil && conn == online.GetConnectionId() && p.kv.SIsMember(ctx, set, nodeClient).Val() &&
			p.kv.ZScore(ctx, index, n.NodeID()).Val() > 0 && strings.HasPrefix(p.kv.Get(ctx, lease).Val(), "alive:")
	}, 5*time.Second, 25*time.Millisecond)
	p.id.disabled.Store(true)
	p.revoke(t)
	require.Equal(t, byte(0x98), readPacket(t, device, packets.Disconnect).ReasonCode)
	offline := p.event(t, eventv1.UplinkKind_UPLINK_KIND_DISCONNECT)
	require.Equal(t, string(biz.Disabled), offline.GetReason())
	require.Equal(t, online.GetEpoch(), offline.GetEpoch())
	require.Eventually(t, func() bool {
		n, err := p.kv.Exists(ctx, reg, set).Result()
		return err == nil && n == 0
	}, 5*time.Second, 25*time.Millisecond)
	login(t, n, p.id.secret, 5, 0x87)
	require.GreaterOrEqual(t, p.id.resolves.Load(), int64(2))
	n.stop(t)
}

func (p *platform) revoke(t *testing.T) {
	t.Helper()
	d := p.id
	tenant, err := idgen.Parse(d.tenantID)
	require.NoError(t, err)
	body, err := anypb.New(&devicev1.DeviceAccessRevokedPayload{
		DeviceId: d.deviceID, ProductId: d.productID, ProductKey: nodeProduct, DeviceName: nodeDevice,
		Revision: 5, CredentialRevision: 1, Reason: devicev1.DeviceAccessRevokedPayload_REASON_DISABLED,
	})
	require.NoError(t, err)
	now, mid := time.Now(), idgen.New()
	pub := mq.NewPublisher(p.bus, mq.PublisherOptions{Service: "device"})
	_, err = pub.Publish(t.Context(), mq.Event{
		ID: mid, Tenant: tenant, Time: now, Type: "iot.device.device.access_revoked.v1",
		Subject: mq.DomainSubject("device", "device", "access_revoked"),
		Payload: &eventv1.DomainEvent{
			Id: mid.String(), Type: "device.device.access_revoked", Source: "device", TenantId: d.tenantID,
			AggregateType: "device", AggregateId: d.deviceID, AggregateVersion: 5, OccurTime: timestamppb.New(now), Payload: body,
		},
	})
	require.NoError(t, err)
}
