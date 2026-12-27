//go:build integration

package server

import (
	"context"
	"errors"
	"io"
	"maps"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/data/nodecontrol"
)

// 只在真实业务操作成功后制造消费失败。第一次 NAK，第二次转入 DLQ，
// 重放不再注入故障。三个 durable 由各自的 JetStream 拉取循环驱动。
type replayReceiver struct {
	nodecontrol.Receiver
	nodecontrol.Tenants
	device, tenant, certificate atomic.Int32
	invalidated, refreshed      atomic.Int32
}

func afterAction(count *atomic.Int32, err error) error {
	if err != nil {
		return err
	}
	switch count.Add(1) {
	case 1:
		return errors.New("处理完会话后临时失败")
	case 2:
		return mq.Permanent(errors.New("重复投递完成后转入死信"))
	default:
		return nil
	}
}

func (r *replayReceiver) RevokeDevice(ctx context.Context, d biz.Device, reason biz.Reason) error {
	err := r.Receiver.RevokeDevice(ctx, d, reason)
	if d.Revision != 5 {
		return err
	}
	return afterAction(&r.device, err)
}

func (r *replayReceiver) RevokeCertificate(ctx context.Context, tenantID, deviceID uuid.UUID, fp, issuer string) error {
	return afterAction(&r.certificate, r.Receiver.RevokeCertificate(ctx, tenantID, deviceID, fp, issuer))
}

func (r *replayReceiver) Apply(ctx context.Context, v biz.Tenant) error {
	err := r.Tenants.Apply(ctx, v)
	if v.Enabled {
		return err
	}
	return afterAction(&r.tenant, err)
}

// 只替换处理后的故障返回值，保留真实订阅、水位、租户缓存、会话通知与 MQTT 生命周期。
func startReplayNode(t *testing.T, p *platform) (*running, *replayReceiver) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)
	h, err := New(ctx, &p.cfg, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	l := &lifecycle{node: h.node, failed: make(chan error, 1)}
	t.Cleanup(func() {
		err := l.shutdown(ctx)
		require.NoError(t, errors.Join(err, h.grpcLn.Close(), h.app.Close(context.WithoutCancel(ctx))))
	})
	start := l.app.Clock().Now()
	require.NoError(t, l.renew(ctx, start))
	l.launch(ctx, "lease", func(ctx context.Context) error { return l.maintain(ctx, start) })
	require.NoError(t, l.in.registry.LoadGenerations(ctx))
	receiver := &replayReceiver{Receiver: l.hub, Tenants: l.tenants}
	invalidate, refresh := l.hub.InvalidateCertificate, l.hub.RefreshCRL
	l.hub.InvalidateCertificate = func(fp string) {
		invalidate(fp)
		receiver.invalidated.Add(1)
	}
	l.hub.RefreshCRL = func(id string) {
		refresh(id)
		receiver.refreshed.Add(1)
	}
	require.NoError(t, l.control.Subscribe(ctx, receiver))
	l.cleanups = append(l.cleanups, l.control.Drain)
	l.launch(ctx, l.tenants.Name(), l.tenants.Run)
	d, err := l.control.NewDomain(receiver, l.in.registry)
	require.NoError(t, err)
	l.launch(ctx, "domain", d.Run)
	require.NoError(t, l.wait(ctx, d.Ready()))
	require.NoError(t, l.listen(ctx))
	return &running{Handle: h}, receiver
}

type domainTrial struct {
	*platform
	*running
	receiver *replayReceiver
	iam      *testIdentity
}

func (d domainTrial) publish(t *testing.T, kind, id string, version int64, payload proto.Message) mq.PubAck {
	t.Helper()
	tenant, err := idgen.Parse(d.id.tenantID)
	require.NoError(t, err)
	body, err := anypb.New(payload)
	require.NoError(t, err)
	fields := strings.Split(kind, ".")
	now, mid := time.Now(), idgen.New()
	pub := mq.NewPublisher(d.bus, mq.PublisherOptions{Service: fields[0]})
	ack, err := pub.Publish(t.Context(), mq.Event{
		ID: mid, Tenant: tenant, Time: now, Type: "iot." + kind + ".v1", Subject: "dom." + kind,
		Payload: &eventv1.DomainEvent{
			Id: mid.String(), Type: kind, Source: fields[0], TenantId: d.id.tenantID,
			AggregateType: fields[1], AggregateId: id, AggregateVersion: version,
			OccurTime: timestamppb.New(now), Payload: body,
		},
	})
	require.NoError(t, err)
	require.Equal(t, mq.StreamDomain, ack.Stream)
	require.False(t, ack.Duplicate)
	return ack
}

func (d domainTrial) waitAck(t *testing.T, durable string, ack mq.PubAck) {
	t.Helper()
	require.Eventually(t, func() bool {
		seq, err := d.bus.ConsumerAckFloor(t.Context(), mq.StreamDomain, durable)
		return err == nil && seq >= ack.Sequence
	}, 5*time.Second, 20*time.Millisecond)
}

func (d domainTrial) deadLetter(t *testing.T, durable string, ack mq.PubAck, count *atomic.Int32) *mq.DLQMessage {
	t.Helper()
	ctx := t.Context()
	var dead *mq.DLQMessage
	require.Eventually(t, func() bool {
		msg, err := d.bus.DLQNext(ctx, 1, mq.DLQSubject("connector", durable))
		if err != nil {
			return false
		}
		dead = msg
		return true
	}, 8*time.Second, 25*time.Millisecond)
	d.waitAck(t, durable, ack)
	require.EqualValues(t, 2, count.Load())
	require.Equal(t, "2", dead.Header.Get(mq.HeaderDLQDelivered))
	require.Equal(t, mq.StreamDomain, dead.Header.Get(mq.HeaderDLQStream))
	require.Equal(t, durable, dead.Header.Get(mq.HeaderDLQConsumer))
	require.Equal(t, strconv.FormatUint(ack.Sequence, 10), dead.Header.Get(mq.HeaderDLQSequence))
	stream, err := d.bus.JetStream().Stream(ctx, mq.StreamDomain)
	require.NoError(t, err)
	original, err := stream.GetMsg(ctx, ack.Sequence)
	require.NoError(t, err)
	require.Equal(t, original.Header.Get(mq.HeaderID), dead.ID())
	require.Equal(t, original.Subject, dead.Header.Get(mq.HeaderDLQSubject))
	require.Equal(t, original.Data, dead.Data)
	return dead
}

// 对真实死信执行共享契约 §5 的单条重放。收到 PubAck 后才删除原死信。
func (d domainTrial) replay(t *testing.T, dead *mq.DLQMessage, count *atomic.Int32) {
	t.Helper()
	ctx := t.Context()
	h := maps.Clone(dead.Header)
	for k := range h {
		if strings.HasPrefix(k, "Iot-Dlq-") || strings.HasPrefix(k, "Nats-") {
			delete(h, k)
		}
	}
	h.Set(mq.HeaderReplay, "1")
	h.Set(mq.HeaderMsgID, dead.ID()+"-r1")
	msg := &nats.Msg{Subject: dead.Header.Get(mq.HeaderDLQSubject), Header: h, Data: dead.Data}
	pub := mq.NewPublisher(d.bus, mq.PublisherOptions{Service: "data"})
	ack, err := pub.PublishMsg(ctx, msg)
	require.NoError(t, err)
	require.False(t, ack.Duplicate)
	require.Equal(t, mq.StreamDomain, ack.Stream)
	require.NoError(t, d.bus.DLQDelete(ctx, dead.Sequence))
	d.waitAck(t, dead.Header.Get(mq.HeaderDLQConsumer), ack)
	require.EqualValues(t, 3, count.Load())
	again, err := pub.PublishMsg(ctx, msg)
	require.NoError(t, err)
	require.True(t, again.Duplicate)
	require.Equal(t, ack.Sequence, again.Sequence)
	state, err := d.bus.DLQStats(ctx, "dlq.connector.>")
	require.NoError(t, err)
	require.Empty(t, state.Subjects)
}

type replaySession struct {
	client *mqtt.Client
	online *eventv1.UplinkEnvelope
}

func (d domainTrial) connect(t *testing.T) replaySession {
	t.Helper()
	client := login(t, d.running, d.id.secret, 5, 0)
	return replaySession{client: client, online: d.event(t, eventv1.UplinkKind_UPLINK_KIND_CONNECT)}
}

func (d domainTrial) disconnected(t *testing.T, s replaySession, reason biz.Reason) {
	t.Helper()
	require.Equal(t, byte(0x98), readPacket(t, s.client, packets.Disconnect).ReasonCode)
	d.awaitOffline(t, s, reason)
}

func (d domainTrial) awaitOffline(t *testing.T, s replaySession, reason biz.Reason) {
	t.Helper()
	offline := d.event(t, eventv1.UplinkKind_UPLINK_KIND_DISCONNECT)
	require.Equal(t, string(reason), offline.GetReason())
	require.Equal(t, s.online.GetConnectionId(), offline.GetConnectionId())
	require.Eventually(t, func() bool {
		count, err := d.kv.Exists(t.Context(), session.Key(nodeProduct, nodeDevice), session.NodeSessionsKey(d.NodeID())).Result()
		return err == nil && count == 0
	}, 5*time.Second, 20*time.Millisecond)
}

// 必须是同一条连接继续收到 PUBACK，且下一封 UPLINK 是该连接的 PUBLISH。
// 因此缺失、重复的上下线事件和只保留注册表条目的假在线都会令断言失败。
func (d domainTrial) stillOnline(t *testing.T, s replaySession) {
	t.Helper()
	ctx := t.Context()
	deviceID, err := idgen.Parse(d.id.deviceID)
	require.NoError(t, err)
	row, err := d.kv.HGetAll(ctx, session.Key(nodeProduct, nodeDevice)).Result()
	require.NoError(t, err)
	require.Equal(t, idgen.Compact(deviceID), row["did"])
	require.Equal(t, s.online.GetConnectionId(), row["conn"])
	require.Equal(t, d.NodeID(), row["node"])
	indexed, err := d.kv.SIsMember(ctx, session.NodeSessionsKey(d.NodeID()), nodeClient).Result()
	require.NoError(t, err)
	require.True(t, indexed)
	require.NotNil(t, d.node.hub.Connection(s.online.GetConnectionId()))
	require.NoError(t, s.client.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
		PacketID:    8, TopicName: testUp, Payload: []byte("active"),
	}))
	ack := readPacket(t, s.client, packets.Puback)
	require.Zero(t, ack.ReasonCode)
	require.Equal(t, uint16(8), ack.PacketID)
	e := d.event(t, eventv1.UplinkKind_UPLINK_KIND_PUBLISH)
	require.Equal(t, s.online.GetEpoch(), e.GetEpoch())
	require.Equal(t, s.online.GetConnectionId(), e.GetConnectionId())
	require.Equal(t, []byte("active"), e.GetPayload())
}

func (d domainTrial) revokeRevision(t *testing.T, rev int64) mq.PubAck {
	t.Helper()
	return d.publish(t, "device.device.access_revoked", d.id.deviceID, rev, &devicev1.DeviceAccessRevokedPayload{
		DeviceId: d.id.deviceID, ProductId: d.id.productID, ProductKey: nodeProduct, DeviceName: nodeDevice,
		Revision: rev, CredentialRevision: 1, Reason: devicev1.DeviceAccessRevokedPayload_REASON_DISABLED,
	})
}

func (d domainTrial) replaceDevice(t *testing.T) replaySession {
	t.Helper()
	const durable = "connector-dom-device"
	s := d.connect(t)
	old := d.id
	key := biz.Key{ProductKey: nodeProduct, DeviceName: nodeDevice}
	generation := d.node.in.registry.Generation(key)
	old.disabled.Store(true)
	ack := d.revokeRevision(t, 5)
	d.disconnected(t, s, biz.Disabled)
	dead := d.deadLetter(t, durable, ack, &d.receiver.device)
	// 进入死信后等待真实缺口修复，不能直接清除认证缓存。
	require.Eventually(t, func() bool {
		return d.node.in.registry.Generation(key).Token != generation.Token
	}, 8*time.Second, 20*time.Millisecond)
	d.waitAck(t, durable, d.revokeRevision(t, 6))
	next := &testIdentity{
		tenantID: old.tenantID, productID: old.productID, deviceID: idgen.NewString(), secret: idgen.Compact(idgen.New()),
	}
	old.replacement.Store(next)
	d.id = next
	replacement := d.connect(t)
	require.Greater(t, replacement.online.GetEpoch(), s.online.GetEpoch())
	require.Greater(t, next.resolves.Load(), int64(0))
	d.replay(t, dead, &d.receiver.device)
	prefix := session.Key(nodeProduct, nodeDevice) + ":wm:" + idgen.Compact(uuid.MustParse(old.tenantID)) + ":"
	level, err := d.kv.Get(t.Context(), prefix+idgen.Compact(uuid.MustParse(old.deviceID))).Result()
	require.NoError(t, err)
	require.Equal(t, "6", level)
	exists, err := d.kv.Exists(t.Context(), prefix+idgen.Compact(uuid.MustParse(next.deviceID))).Result()
	require.NoError(t, err)
	require.Zero(t, exists)
	login(t, d.running, old.secret, 5, 0x86)
	d.stillOnline(t, replacement)
	return replacement
}

func (d domainTrial) changeTenant(t *testing.T, disabled bool, rev int64) mq.PubAck {
	t.Helper()
	action := "enabled"
	if disabled {
		action = "disabled"
	}
	return d.publish(t, "iam.tenant."+action, d.id.tenantID, rev, &iamv1.TenantStateChangedPayload{
		Disabled: disabled, ChangeTime: timestamppb.Now(),
	})
}

func (d domainTrial) reenableTenant(t *testing.T, s replaySession) replaySession {
	t.Helper()
	const durable = "connector-dom-tenant"
	syncs := d.iam.syncs.Load()
	ack := d.changeTenant(t, true, 5)
	d.disconnected(t, s, biz.Suspended)
	dead := d.deadLetter(t, durable, ack, &d.receiver.tenant)
	require.Eventually(t, func() bool { return d.iam.syncs.Load() > syncs }, 5*time.Second, 20*time.Millisecond)
	// 快照 RPC 开始时计数已增加，再等一次串行对账，确保上轮缺口修复的踢线都已提交。
	require.NoError(t, d.node.tenants.OnGap(t.Context()))
	login(t, d.running, d.id.secret, 5, 0x97)
	d.waitAck(t, durable, d.changeTenant(t, false, 6))
	enabled := d.connect(t)
	require.Greater(t, enabled.online.GetEpoch(), s.online.GetEpoch())
	d.replay(t, dead, &d.receiver.tenant)
	tenantID := uuid.MustParse(d.id.tenantID)
	state, found, err := d.node.in.registry.Tenant(t.Context(), tenantID)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, biz.Tenant{ID: tenantID, Version: 6, Enabled: true}, state)
	d.stillOnline(t, enabled)
	return enabled
}

func (d domainTrial) revokeCertificate(t *testing.T, s replaySession) {
	t.Helper()
	cert := idgen.NewString()
	ack := d.publish(t, "pki.certificate.revoked", cert, 3, &pkiv1.CertificateRevokedPayload{
		CertificateId: cert, DeviceId: d.id.deviceID, FingerprintSha256: strings.Repeat("a1", 32),
		IssuerId: idgen.NewString(), RevokeTime: timestamppb.Now(),
	})
	dead := d.deadLetter(t, "connector-dom-pki", ack, &d.receiver.certificate)
	require.EqualValues(t, 2, d.receiver.invalidated.Load())
	require.EqualValues(t, 2, d.receiver.refreshed.Load())
	d.stillOnline(t, s)
	d.replay(t, dead, &d.receiver.certificate)
	require.EqualValues(t, 3, d.receiver.invalidated.Load())
	require.EqualValues(t, 3, d.receiver.refreshed.Load())
	d.stillOnline(t, s)
}

// TestDomainRedeliveryAndReplay 逐次验证同名重建、租户重新启用和用密钥认证的设备会话。
func TestDomainRedeliveryAndReplay(t *testing.T) {
	p := launchPlatform(t)
	n, receiver := startReplayNode(t, p)
	trial := domainTrial{platform: p, running: n, receiver: receiver, iam: p.id}
	s := trial.replaceDevice(t)
	s = trial.reenableTenant(t, s)
	trial.revokeCertificate(t, s)
	// 主动完成最后一条会话，再核对离线信封和索引，避免清理阶段遗留未消费的消息。
	require.NoError(t, s.client.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Disconnect}}))
	trial.awaitOffline(t, s, biz.Disconnect)
}
