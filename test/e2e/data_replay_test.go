//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

const (
	commandWriter = "data-writer-cmdlog"
	commandDLQ    = "dlqConsumers/data." + commandWriter
)

// rawUplink 是一条自行编码的系统上行，可以用完全相同的字节重发，也可以携带 SDK 会在本地拒绝的内容。
type rawUplink struct {
	topic, id string
	body      []byte
}

func newUplink(t *testing.T, d *devicev1.Device, kind topic.Kind, at time.Time, params string) rawUplink {
	t.Helper()
	id := idgen.NewString()
	body, err := alink.EncodeRequest(alink.Request{ID: id, Timestamp: alink.NewTimestamp(at), Params: []byte(params)})
	require.NoError(t, err)
	return rawUplink{topic.Build(kind, d.GetProductKey(), d.GetDeviceName(), ""), id, body}
}

// batchUplink 编码一条批量上报，在同一时刻产出一条 PROPERTY 和一条 sample 事件。
func batchUplink(t *testing.T, d *devicev1.Device, pt dataPoint, n int) rawUplink {
	t.Helper()
	params := fmt.Sprintf(`{"properties":{"seq":[{"value":%[2]d,"time":%[1]d}],"v1":[{"value":%[3]g,"time":%[1]d}]},
        "events":{"sample":[{"value":{"n":%[4]d},"time":%[1]d}]}}`, pt.at.UnixMilli(), pt.seq, pt.v1, n)
	return newUplink(t, d, topic.KindBatchPost, pt.at, params)
}

// uplinkReplies 取出 Publish 对应的系统应答。Publish 只等待 PUBACK，应答没有对应的 SDK 待办，从未匹配应答回调中单独确认。
func uplinkReplies(t *testing.T) (<-chan device.Ignored, device.Option) {
	t.Helper()
	replies := make(chan device.Ignored, 4)
	return replies, device.WithHooks(device.Hooks{DownlinkIgnored: func(msg device.Ignored) {
		if msg.Reason == "unmatched_reply" {
			select {
			case replies <- msg:
			default:
				t.Error("收到意外的额外上行应答")
			}
		}
	}})
}

// send 发布一次并等到平台以 code 应答。
func (u rawUplink) send(t *testing.T, c *device.Client, replies <-chan device.Ignored, code alink.Code) {
	t.Helper()
	receipt, err := c.Publish(probeCtx(t), u.topic, u.body)
	require.NoError(t, err)
	require.True(t, receipt.Committed)
	require.Equal(t, 1, receipt.Attempts)
	reply := sdkNext(t, replies)
	require.Equal(t, u.topic+"_reply", reply.Topic)
	require.Equal(t, u.id, reply.ID)
	require.EqualValues(t, code, reply.Code)
}

// TestDataReplayOverGateway 用同一测试租户核对设备重发和旧指令事件重放后的实际写入。
// 产品开启调试，首次上报与指令应答都有处理记录，可以和重复报文的记录对照。
func TestDataReplayOverGateway(t *testing.T) {
	g := newGateway(t)
	tenant, owner := g.tenantAdmin(t)
	s := sdkDebugProduct(t, owner)
	d, cfg := s.device(t, "data-replay")
	bus := dataBus(t)
	replies, hooks := uplinkReplies(t)
	c, err := device.New(cfg, hooks)
	require.NoError(t, err)
	var executions atomic.Int32
	require.NoError(t, c.HandleService("echo", func(_ context.Context, req device.ServiceCall) (any, error) {
		executions.Add(1)
		return req.Params, nil
	}))
	start := clock.Real().Now().Add(-time.Second)
	stop := sdkRun(t, c)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	s.checkDataConnection(t, d, start)
	s.resendBatch(t, d, c, replies, stop)
	s.replayCommand(t, bus, tenant.id, d)
	require.EqualValues(t, 1, executions.Load())
}

func (s *sdkTestProduct) resendBatch(t *testing.T, d *devicev1.Device, c *device.Client,
	replies <-chan device.Ignored, stop func(),
) {
	t.Helper()
	now := clock.Real().Now().Truncate(time.Millisecond)
	sample := dataPoint{at: now, seq: 71, v1: 2.5}
	up := batchUplink(t, d, sample, 17)
	up.send(t, c, replies, alink.CodeOK)
	s.checkDataLatest(t, d, sample)
	s.events(t, d, now.Add(-time.Second), "17")
	// 原消息已收到业务应答并落库，更换连接后使用完全相同的字节重发。
	stop()
	s.state(t, d, devicev1.Device_STATE_OFFLINE)
	sdkRun(t, c)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	require.Less(t, clock.Real().Since(now), 10*time.Minute)
	up.send(t, c, replies, alink.CodeOK)
	q := dataRange(now.Add(-time.Second), clock.Real().Now().Add(time.Minute))
	q.Set("sortDirection", datav1.SortDirection_SORT_DIRECTION_ASCENDING.String())
	var messages datav1.ListMessageLogsResponse
	path := "/api/v1/" + d.GetName()
	s.poll(t, path+"/messageLogs?"+q.Encode(), &messages, func() bool { return len(messages.GetMessageLogs()) >= 2 })
	rows := messages.GetMessageLogs()
	require.Len(t, rows, 2)
	require.NotEqual(t, rows[0].GetMid(), rows[1].GetMid())
	for i, msg := range rows {
		require.Equal(t, up.id, msg.GetDeviceMessageId())
		require.Equal(t, up.topic, msg.GetTopic())
		require.EqualValues(t, len(up.body), msg.GetPayloadSizeBytes())
		require.Equal(t, up.body, msg.GetPayload())
		require.EqualValues(t, 200, msg.GetCode())
		require.Equal(t, i == 1, msg.GetDuplicate())
		require.EqualValues(t, []int{2, 0}[i], msg.GetEventCount())
	}
	s.checkDataLatest(t, d, sample)
	s.events(t, d, now.Add(-time.Second), "17")
	var history datav1.ListPropertyRecordsResponse
	q["propertyIds"] = []string{"seq", "v1"}
	s.owner.call(t, http.MethodGet, path+"/propertyRecords?"+q.Encode(), nil).decode(t, &history)
	require.Len(t, history.GetPropertyRecords(), 1)
	row := history.GetPropertyRecords()[0]
	require.Equal(t, now.UnixMilli(), row.GetTs())
	require.Equal(t, sample.seq, row.GetValues()["seq"].GetIntValue())
	require.Equal(t, sample.v1, row.GetValues()["v1"].GetDoubleValue())
}

// 单独订阅本次产品的指定事件，保留 JetStream 给出的确切流序号，不拉取或改动业务消费者。
func watchDeviceEvents(t *testing.T, bus *mq.Conn, stream, subject string) jetstream.Consumer {
	t.Helper()
	js := bus.JetStream()
	name := "e2e-" + idgen.NewString()
	watch, err := js.CreateConsumer(probeCtx(t), stream, jetstream.ConsumerConfig{
		Name: name, FilterSubject: subject, DeliverPolicy: jetstream.DeliverNewPolicy,
		AckPolicy: jetstream.AckExplicitPolicy, InactiveThreshold: 3 * time.Minute,
	})
	require.NoError(t, err)
	ctx := t.Context()
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), probeTimeout)
		defer cancel()
		assert.NoError(t, js.DeleteConsumer(cleanup, stream, name))
	})
	return watch
}

type commandEvent struct {
	seq     uint64
	header  nats.Header
	payload []byte
	command *eventv1.CommandRecord
}

func nextCommandEvent(t *testing.T, watch jetstream.Consumer, mid string) commandEvent {
	t.Helper()
	ctx := probeCtx(t)
	m, err := watch.Next(jetstream.FetchContext(ctx))
	require.NoError(t, err)
	meta, err := m.Metadata()
	require.NoError(t, err)
	var e eventv1.DeviceEvent
	require.NoError(t, proto.Unmarshal(m.Data(), &e))
	require.Equal(t, mq.CETypeCommandStateChanged, m.Headers().Get(mq.HeaderType))
	require.Equal(t, e.GetMid(), m.Headers().Get(mq.HeaderID))
	require.Equal(t, mid, e.GetCommand().GetCommandMid())
	require.NoError(t, m.DoubleAck(ctx))
	return commandEvent{seq: meta.Sequence.Stream, header: m.Headers(), payload: m.Data(), command: e.GetCommand()}
}

func waitCommandWriter(t *testing.T, bus *mq.Conn, stream string, sequence uint64) {
	t.Helper()
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		for _, durable := range []string{commandWriter, dlqWriter, "rule-eval"} {
			floor, err := bus.ConsumerAckFloor(ctx, stream, durable)
			require.NoError(check, err)
			require.GreaterOrEqual(check, floor, sequence, "消费者 %s", durable)
		}
	}, sdkWait, iamPollInterval, "等待指令归档、时序写入和规则消费者确认 %s/%d", stream, sequence)
}

func (s *sdkTestProduct) replayCommand(t *testing.T, bus *mq.Conn, tenant string, d *devicev1.Device) {
	t.Helper()
	deviceID := uuid.MustParse(strings.TrimPrefix(d.GetName(), "devices/"))
	pid := uuid.MustParse(strings.TrimPrefix(s.product.GetName(), "products/"))
	partition := mq.Partition(deviceID, mq.DefaultPartitions)
	stream := mq.PartitionStreamName(mq.StreamEvents, partition)
	subject := mq.EventSubject(partition, mq.EventTypeCmd, uuid.MustParse(tenant), pid)
	watch := watchDeviceEvents(t, bus, stream, subject)
	trace := s.checkDataCommand(t, d)
	mid := strings.TrimPrefix(trace, "messageTraces/")
	cmd := s.commandRecord(t, "commands/"+mid)
	require.Greater(t, cmd.GetRevision(), int64(1))
	seen := make(map[int64]commandEvent)
	var last uint64
	for range cmd.GetRevision() {
		e := nextCommandEvent(t, watch, mid)
		v := e.command.GetRevision()
		require.Positive(t, v)
		require.LessOrEqual(t, v, cmd.GetRevision())
		require.NotContains(t, seen, v)
		require.Empty(t, e.header.Get(mq.HeaderReplay))
		seen[v] = e
		last = e.seq
	}
	require.Equal(t, eventv1.CommandState_COMMAND_STATE_CREATED, seen[1].command.GetState())
	require.Equal(t, eventv1.CommandState_COMMAND_STATE_SUCCEEDED, seen[cmd.GetRevision()].command.GetState())
	waitCommandWriter(t, bus, stream, last)
	s.checkArchivedCommand(t, tenant, cmd)

	// 已确认 N+1 落库，再用真实 N 的原始事件身份和平台重投标记重新发布。
	older := seen[cmd.GetRevision()-1]
	original := seen[1]
	admin := s.owner.g.padm(t)
	t.Cleanup(func() {
		if t.Failed() {
			for _, e := range []commandEvent{older, original} {
				for _, source := range []string{commandDLQ, dlqSource, dlqRule} {
					s.owner.g.cleanupConsumerDLQ(t, admin, source, e.header.Get(mq.HeaderID))
				}
			}
		}
	})
	// 只有两个修订时，N 与下面将经 DLQ 重放的 CREATED 是同一事件，为该次重放保留 -r1。
	ordinal := int64(1)
	if older.seq == original.seq {
		ordinal = 2
	}
	copyEvent, err := mq.ReplayMessage(&nats.Msg{Subject: subject, Header: older.header, Data: older.payload}, ordinal)
	require.NoError(t, err)
	ack, err := bus.JetStream().PublishMsg(probeCtx(t), copyEvent)
	require.NoError(t, err)
	require.False(t, ack.Duplicate)
	require.Equal(t, stream, ack.Stream)
	duplicate := nextCommandEvent(t, watch, mid)
	require.Equal(t, ack.Sequence, duplicate.seq)
	require.Greater(t, duplicate.seq, last)
	require.Equal(t, older.payload, duplicate.payload)
	require.Equal(t, older.header.Get(mq.HeaderID), duplicate.header.Get(mq.HeaderID))
	require.Equal(t, strconv.FormatInt(ordinal, 10), duplicate.header.Get(mq.HeaderReplay))
	require.Equal(t, copyEvent.Header.Get(mq.HeaderMsgID), duplicate.header.Get(mq.HeaderMsgID))
	waitCommandWriter(t, bus, stream, duplicate.seq)
	s.owner.g.requireCommandAccepted(t, admin, older)
	s.checkArchivedCommand(t, tenant, cmd)

	// 选取最早的 CREATED，从实际死信流经网关重放，核对原始事件身份和新流序号。
	s.owner.g.replayOldCommand(t, admin, bus, stream, subject, original)
	replay := nextCommandEvent(t, watch, mid)
	require.Greater(t, replay.seq, duplicate.seq)
	require.Equal(t, original.payload, replay.payload)
	require.Equal(t, original.header.Get(mq.HeaderID), replay.header.Get(mq.HeaderID))
	require.Equal(t, original.header.Get(mq.HeaderID)+"-r1", replay.header.Get(mq.HeaderMsgID))
	require.Equal(t, "1", replay.header.Get(mq.HeaderReplay))
	require.Empty(t, replay.header.Get(mq.HeaderDLQSubject))
	waitCommandWriter(t, bus, stream, replay.seq)
	s.owner.g.requireCommandAccepted(t, admin, original)
	s.checkArchivedCommand(t, tenant, cmd)
}

// 转死信后确认位置也会推进，必须排除旧版本被判为永久错误的情况。
func (g *gateway) requireCommandAccepted(t *testing.T, admin map[string]string, event commandEvent) {
	t.Helper()
	mid := event.header.Get(mq.HeaderID)
	for _, source := range []string{commandDLQ, dlqSource, dlqRule} {
		letter, err := g.findDLQ(probeCtx(t), admin, source, mid)
		require.NoError(t, err)
		require.Nil(t, letter, "合法的旧修订号不应进入 %s 死信，mid=%s", source, mid)
	}
}

func (g *gateway) replayOldCommand(t *testing.T, admin map[string]string, bus *mq.Conn,
	stream, subject string, old commandEvent,
) {
	t.Helper()
	h := maps.Clone(old.header)
	seq := strconv.FormatUint(old.seq, 10)
	h.Set(mq.HeaderMsgID, "dlq-"+stream+"-"+seq+"-"+commandWriter)
	h.Set(jetstream.ExpectedStreamHeader, mq.StreamDLQ)
	h.Set(mq.HeaderDLQSubject, subject)
	h.Set(mq.HeaderDLQStream, stream)
	h.Set(mq.HeaderDLQSequence, seq)
	h.Set(mq.HeaderDLQConsumer, commandWriter)
	h.Set(mq.HeaderDLQDelivered, "1")
	h.Set(mq.HeaderDLQReason, mq.DLQReasonPermanent+":E2E_REPLAY")
	h.Set(mq.HeaderDLQTime, clock.Real().Now().UTC().Format(mq.TimeLayout))
	ack, err := bus.JetStream().PublishMsg(probeCtx(t), &nats.Msg{
		Subject: mq.DLQSubject("data", commandWriter), Header: h, Data: old.payload,
	})
	require.NoError(t, err)
	require.Equal(t, mq.StreamDLQ, ack.Stream)
	require.False(t, ack.Duplicate)
	path := "/api/v1/dlqMessages/" + strconv.FormatUint(ack.Sequence, 10)
	var detail datav1.DlqMessage
	g.call(t, http.MethodGet, path, nil, admin).decode(t, &detail)
	require.True(t, detail.GetReplayable())
	require.Equal(t, stream+"/"+seq, detail.GetOrigin())
	require.Equal(t, old.header.Get(mq.HeaderID), detail.GetMid())
	require.Equal(t, commandDLQ, detail.GetConsumer())
	var replay datav1.ReplayDlqMessageResponse
	g.call(t, http.MethodPost, path+":replay", &datav1.ReplayDlqMessageRequest{}, admin).decode(t, &replay)
	require.False(t, replay.GetDuplicate())
	require.EqualValues(t, 1, replay.GetReplayCount())
	g.requireDLQGone(t, admin, path)
}

// 比较前先等待业务水位。重放后不轮询旧结果，否则可能在消息尚未消费时误判成功。
func (s *sdkTestProduct) checkArchivedCommand(t *testing.T, tenant string, cmd *commandv1.Command) {
	t.Helper()
	e := requireEnv(t, "HOST", "PG_PORT", "PG_APP_PASSWORD")
	cfg := db.DefaultConfig("iot-e2e")
	cfg.DSN = (&url.URL{
		Scheme: "postgres", User: url.User("command_app"), Host: net.JoinHostPort(e["HOST"], e["PG_PORT"]),
		Path: "iot_command", RawQuery: "sslmode=disable",
	}).String()
	cfg.Password = e["PG_APP_PASSWORD"]
	ctx := db.WithTenant(probeCtx(t), tenant)
	conn, err := db.Open(ctx, cfg, db.WithName("iot_command"))
	require.NoError(t, err)
	defer conn.Close()
	mid := strings.TrimPrefix(cmd.GetName(), "commands/")
	did := strings.TrimPrefix(cmd.GetDevice(), "devices/")
	var revision int64
	var state string
	var replyCode int32
	err = conn.InTx(ctx, func(ctx context.Context) error {
		return conn.Conn(ctx).Raw(`SELECT revision, state, reply_code FROM command
			WHERE tenant_id=? AND device_id=? AND id=? AND created_at=?`,
			tenant, did, mid, cmd.GetCreateTime().AsTime()).Row().Scan(&revision, &state, &replyCode)
	}, db.ReadOnly())
	require.NoError(t, err)
	require.Equal(t, cmd.GetRevision(), revision)
	require.Equal(t, "succeeded", state)
	require.Equal(t, cmd.GetReplyCode(), replyCode)
	var trace datav1.MessageTrace
	s.owner.call(t, http.MethodGet, "/api/v1/messageTraces/"+mid, nil).decode(t, &trace)
	archive := trace.GetCommandLog()
	require.Equal(t, mid, archive.GetMid())
	require.Equal(t, revision, archive.GetRevision())
	checkCommandArchive(t, cmd, archive)
}
