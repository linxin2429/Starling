//go:build integration

package natscluster_test

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/test/chaos/natscluster"
)

// telemetryAccount 是一个服务账号上的遥测日志客户端，使用服务实际调用的公共库。
type telemetryAccount struct {
	conn  *mq.Conn
	log   *telemetry.Log
	state *telemetry.State
}

func openTelemetry(t *testing.T, c *natscluster.Cluster, user, service string, partitions int) telemetryAccount {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers, cfg.Name, cfg.User, cfg.Password = c.URLs(), user, user, c.Password(user)
	conn, err := mq.Connect(t.Context(), cfg, mq.WithNATSOptions(nats.IgnoreDiscoveredServers()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.WithoutCancel(t.Context()))) })
	log, err := telemetry.NewLog(conn, service, user, c.SourceEpoch, partitions)
	require.NoError(t, err)
	return telemetryAccount{conn: conn, log: log, state: telemetry.NewState(conn, c.SourceEpoch)}
}

// read 用临时的有序消费者从头读取指定帧数。
func (a telemetryAccount) read(t *testing.T, kind string, count int) []telemetry.Message {
	t.Helper()
	f, err := a.log.Follow(t.Context(), kind, 0, 0)
	require.NoError(t, err)
	defer f.Close()
	var out []telemetry.Message
	for len(out) < count {
		msgs, err := f.Next(t.Context(), time.After(10*time.Second), count, 1<<20)
		require.NoError(t, err)
		require.NotEmpty(t, msgs, "没有读到 %s", kind)
		out = append(out, msgs...)
	}
	return out
}

// TestTelemetryRoleBoundaries 用真实账号授权走完一帧遥测的全部读写。缺少授权时调用会超时，多出的授权由反例发现。
func TestTelemetryRoleBoundaries(t *testing.T) {
	const partitions = 1
	c := natscluster.Start(t)
	ctx := t.Context()
	o := mq.StreamOptions{Replicas: 3, MaxBytes: 16 << 20}
	require.NoError(t, mq.EnsureStreams(ctx, c.JS, append(mq.TelemetryStreams(partitions, o, o, o, o), mq.DLQStream(o))...))
	admin := telemetry.NewStateFromJS(c.JS, c.SourceEpoch)
	for _, name := range telemetry.RequiredReaders() {
		require.NoError(t, admin.AddReader(ctx, name, partitions))
	}

	connector := openTelemetry(t, c, "connector", "connector", partitions)
	sw, _, err := connector.state.Switch(ctx)
	require.NoError(t, err)
	require.Empty(t, sw.Partitions)
	_, err = connector.log.Bounds(ctx, mq.StreamTelemetryRaw, 0)
	require.NoError(t, err)
	frame, err := telemetry.BuildUplink(ctx, mq.NewBuilder("connector", clock.Real(), nil), idgen.New(), 0,
		[]*eventv1.UplinkFrameEntry{{Envelope: []byte("envelope")}})
	require.NoError(t, err)
	_, err = connector.conn.JetStream().PublishMsg(ctx, frame, jetstream.WithExpectStream("TELEMETRY_RAW_0"))
	require.NoError(t, err)

	for _, user := range []string{"processor-2", "processor"} {
		// 两个副本使用不同账号，任一个都要能独立完成处理。
		a := openTelemetry(t, c, user, "processor", partitions)
		owners := telemetry.NewOwners(a.state, clock.Real(), user, partitions)
		_, err = owners.Renew(ctx, func(int) {})
		require.NoError(t, err)
		require.NoError(t, owners.Leave(ctx))
		require.Len(t, a.read(t, mq.StreamTelemetryRaw, 1), 1)
		tail, err := a.log.Tail(ctx, 0)
		require.NoError(t, err)
		next := &eventv1.TelemetryFrame{Through: &eventv1.TelemetrySource{Sequence: 1, Last: true}}
		if tail.Sequence == 0 {
			next.Records = []*eventv1.TelemetryRecord{telemetryRecord(t, partitions)}
		}
		_, err = a.log.Append(ctx, 0, tail, next)
		require.NoError(t, err)
		mark, err := a.state.SourcePosition(ctx, 0)
		require.NoError(t, err)
		_, err = a.state.SaveSourcePosition(ctx, 0, telemetry.Source{Sequence: 1, Last: true}, mark.Revision)
		require.NoError(t, err)
	}

	for _, r := range []struct{ user, service, name string }{
		{"data-writer", "data", telemetry.ReaderTimeseries},
		{"data-writer", "data", telemetry.ReaderLatest},
		{"rule-eval", "rule", telemetry.ReaderRule},
	} {
		a := openTelemetry(t, c, r.user, r.service, partitions)
		msgs := a.read(t, mq.StreamTelemetry, 2)
		got, err := telemetry.DecodeFrame(&msgs[0].Message)
		require.NoError(t, err)
		_, err = a.log.Bounds(ctx, mq.StreamTelemetryRaw, 0)
		require.NoError(t, err, "窗口截点取自原始日志的流尾")
		_, err = a.state.SourcePosition(ctx, 0)
		require.NoError(t, err)

		divert := telemetry.NewDiverter(a.conn, a.log, r.service)
		if r.name == telemetry.ReaderRule {
			// 规则读者把失败的记录留在内存中，重试流里只有 data-api 写入的死信重放。
			require.NoError(t, telemetryPublish(t, c, "data-api", mq.TelemetryRetrySubject(r.name, 0)))
		} else {
			id, err := telemetry.ParseIdentity(got.GetRecords()[0].GetEvent())
			require.NoError(t, err)
			open, err := divert.Divert(ctx, r.name, 0, &telemetry.Frame{TelemetryFrame: got, Sequence: 1},
				[]telemetry.Failure{{TenantID: id.TenantID}})
			require.NoError(t, err)
			stream, err := a.conn.JetStream().Stream(ctx, mq.StreamTelemetryRetry)
			require.NoError(t, err)
			_, err = stream.GetMsg(ctx, open.RetrySeq)
			require.NoError(t, err, "维护任务按序号核对重试消息是否仍在")
		}
		require.NoError(t, divert.DeadLetter(ctx, r.name, 0, 1,
			&eventv1.TelemetryRetryItem{Record: got.GetRecords()[0]}, 0, 8, mq.DLQReasonMaxDeliver))

		handled := make(chan struct{}, 1)
		spec := (&telemetry.Retrier{Reader: r.name, Log: a.log, Divert: divert}).Spec()
		spec.Handler = func(context.Context, *mq.Delivery) error { handled <- struct{}{}; return nil }
		consumer, err := mq.NewConsumer(a.conn, spec)
		require.NoError(t, err)
		run, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- consumer.Run(run) }()
		select {
		case <-handled:
		case <-time.After(30 * time.Second):
			t.Errorf("%s 没有收到重试消息", r.name)
		}
		cancel()
		require.NoError(t, <-done)

		at, err := a.state.ReaderPosition(ctx, r.name, 0)
		require.NoError(t, err)
		_, err = a.state.SaveReaderPosition(ctx, r.name, 0, 2, at.Revision)
		require.NoError(t, err)
	}
	api := openTelemetry(t, c, "data-api", "data", partitions)
	for _, kind := range []string{mq.StreamTelemetryRaw, mq.StreamTelemetry} {
		_, err = api.log.Bounds(ctx, kind, 0)
		require.NoError(t, err, "重放死信前核对流没有重建")
	}

	maintainer := openTelemetry(t, c, "ingest-plan-maintainer", "data", partitions)
	require.NoError(t, telemetry.NewTrimmer(maintainer.log, maintainer.state, nil).RunOnce(ctx))
	for _, name := range []string{"TELEMETRY_0", "TELEMETRY_RAW_0"} {
		s, err := c.JS.Stream(ctx, name)
		require.NoError(t, err)
		require.EqualValues(t, 2, s.CachedInfo().State.FirstSeq, "%s 已按位置裁剪", name)
	}
	// 裁剪前先由 data-writer 取得租约，缺少授权时裁剪不会开始。
	writer := openTelemetry(t, c, "data-writer", "data", partitions)
	_, err = leader.EnsureBucket(ctx, c.JS, leader.Config{Replicas: 3})
	require.NoError(t, err)
	election, err := leader.New(ctx, writer.conn.JetStream(), leader.Config{Replicas: 3}, "telemetry-trim.data", "test")
	require.NoError(t, err)
	run, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	elected := false
	require.NoError(t, election.Run(run, func(context.Context) error { elected = true; stop(); return nil }))
	require.True(t, elected, "data-writer 没有取得裁剪租约")

	// 离线补证身份只核对日志的流尾和处理器位置。
	recovery := openTelemetry(t, c, "ingest-recovery", "data", partitions)
	for _, kind := range []string{mq.StreamTelemetryRaw, mq.StreamTelemetry} {
		_, err = recovery.log.Bounds(ctx, kind, 0)
		require.NoError(t, err)
	}
	mark, err := recovery.state.SourcePosition(ctx, 0)
	require.NoError(t, err)
	require.EqualValues(t, 1, mark.Complete())
	checkTelemetryDenials(t, c)
}

func telemetryPublish(t *testing.T, c *natscluster.Cluster, user, subject string) error {
	t.Helper()
	nc, _ := account(t, c, user)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	_, err = js.Publish(t.Context(), subject, []byte("fixture"))
	return err
}

func telemetryRecord(t *testing.T, partitions int) *eventv1.TelemetryRecord {
	t.Helper()
	require.Equal(t, 1, partitions, "只有一个分区时任意设备都属于分区 0")
	now := timestamppb.Now()
	raw, err := proto.Marshal(&eventv1.DeviceEvent{
		Mid: idgen.NewString(), Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT,
		TenantId: idgen.NewString(), ProductId: idgen.NewString(), DeviceId: idgen.NewString(),
		EventTime: now, ReceiveTime: now,
		Payload: &eventv1.DeviceEvent_Event{Event: &eventv1.EventReport{EventId: "e", Level: "info"}},
	})
	require.NoError(t, err)
	return &eventv1.TelemetryRecord{Event: raw, Sequence: 1}
}

func checkTelemetryDenials(t *testing.T, c *natscluster.Cluster) {
	t.Helper()
	const kv = "$KV.iot_telemetry."
	for user, subjects := range map[string][]string{
		"connector": {
			"iot.telstd.0", kv + "switch", kv + "source.0",
			"$JS.API.STREAM.MSG.GET.TELEMETRY_RAW_0", "$JS.API.CONSUMER.CREATE.TELEMETRY_RAW_0.x",
		},
		"processor": {
			"iot.telraw.0", kv + "switch", kv + "roster", kv + "position.rule-eval.0",
			mq.TelemetryRetrySubject(telemetry.ReaderRule, 0),
			"$JS.API.STREAM.PURGE.TELEMETRY_RAW_0", "$JS.API.STREAM.PURGE.TELEMETRY_0",
			"$JS.API.CONSUMER.CREATE.TELEMETRY_0.x",
		},
		"data-writer": {
			"iot.telraw.0", "iot.telstd.0", kv + "source.0", kv + "roster", kv + "position.rule-eval.0",
			mq.TelemetryRetrySubject(telemetry.ReaderRule, 0),
			"$JS.API.STREAM.PURGE.TELEMETRY_0", "$JS.API.STREAM.PURGE.TELEMETRY_RAW_0",
			"$JS.API.STREAM.MSG.GET.TELEMETRY_RAW_0", "$JS.API.CONSUMER.CREATE.TELEMETRY_RAW_0.x",
			"$JS.API.CONSUMER.MSG.NEXT.TELEMETRY_RETRY.rule-eval-retry",
		},
		"rule-eval": {
			"iot.telstd.0", kv + "owners", kv + "position.data-writer-latest.0",
			mq.TelemetryRetrySubject(telemetry.ReaderLatest, 0), mq.TelemetryRetrySubject(telemetry.ReaderRule, 0),
			"$JS.API.STREAM.MSG.GET.TELEMETRY_RETRY",
			"$JS.API.STREAM.PURGE.TELEMETRY_0", "$JS.API.STREAM.MSG.GET.TELEMETRY_RAW_0",
			"$JS.API.CONSUMER.MSG.NEXT.TELEMETRY_RETRY.data-writer-latest-retry",
		},
		"data-api": {
			"iot.telraw.0", "iot.telstd.0", kv + "roster", kv + "switch",
			"$JS.API.CONSUMER.CREATE.TELEMETRY_0.x", "$JS.API.STREAM.PURGE.TELEMETRY_0",
			"$JS.API.STREAM.MSG.GET.TELEMETRY_0",
		},
		"ingest-plan-maintainer": {
			"iot.telstd.0", kv + "roster", kv + "position.rule-eval.0",
			"$JS.API.STREAM.MSG.GET.TELEMETRY_0", "$JS.API.STREAM.PURGE.TELEMETRY_RETRY",
			"$JS.API.STREAM.PURGE.KV_iot_telemetry",
		},
		"ingest-recovery": {
			"iot.telstd.0", kv + "source.0", "$JS.API.STREAM.MSG.GET.TELEMETRY_0",
			"$JS.API.STREAM.PURGE.TELEMETRY_0", "$JS.API.CONSUMER.CREATE.TELEMETRY_0.x",
		},
		"alarm":         {"$JS.API.STREAM.INFO.TELEMETRY_0", "$JS.API.STREAM.MSG.GET.KV_iot_telemetry"},
		"startup-check": {"$JS.API.CONSUMER.MSG.NEXT.TELEMETRY_RETRY.rule-eval-retry"},
	} {
		for _, subject := range subjects {
			t.Run(user+"/"+subject, func(t *testing.T) {
				nc, denied := account(t, c, user)
				require.NoError(t, nc.Publish(subject, []byte("{}")))
				require.NoError(t, nc.FlushTimeout(3*time.Second))
				select {
				case err := <-denied:
					require.ErrorIs(t, err, nats.ErrPermissionViolation)
					require.ErrorContains(t, err, subject)
				case <-time.After(3 * time.Second):
					t.Fatal("越权操作没有被拒绝")
				}
			})
		}
	}
}
