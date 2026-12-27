package pipeline

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
)

func inputMessage() *nats.Msg {
	return &nats.Msg{
		Subject: "iot.evt.0.status.tenant.product", Data: []byte{0x0, 0x1, 0x2},
		Header: nats.Header{
			mq.HeaderID: {"mid"}, mq.HeaderTenant: {"tenant"}, mq.HeaderMsgID: {"mid"}, mq.HeaderType: {"status"},
		},
	}
}

func TestReplaySubjects(t *testing.T) {
	for _, tc := range []struct {
		subject, pattern string
		matches          bool
	}{
		{"iot.up.0", "iot.up.*", true},
		{"iot.up.0", "iot.up.0", true},
		{"iot.up.0.sim", "iot.up.*", false},
		{"iot.up.0", "iot.up.>", true},
		{"iot.up.0", "", true},
		{"iot.up.0", "iot.up.0.>", false},
		{"timer.processor.fire", "timer.command.>", false},
		{"timer.processor.fire", "timer.processor.>", true},
		{"iot.evt.0.prop.t.p", "iot.evt.*.prop.>", true},
		{"iot.evt.0.cmd.t.p", "iot.evt.*.prop.>", false},
	} {
		require.Equal(t, tc.matches, matches(tc.subject, tc.pattern))
	}
	require.Equal(t, "dlq.>", dlqFilter(outage, ""))
	require.Equal(t, "dlq.processor.>", dlqFilter(scriptSlow, ""))
	require.Equal(t, "dlq.processor.processor-timer", dlqFilter(debounce, "valkey"))
	require.Equal(t, "dlq.device.device-status", dlqFilter(reconnect, ""))
	require.Empty(t, dlqFilter(debounce, "processor"))
}

func TestSamplerDoesNotReinject(t *testing.T) {
	now := time.Unix(1000, 0)
	clk := clock.NewFake(now)
	ch := make(chan duplicate, 2)
	var dropped atomic.Bool
	consume := sampler(ch, clk, now.Add(time.Minute), &dropped)
	msg := inputMessage()
	for range 200 {
		consume(msg)
	}
	require.Len(t, ch, 2)
	require.False(t, dropped.Load())
	dup := <-ch
	require.Equal(t, now.Add(30*time.Second), dup.at)
	require.Equal(t, msg.Subject, dup.msg.Subject)
	require.Equal(t, msg.Data, dup.msg.Data)
	require.Equal(t, "mid-dup", dup.msg.Header.Get(mq.HeaderMsgID))
	require.Equal(t, "mid", msg.Header.Get(mq.HeaderMsgID))
	for range 100 {
		consume(dup.msg)
	}
	msg.Header.Set(mq.HeaderReplay, "1")
	for range 100 {
		consume(msg)
	}
	require.Len(t, ch, 1)
	msg.Header.Del(mq.HeaderReplay)
	msg.Subject = "timer.processor.fire"
	consume(msg)
	require.Len(t, ch, 2)
	msg.Subject = "timer.command.fire"
	consume(msg)
	require.True(t, dropped.Load())
	clk.Advance(2 * time.Minute)
	<-ch
	consume(inputMessage())
	require.Len(t, ch, 1)
}

func TestReplayMatrix(t *testing.T) {
	require.Empty(t, replaySubjects(mq.StreamDLQ))
	for _, tc := range []struct {
		stream string
		size   int
	}{
		{"EVENTS_7", 7}, {"UPLINK_0", 1}, {mq.StreamTimers, 2},
	} {
		require.Len(t, replaySubjects(tc.stream), tc.size)
	}
	const name = "EVENTS_7"
	expected := replaySubjects(name)
	cfg := jetstream.ConsumerConfig{
		Durable: "command-status", AckPolicy: jetstream.AckExplicitPolicy,
		FilterSubject: mq.EventTypeFilter(mq.EventTypeStatus),
	}
	require.NoError(t, inspectTarget(name, cfg, expected))
	cfg.FilterSubject = mq.EventTypeFilter(mq.EventTypeCmd)
	require.ErrorIs(t, inspectTarget(name, cfg, expected), errInvalid)
	cfg.FilterSubject = ""
	cfg.FilterSubjects = []string{
		mq.EventTypeFilter(mq.EventTypeStatus), mq.EventTypeFilter(mq.EventTypeProp),
		mq.EventTypeFilter(mq.EventTypeEvent),
	}
	cfg.Durable = "data-writer-tdengine"
	require.NoError(t, inspectTarget(name, cfg, expected))
	cfg.AckPolicy = jetstream.AckNonePolicy
	require.ErrorIs(t, inspectTarget(name, cfg, expected), errInvalid)
	cfg.Durable = "unknown"
	require.ErrorIs(t, inspectTarget(name, cfg, expected), errInvalid)
	_, err := (bus{}).replayTargets(t.Context(), []*durable{{name: "command-status"}}, false)
	require.ErrorIs(t, err, errInvalid)
}

func TestReplayIdentity(t *testing.T) {
	s := source{stream: "EVENTS_0", seq: 1, msg: inputMessage()}
	for _, tc := range []struct {
		name   string
		change func(*nats.Msg)
	}{
		{"payload", func(m *nats.Msg) { m.Data[0]++ }},
		{"subject", func(m *nats.Msg) { m.Subject += ".sim" }},
		{"ce-id", func(m *nats.Msg) { m.Header.Set(mq.HeaderID, "another") }},
		{"tenant", func(m *nats.Msg) { m.Header.Add(mq.HeaderTenant, "another") }},
		{"source", func(m *nats.Msg) { m.Header.Set(mq.HeaderSource, "/iot/another") }},
		{"type", func(m *nats.Msg) { m.Header.Set(mq.HeaderType, "another") }},
		{"replay", func(m *nats.Msg) { m.Header.Del(mq.HeaderReplay) }},
		{"msgid", func(m *nats.Msg) { m.Header.Set(mq.HeaderMsgID, "mid-dup") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := inputMessage()
			m.Header.Set(mq.HeaderReplay, "1")
			m.Header.Set(mq.HeaderMsgID, "mid-r1")
			require.NoError(t, s.verify(m, "command-status"))
			tc.change(m)
			require.ErrorIs(t, s.verify(m, "command-status"), errFailed)
		})
	}
}

func TestDeadLetterHeadersAndBounds(t *testing.T) {
	targets := []*durable{
		{name: "device-status", filters: map[string][]string{"EVENTS_0": {"iot.evt.*.status.>"}}},
		{name: "data-writer-tdengine", filters: map[string][]string{"EVENTS_0": {"iot.evt.*.status.>", "iot.evt.*.prop.>"}}},
	}
	m := inputMessage()
	for i := range uint64(250) {
		retain(m, &jetstream.PubAck{Stream: "EVENTS_0", Sequence: i + 1}, targets)
	}
	require.Len(t, targets[0].candidates, 100)
	require.Len(t, targets[1].candidates, 100)
	require.Equal(t, uint64(2), targets[1].candidates[0].seq)
	retain(m, &jetstream.PubAck{Stream: "EVENTS_7", Sequence: 999}, targets)
	floors, err := (bus{}).replayTargets(t.Context(), targets, false)
	require.NoError(t, err)
	require.ElementsMatch(t, []floor{
		{"EVENTS_0", "device-status", 250},
		{"EVENTS_0", "data-writer-tdengine", 250},
	}, floors, "样本上限不能截断需确认的投递，也不能混用其他分区的序号")

	at := time.Unix(123, 0).UTC()
	dead := targets[0].candidates[0].deadLetter("device-status", at)
	require.Equal(t, "dlq.device.device-status", dead.Subject)
	require.Equal(t, m.Data, dead.Data)
	for name, value := range map[string]string{
		mq.HeaderID: "mid", mq.HeaderMsgID: "dlq-EVENTS_0-1-device-status",
		mq.HeaderDLQStream: "EVENTS_0", mq.HeaderDLQSubject: m.Subject, mq.HeaderDLQSequence: "1",
		mq.HeaderDLQConsumer: "device-status", mq.HeaderDLQDelivered: "1",
		mq.HeaderDLQReason: "permanent:LOAD_TEST", mq.HeaderDLQTime: at.Format(mq.TimeLayout),
	} {
		require.Equal(t, value, dead.Header.Get(name), name)
	}
	require.Empty(t, m.Header.Get(mq.HeaderDLQSubject))
}

func TestR3Readiness(t *testing.T) {
	info := &jetstream.StreamInfo{Config: jetstream.StreamConfig{Replicas: 3}}
	require.False(t, ready(info))
	info.Cluster = &jetstream.ClusterInfo{Leader: "nats", Replicas: []*jetstream.PeerInfo{{Current: true}, {Current: true}}}
	require.True(t, ready(info))
	info.Cluster.Replicas[1].Offline = true
	require.False(t, ready(info))
	info.Cluster.Replicas[1].Offline = false
	info.Config.Replicas = 1
	require.False(t, ready(info))
}
