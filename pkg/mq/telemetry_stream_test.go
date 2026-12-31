package mq

import (
	"context"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

func TestTelemetryStreams(t *testing.T) {
	t.Parallel()
	small := StreamOptions{Replicas: 3, MaxBytes: 1 << 20}
	cfgs := TelemetryStreams(2, StreamOptions{Replicas: 3, MaxBytes: 1 << 30}, small, small, small)
	require.Len(t, cfgs, 2*2+2)
	byName := map[string]jetstream.StreamConfig{}
	for _, c := range cfgs {
		byName[c.Name] = c
		// 未读的数据不能因过期或写满而悄悄消失，满时由背压传回设备。
		require.Zero(t, c.MaxAge, c.Name)
		require.Equal(t, jetstream.DiscardNew, c.Discard, c.Name)
		// 名单与位置若由落后的副本应答，会裁掉新读者还没读的数据。
		require.False(t, c.AllowDirect, c.Name)
		require.Equal(t, 3, c.Replicas, c.Name)
	}
	require.EqualValues(t, 1<<30, byName["TELEMETRY_RAW_1"].MaxBytes)
	require.EqualValues(t, 1<<20, byName["TELEMETRY_1"].MaxBytes)
	require.Equal(t, []string{"iot.telraw.1"}, byName["TELEMETRY_RAW_1"].Subjects)
	require.Equal(t, []string{"iot.telstd.1"}, byName["TELEMETRY_1"].Subjects)
	require.Equal(t, jetstream.WorkQueuePolicy, byName[StreamTelemetryRetry].Retention)
	require.Equal(t, []string{"$KV.iot_telemetry.>"}, byName[StreamTelemetryState].Subjects)
	require.True(t, byName[StreamTelemetryState].DenyDelete)
	require.EqualValues(t, 1, byName[StreamTelemetryState].MaxMsgsPerSubject)
}

func TestParseTelemetryStream(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]struct {
		kind      string
		partition int
	}{
		"TELEMETRY_RAW_0": {StreamTelemetryRaw, 0}, "TELEMETRY_RAW_511": {StreamTelemetryRaw, 511},
		"TELEMETRY_0": {StreamTelemetry, 0}, "TELEMETRY_17": {StreamTelemetry, 17},
	} {
		kind, p, ok := ParseTelemetryStream(name)
		require.True(t, ok, name)
		require.Equal(t, want.kind, kind, name)
		require.Equal(t, want.partition, p, name)
	}
	for _, name := range []string{
		"", "EVENTS_0", "TELEMETRY", "TELEMETRY_", "TELEMETRY_RAW", "TELEMETRY_RAW_", "TELEMETRY_RETRY",
		"TELEMETRY_512", "TELEMETRY_-1", "TELEMETRY_01", "TELEMETRY_RAW_+1", "XTELEMETRY_1",
	} {
		_, _, ok := ParseTelemetryStream(name)
		require.False(t, ok, name)
	}
}

func TestCheckTelemetryPartitions(t *testing.T) {
	t.Parallel()
	for n, ok := range map[int]bool{0: false, 1: true, 512: true, 513: false} {
		require.Equal(t, ok, CheckTelemetryPartitions(n) == nil, n)
	}
}

func TestTelemetrySubjects(t *testing.T) {
	t.Parallel()
	require.Equal(t, "iot.telretry.rule-eval.3", TelemetryRetrySubject("rule-eval", 3))
	require.Equal(t, "iot.telretry.rule-eval.*", TelemetryRetryFilter("rule-eval"))
	for subject, family := range map[string]string{
		TelemetryRawSubject(1): StreamTelemetryRaw, TelemetrySubject(1): StreamTelemetry,
		TelemetryRetrySubject("rule-eval", 1): StreamTelemetryRetry,
	} {
		require.Equal(t, family, deliveryFamily(subject))
	}
}

// 不限次数的消费者不能把消息判为用尽，否则最后一次投递时退出会留下没有人关闭的未决。
// 它只能显式声明，MaxDeliver 误填负数仍然报错。
func TestUnlimitedDeliver(t *testing.T) {
	t.Parallel()
	spec := ConsumerSpec{
		Service: "svc", Durable: "job", Streams: []string{StreamTasks},
		Handler: func(context.Context, *Delivery) error { return nil },
	}
	limited := spec.withDefaults()
	require.NoError(t, limited.validate())
	require.False(t, limited.exhausted(DefaultMaxDeliver-1))
	require.True(t, limited.exhausted(DefaultMaxDeliver))

	spec.Unlimited = true
	unlimited := spec.withDefaults()
	require.NoError(t, unlimited.validate())
	require.Equal(t, -1, unlimited.MaxDeliver, "服务端以 -1 表示不限次数")
	require.False(t, unlimited.exhausted(1<<40))

	spec.MaxDeliver = 3
	require.ErrorContains(t, spec.withDefaults().validate(), "Unlimited")
}
