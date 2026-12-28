package mq

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStandardStreams(t *testing.T) {
	t.Parallel()
	cfgs := StandardStreams(2, StreamOptions{Replicas: 3, MaxBytes: 1 << 30})
	byName := map[string]jetstream.StreamConfig{}
	for _, c := range cfgs {
		byName[c.Name] = c
		assert.Equal(t, 3, c.Replicas)
		assert.Equal(t, jetstream.FileStorage, c.Storage)
		assert.Equal(t, int64(1<<30), c.MaxBytes)
	}
	require.Len(t, cfgs, 3*2+10)
	tests := []struct {
		name      string
		subjects  []string
		retention jetstream.RetentionPolicy
		discard   jetstream.DiscardPolicy
		maxAge    time.Duration
		dup       time.Duration
	}{
		{
			"UPLINK_1",
			[]string{"iot.up.1", "iot.up.1.sim"},
			jetstream.WorkQueuePolicy, jetstream.DiscardNew,
			24 * time.Hour, 2 * time.Minute,
		},
		{
			"SCRIPT_RETRY",
			[]string{"iot.scriptretry.>"},
			jetstream.WorkQueuePolicy, jetstream.DiscardNew,
			24 * time.Hour, 2 * time.Minute,
		},
		{"TIMERS", []string{"timer.>"}, jetstream.WorkQueuePolicy, jetstream.DiscardNew, 7 * day, 10 * time.Minute},
		{"EVENTS_0", []string{"iot.evt.0.>"}, jetstream.InterestPolicy, jetstream.DiscardNew, 24 * time.Hour, 2 * time.Minute},
		{"TRACE_1", []string{"iot.trace.1"}, jetstream.WorkQueuePolicy, jetstream.DiscardOld, 24 * time.Hour, 2 * time.Minute},
		{"DOMAIN", []string{"dom.>"}, jetstream.LimitsPolicy, jetstream.DiscardOld, 7 * 24 * time.Hour, 10 * time.Minute},
		{"TASKS", []string{"task.>"}, jetstream.WorkQueuePolicy, jetstream.DiscardNew, 7 * 24 * time.Hour, 10 * time.Minute},
		{"NOTIFY", []string{"notify.>"}, jetstream.WorkQueuePolicy, jetstream.DiscardNew, 24 * time.Hour, 10 * time.Minute},
		{"AUDIT", []string{"audit.>"}, jetstream.WorkQueuePolicy, jetstream.DiscardNew, 7 * 24 * time.Hour, 10 * time.Minute},
		{StreamRuleExec, []string{"rule.exec.*"}, jetstream.WorkQueuePolicy, jetstream.DiscardNew, day, internalDuplicates},
		{StreamIngestReceipts, []string{"ingest.receipt.*"}, jetstream.WorkQueuePolicy, jetstream.DiscardNew, day, internalDuplicates},
		{"SUB", []string{"sub.>"}, jetstream.LimitsPolicy, jetstream.DiscardOld, DefaultSubMaxAge, 2 * time.Minute},
		{"DLQ", []string{"dlq.>"}, jetstream.LimitsPolicy, jetstream.DiscardOld, 14 * 24 * time.Hour, 2 * time.Minute},
	}
	for _, tt := range tests {
		c, ok := byName[tt.name]
		require.True(t, ok, tt.name)
		assert.Equal(t, tt.subjects, c.Subjects, tt.name)
		assert.Equal(t, tt.retention, c.Retention, tt.name)
		assert.Equal(t, tt.discard, c.Discard, tt.name)
		assert.Equal(t, tt.maxAge, c.MaxAge, tt.name)
		assert.Equal(t, tt.dup, c.Duplicates, tt.name)
	}
	assert.NotContains(t, byName, "SINK_default")
	assert.Equal(t, int64(1_000_000), byName[StreamSub].MaxMsgsPerSubject)
	sink := SinkStream("default", []uuid.UUID{tenantA}, 0, StreamOptions{})
	assert.True(t, sink.DiscardNewPerSubject)
	assert.Equal(t, int64(DefaultSinkMaxMsgsPerSubject), sink.MaxMsgsPerSubject)

	grp := SinkStream("big", []uuid.UUID{tenantA}, 10, StreamOptions{MaxAge: time.Hour})
	assert.Equal(t, []string{"sink." + tenantHex + ".>"}, grp.Subjects)
	assert.Equal(t, int64(10), grp.MaxMsgsPerSubject)
	assert.Equal(t, time.Hour, grp.MaxAge)
	assert.Equal(t, 1, grp.Replicas)
	assert.Equal(t, int64(-1), grp.MaxBytes)

	assert.Equal(t, []string{"UPLINK_0"}, UplinkStreamNames(0))
	assert.Equal(t, []string{"EVENTS_0", "EVENTS_1"}, EventsStreamNames(2))
	assert.Equal(t, []string{"TRACE_0", "TRACE_1", "TRACE_2"}, TraceStreamNames(3))
	assert.Len(t, StandardStreams(0, StreamOptions{}), 3+10)
}

func TestEnsureAndVerifyStreams(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	ctx := t.Context()
	cfgs := StandardStreams(2, StreamOptions{})
	require.ErrorIs(t, VerifyStreams(ctx, env.conn.js, cfgs...), ErrStreamMismatch, "stream 尚未创建")

	require.NoError(t, EnsureStreams(ctx, env.conn.js, cfgs...))
	require.NoError(t, EnsureStreams(ctx, env.conn.js, cfgs...), "重复执行必须幂等")
	require.NoError(t, VerifyStreams(ctx, env.conn.js, cfgs...))

	mutations := []func(*jetstream.StreamConfig){
		func(c *jetstream.StreamConfig) { c.Subjects = []string{"dom.x.>"} },
		func(c *jetstream.StreamConfig) { c.Retention = jetstream.WorkQueuePolicy },
		func(c *jetstream.StreamConfig) { c.Discard = jetstream.DiscardNew },
		func(c *jetstream.StreamConfig) { c.Storage = jetstream.MemoryStorage },
		func(c *jetstream.StreamConfig) { c.MaxAge = time.Hour },
		func(c *jetstream.StreamConfig) { c.Duplicates = time.Minute },
	}
	for i, mut := range mutations {
		want := DomainStream(StreamOptions{})
		mut(&want)
		require.ErrorIs(t, VerifyStreams(ctx, env.conn.js, want), ErrStreamMismatch, "变更 %d", i)
	}

	// 不可更新的参数（保留策略）导致 EnsureStreams 失败并汇总报告。
	bad := DomainStream(StreamOptions{})
	bad.Retention = jetstream.WorkQueuePolicy
	require.ErrorContains(t, EnsureStreams(ctx, env.conn.js, bad), "DOMAIN")
}

func TestCheckStreamUpdate(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	ctx := t.Context()
	js := env.conn.js
	current := DomainStream(StreamOptions{MaxAge: 14 * day})
	want := DomainStream(StreamOptions{MaxBytes: 4 << 20})
	require.NoError(t, CheckStreamUpdate(ctx, js, want), "尚未创建")
	require.NoError(t, EnsureStreams(ctx, js, current))
	require.NoError(t, CheckStreamUpdate(ctx, js, want), "空流可修复保留时长")
	_, err := js.Publish(ctx, "dom.test.event", make([]byte, 2048))
	require.NoError(t, err)
	require.ErrorContains(t, EnsureStreams(ctx, js, want), "MaxAge")
	want.MaxAge = current.MaxAge
	require.NoError(t, CheckStreamUpdate(ctx, js, want))
	want.MaxBytes = 1024
	require.ErrorContains(t, EnsureStreams(ctx, js, want), "已用")
	want.MaxBytes = 4 << 20
	require.NoError(t, EnsureStreams(ctx, js, want))
	require.ErrorContains(t, EnsureStreams(ctx, js, current), "不能移除")
	want.MaxBytes--
	require.ErrorContains(t, EnsureStreams(ctx, js, want), "不能下调")
	want.Storage = jetstream.MemoryStorage
	require.ErrorContains(t, CheckStreamUpdate(ctx, js, want), "不兼容")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, CheckStreamUpdate(canceled, js, want), context.Canceled)
}

func TestUplinkSimulationUpgrade(t *testing.T) {
	t.Parallel()
	js := newEnv(t).conn.js
	ctx := t.Context()
	want := UplinkStream(0, StreamOptions{})
	old := want
	old.Subjects = []string{UplinkSubject(0)}
	require.NoError(t, EnsureStreams(ctx, js, old))
	_, err := js.Publish(ctx, UplinkSubject(0), []byte("before"))
	require.NoError(t, err)
	require.ErrorIs(t, VerifyStreams(ctx, js, want), ErrStreamMismatch)
	require.NoError(t, EnsureStreams(ctx, js, want))
	require.NoError(t, VerifyStreams(ctx, js, want))
	_, err = js.Publish(ctx, UplinkSimSubject(0), []byte("debug"))
	require.NoError(t, err)
	msgs := streamMsgs(t, js, want.Name)
	require.Len(t, msgs, 2)
	assert.Equal(t, []byte("before"), msgs[0].Data)
	assert.Equal(t, []byte("debug"), msgs[1].Data)
}
