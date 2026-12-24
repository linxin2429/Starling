package natsinit_test

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/iotctl/internal/natsinit"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func testPlan() natsinit.Plan {
	return natsinit.Plan{
		Partitions: 2, BudgetBytes: 128 << 20,
		DomainMaxBytes: 16 << 20, AuditMaxBytes: 12 << 20,
		DLQMaxBytes: 4 << 20, TasksMaxBytes: 2 << 20, EventsMaxBytes: 8 << 20,
		UplinkMaxBytes: 4 << 20, TraceMaxBytes: 2 << 20, TimersMaxBytes: 3 << 20, ScriptRetryMaxBytes: 6 << 20,
	}
}

// newJetStream 启动进程内 NATS 并返回 JetStream 客户端。
func newJetStream(t *testing.T) jetstream.JetStream {
	t.Helper()
	return connectJetStream(t, mqtest.RunServer(t))
}

func connectJetStream(t *testing.T, url string) jetstream.JetStream {
	t.Helper()
	nc, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	return js
}

// failed 返回结果中失败的资源名。
func failed(results []natsinit.Result) []string {
	var names []string
	for _, r := range results {
		if r.Err != nil {
			names = append(names, r.Name)
		}
	}
	return names
}

func TestStreamsAndBucket(t *testing.T) {
	t.Parallel()
	streams := natsinit.Streams(3, testPlan())
	require.Len(t, streams, 12)
	assert.Equal(t, []string{mq.StreamDomain, mq.StreamAudit, mq.StreamDLQ},
		[]string{streams[0].Name, streams[1].Name, streams[2].Name})
	assert.Equal(t, mq.DomainStream(mq.StreamOptions{Replicas: 3, MaxBytes: 16 << 20}), streams[0])
	assert.Equal(t, mq.AuditStream(mq.StreamOptions{Replicas: 3, MaxBytes: 12 << 20}), streams[1])
	assert.Equal(t, mq.DLQStream(mq.StreamOptions{Replicas: 3, MaxBytes: 4 << 20}), streams[2])
	assert.Equal(t, mq.TasksStream(mq.StreamOptions{Replicas: 3, MaxBytes: 2 << 20}), streams[3])
	assert.Equal(t, mq.TimerStream(mq.StreamOptions{Replicas: 3, MaxBytes: 3 << 20}), streams[4])
	assert.Equal(t, mq.ScriptRetryStream(mq.StreamOptions{Replicas: 3, MaxBytes: 6 << 20}), streams[5])
	for p := range testPlan().Partitions {
		assert.Equal(t, mq.UplinkStream(p, mq.StreamOptions{Replicas: 3, MaxBytes: 4 << 20}), streams[6+3*p])
		assert.Equal(t, mq.TraceStream(p, mq.StreamOptions{Replicas: 3, MaxBytes: 2 << 20}), streams[8+3*p])
		assert.Equal(t, mq.EventsStream(p, mq.StreamOptions{Replicas: 3, MaxBytes: 8 << 20}), streams[7+3*p])
	}
	b := natsinit.Bucket(3)
	assert.Equal(t, leader.Config{Bucket: leader.DefaultBucket, TTL: leader.DefaultTTL, Replicas: 3}, b)
}

func TestValidateReplicas(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		replicas int
		ok       bool
	}{{0, false}, {1, true}, {3, true}, {5, true}, {6, false}, {-1, false}} {
		err := natsinit.ValidateReplicas(tt.replicas)
		assert.Equal(t, tt.ok, err == nil, "replicas=%d", tt.replicas)
	}
	_, err := natsinit.Init(t.Context(), nil, 0, testPlan())
	require.Error(t, err, "副本数非法时不访问 NATS")
}

func TestInitAndStatus(t *testing.T) {
	t.Parallel()
	js := newJetStream(t)
	ctx := t.Context()

	results, err := natsinit.Status(ctx, js, testPlan())
	require.Error(t, err, "尚未初始化")
	assert.Equal(t, []string{
		mq.StreamDomain, mq.StreamAudit, mq.StreamDLQ, mq.StreamTasks,
		mq.StreamTimers, mq.StreamScriptRetry, "UPLINK_0", "EVENTS_0", "TRACE_0",
		"UPLINK_1", "EVENTS_1", "TRACE_1", leader.DefaultBucket,
	}, failed(results))

	for range 2 { // 幂等
		results, err = natsinit.Init(ctx, js, 1, testPlan())
		require.NoError(t, err)
		require.Len(t, results, 13)
		assert.Empty(t, failed(results))
		assert.Equal(t, natsinit.KindKV, results[12].Kind)
	}
	results, err = natsinit.Status(ctx, js, testPlan())
	require.NoError(t, err)
	assert.Empty(t, failed(results))

	// 与服务启动校验（mq.VerifyStreams，标准副本数之外的默认参数）一致；bucket 可直接用于选主。
	require.NoError(t, mq.VerifyStreams(ctx, js, mq.DomainStream(mq.StreamOptions{}),
		mq.AuditStream(mq.StreamOptions{}), mq.DLQStream(mq.StreamOptions{})))
	_, err = leader.New(ctx, js, leader.Config{}, "outbox.iam", "iam-0")
	require.NoError(t, err)
}

func TestInitRepairsAndRejects(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// prepare 预置与标准定义不一致的资源。
		prepare    func(t *testing.T, js jetstream.JetStream)
		initFailed []string
		// statusOK 表示 init 之后 status 是否全部通过。
		statusOK bool
	}{
		{
			name: "可更新的参数被纠正为标准值",
			prepare: func(t *testing.T, js jetstream.JetStream) {
				t.Helper()
				cfg := mq.DomainStream(mq.StreamOptions{})
				cfg.MaxAge = time.Hour
				_, err := js.CreateStream(t.Context(), cfg)
				require.NoError(t, err)
			},
			statusOK: true,
		},
		{
			name: "保留策略不可更新时报错",
			prepare: func(t *testing.T, js jetstream.JetStream) {
				t.Helper()
				cfg := mq.AuditStream(mq.StreamOptions{})
				cfg.Retention = jetstream.LimitsPolicy
				_, err := js.CreateStream(t.Context(), cfg)
				require.NoError(t, err)
			},
			initFailed: []string{mq.StreamAudit},
		},
		{
			name: "已有 bucket 的 TTL 不一致时报错且不修改",
			prepare: func(t *testing.T, js jetstream.JetStream) {
				t.Helper()
				_, err := leader.EnsureBucket(t.Context(), js, leader.Config{TTL: 2 * leader.DefaultTTL})
				require.NoError(t, err)
			},
			initFailed: []string{leader.DefaultBucket},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			js := newJetStream(t)
			tt.prepare(t, js)
			results, err := natsinit.Init(t.Context(), js, 1, testPlan())
			assert.Equal(t, tt.initFailed, failed(results))
			assert.Equal(t, len(tt.initFailed) == 0, err == nil, "汇总错误与结果一致：%v", err)
			_, err = natsinit.Status(t.Context(), js, testPlan())
			assert.Equal(t, tt.statusOK, err == nil, "status：%v", err)
		})
	}
}

func TestStreamBudgetBoundary(t *testing.T) {
	t.Parallel()
	plan := testPlan()
	// 六个独立流共 43 MiB，两个分区各计入 UPLINK、EVENTS 和 TRACE 共 14 MiB。
	plan.BudgetBytes = (43 + 2*14) << 20
	require.NoError(t, plan.Validate())
	plan.BudgetBytes--
	require.Error(t, plan.Validate())
}

func TestEventsCapacityAndPartitions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	for _, mutate := range []func(*natsinit.Plan){
		func(p *natsinit.Plan) { p.Partitions = 0 },
		func(p *natsinit.Plan) { p.Partitions = 1025 },
		func(p *natsinit.Plan) { p.BudgetBytes = 0 },
		func(p *natsinit.Plan) { p.BudgetBytes = 1 << 20 },
		func(p *natsinit.Plan) { p.DomainMaxBytes = -1 },
		func(p *natsinit.Plan) { p.AuditMaxBytes = -1 },
		func(p *natsinit.Plan) { p.DLQMaxBytes = 0 },
		func(p *natsinit.Plan) { p.TasksMaxBytes = 0 },
		func(p *natsinit.Plan) { p.EventsMaxBytes = 0 },
		func(p *natsinit.Plan) { p.UplinkMaxBytes = 0 },
		func(p *natsinit.Plan) { p.TraceMaxBytes = -1 },
		func(p *natsinit.Plan) { p.TimersMaxBytes = 0 },
		func(p *natsinit.Plan) { p.ScriptRetryMaxBytes = 0 },
		func(p *natsinit.Plan) { p.TraceMaxBytes = 1 << 62 },
		func(p *natsinit.Plan) { p.EventsMaxBytes = 1 << 62 },
	} {
		bad := testPlan()
		mutate(&bad)
		_, err := natsinit.Init(ctx, nil, 1, bad)
		require.Error(t, err)
		_, err = natsinit.Status(ctx, nil, bad)
		require.Error(t, err)
	}
	js := newJetStream(t)
	_, err := natsinit.Init(ctx, js, 1, testPlan())
	require.NoError(t, err)
	want := testPlan()
	want.EventsMaxBytes *= 2
	want.Partitions++
	results, err := natsinit.Status(ctx, js, want)
	require.ErrorIs(t, err, mq.ErrStreamMismatch)
	assert.Equal(t, []string{"EVENTS_0", "EVENTS_1", "UPLINK_2", "EVENTS_2", "TRACE_2"}, failed(results))
	_, err = natsinit.Status(ctx, js, testPlan())
	require.NoError(t, err, "status 不改变现有容量")
	_, err = natsinit.Init(ctx, js, 1, want)
	require.NoError(t, err)
	_, err = natsinit.Status(ctx, js, want)
	require.NoError(t, err)
}

func TestStreamCapacityMigration(t *testing.T) {
	t.Parallel()
	testStreamCapacityMigration(t, newJetStream(t))
}

// testStreamCapacityMigration 覆盖旧版未限容流、已定制容量的流和未建流混合存在的部署。
func testStreamCapacityMigration(t *testing.T, js jetstream.JetStream) {
	t.Helper()
	ctx := t.Context()
	plan := testPlan()
	large := plan.EventsMaxBytes * 2
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.DomainStream(mq.StreamOptions{}),
		mq.DLQStream(mq.StreamOptions{}), mq.EventsStream(1, mq.StreamOptions{MaxBytes: large})))
	// DLQ 是 DiscardOld，直接缩容会淘汰原消息。最后一个 EVENTS 分区为空，也不能下调已配上限。
	body := make([]byte, 4<<10)
	ack, err := js.Publish(ctx, "dlq.device.device-status", body)
	require.NoError(t, err)
	plan.DLQMaxBytes = 1024
	results, err := natsinit.Init(ctx, js, 1, plan)
	require.ErrorIs(t, err, mq.ErrStreamMismatch)
	require.ErrorContains(t, err, "预检失败")
	require.ErrorContains(t, err, "已用")
	require.ErrorContains(t, err, "不能下调")
	assert.Equal(t, []string{mq.StreamDLQ, "EVENTS_1"}, failed(results))
	_, err = js.Stream(ctx, mq.StreamAudit)
	require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	_, err = js.KeyValue(ctx, leader.DefaultBucket)
	require.ErrorIs(t, err, jetstream.ErrBucketNotFound)

	domain, err := js.Stream(ctx, mq.StreamDomain)
	require.NoError(t, err)
	assert.Equal(t, int64(-1), domain.CachedInfo().Config.MaxBytes)
	dlq, err := js.Stream(ctx, mq.StreamDLQ)
	require.NoError(t, err)
	assert.Equal(t, int64(-1), dlq.CachedInfo().Config.MaxBytes)
	assert.Equal(t, uint64(1), dlq.CachedInfo().State.Msgs)

	// 显式保留更大的既有容量，并修正超占用目标。两次初始化都保留原消息。
	plan.EventsMaxBytes = large
	plan.DLQMaxBytes = testPlan().DLQMaxBytes
	for range 2 {
		_, err = natsinit.Init(ctx, js, 1, plan)
		require.NoError(t, err)
		_, err = natsinit.Status(ctx, js, plan)
		require.NoError(t, err)
		raw, getErr := dlq.GetMsg(ctx, ack.Sequence)
		require.NoError(t, getErr)
		assert.Equal(t, body, raw.Data)
	}
	// 仅部署工具校验容量漂移，服务启动只比较约定的关键参数。
	require.NoError(t, mq.VerifyStreams(ctx, js, mq.DomainStream(mq.StreamOptions{}),
		mq.DLQStream(mq.StreamOptions{}), mq.AuditStream(mq.StreamOptions{}),
		mq.TasksStream(mq.StreamOptions{}), mq.EventsStream(1, mq.StreamOptions{})))
	plan.DomainMaxBytes++
	plan.AuditMaxBytes++
	plan.DLQMaxBytes++
	plan.TasksMaxBytes++
	results, err = natsinit.Status(ctx, js, plan)
	require.ErrorIs(t, err, mq.ErrStreamMismatch)
	assert.Equal(t, []string{mq.StreamDomain, mq.StreamAudit, mq.StreamDLQ, mq.StreamTasks}, failed(results))
	_, err = natsinit.Init(ctx, js, 1, plan)
	require.NoError(t, err)
	_, err = natsinit.Status(ctx, js, plan)
	require.NoError(t, err)
}
