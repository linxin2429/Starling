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

func testEvents() natsinit.Events {
	return natsinit.Events{Partitions: 2, MaxBytes: 8 << 20}
}

// newJetStream 启动进程内 NATS 并返回 JetStream 客户端。
func newJetStream(t *testing.T) jetstream.JetStream {
	t.Helper()
	nc, err := nats.Connect(mqtest.RunServer(t))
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
	streams := natsinit.Streams(3, testEvents())
	require.Len(t, streams, 6)
	assert.Equal(t, []string{mq.StreamDomain, mq.StreamAudit, mq.StreamDLQ},
		[]string{streams[0].Name, streams[1].Name, streams[2].Name})
	want := mq.AuditStream(mq.StreamOptions{Replicas: 3})
	assert.Equal(t, want, streams[1], "定义取自 pkg/mq，只调整副本数")
	assert.Equal(t, mq.TasksStream(mq.StreamOptions{Replicas: 3}), streams[3])
	for p := range testEvents().Partitions {
		assert.Equal(t, mq.EventsStream(p, mq.StreamOptions{Replicas: 3, MaxBytes: 8 << 20}), streams[4+p])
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
	_, err := natsinit.Init(t.Context(), nil, 0, testEvents())
	require.Error(t, err, "副本数非法时不访问 NATS")
}

func TestInitAndStatus(t *testing.T) {
	t.Parallel()
	js := newJetStream(t)
	ctx := t.Context()

	results, err := natsinit.Status(ctx, js, testEvents())
	require.Error(t, err, "尚未初始化")
	assert.Equal(t, []string{
		mq.StreamDomain, mq.StreamAudit, mq.StreamDLQ, mq.StreamTasks,
		"EVENTS_0", "EVENTS_1", leader.DefaultBucket,
	}, failed(results))

	for range 2 { // 幂等
		results, err = natsinit.Init(ctx, js, 1, testEvents())
		require.NoError(t, err)
		require.Len(t, results, 7)
		assert.Empty(t, failed(results))
		assert.Equal(t, natsinit.KindKV, results[6].Kind)
	}
	results, err = natsinit.Status(ctx, js, testEvents())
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
			results, err := natsinit.Init(t.Context(), js, 1, testEvents())
			assert.Equal(t, tt.initFailed, failed(results))
			assert.Equal(t, len(tt.initFailed) == 0, err == nil, "汇总错误与结果一致：%v", err)
			_, err = natsinit.Status(t.Context(), js, testEvents())
			assert.Equal(t, tt.statusOK, err == nil, "status：%v", err)
		})
	}
}

func TestEventsCapacityAndPartitions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	for _, bad := range []natsinit.Events{
		{Partitions: 0, MaxBytes: 1}, {Partitions: 1025, MaxBytes: 1}, {Partitions: 1, MaxBytes: 0},
	} {
		_, err := natsinit.Init(ctx, nil, 1, bad)
		require.Error(t, err)
		_, err = natsinit.Status(ctx, nil, bad)
		require.Error(t, err)
	}
	js := newJetStream(t)
	_, err := natsinit.Init(ctx, js, 1, testEvents())
	require.NoError(t, err)
	want := testEvents()
	want.MaxBytes *= 2
	want.Partitions++
	results, err := natsinit.Status(ctx, js, want)
	require.ErrorIs(t, err, mq.ErrStreamMismatch)
	assert.Equal(t, []string{"EVENTS_0", "EVENTS_1", "EVENTS_2"}, failed(results))
	_, err = natsinit.Status(ctx, js, testEvents())
	require.NoError(t, err, "status 不改变现有容量")
	_, err = natsinit.Init(ctx, js, 1, want)
	require.NoError(t, err)
	_, err = natsinit.Status(ctx, js, want)
	require.NoError(t, err)
}
