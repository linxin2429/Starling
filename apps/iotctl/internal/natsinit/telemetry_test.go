package natsinit_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/iotctl/internal/natsinit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func telemetryPlan(t *testing.T) natsinit.Plan {
	t.Helper()
	p := activationPlan(t)
	p.Telemetry = natsinit.DefaultTelemetryPlan()
	p.Telemetry.Enabled = true
	return p
}

func TestTelemetryPlan(t *testing.T) {
	t.Parallel()
	off := activationPlan(t)
	off.Telemetry = natsinit.DefaultTelemetryPlan()
	require.Len(t, natsinit.Streams(1, off), len(natsinit.Streams(1, activationPlan(t))), "默认不建流，不预留磁盘")

	on := telemetryPlan(t)
	added := natsinit.Streams(3, on)[len(natsinit.Streams(3, off)):]
	require.Equal(t, mq.TelemetryStreams(2,
		mq.StreamOptions{Replicas: 3, MaxBytes: 64 << 20}, mq.StreamOptions{Replicas: 3, MaxBytes: 128 << 20},
		mq.StreamOptions{Replicas: 3, MaxBytes: 64 << 20}, mq.StreamOptions{Replicas: 3, MaxBytes: 16 << 20}), added)

	on.BudgetBytes = 0
	for _, s := range natsinit.Streams(1, on) {
		on.BudgetBytes += s.MaxBytes
	}
	require.NoError(t, on.Validate())
	on.BudgetBytes--
	require.ErrorContains(t, on.Validate(), "stream_budget_bytes")
	for name, change := range map[string]func(p *natsinit.Plan){
		"缺少来源代":  func(p *natsinit.Plan) { p.P3 = natsinit.DefaultP3Plan() },
		"分区超出上限": func(p *natsinit.Plan) { p.Partitions, p.BudgetBytes = 513, 1<<50 },
		"原始日志容量": func(p *natsinit.Plan) { p.Telemetry.RawMaxBytes = 0 },
		"标准化容量":  func(p *natsinit.Plan) { p.Telemetry.LogMaxBytes = -1 },
		"重试流容量":  func(p *natsinit.Plan) { p.Telemetry.RetryMaxBytes = 0 },
		"状态容量":   func(p *natsinit.Plan) { p.Telemetry.StateMaxBytes = 0 },
	} {
		p := telemetryPlan(t)
		change(&p)
		require.Error(t, p.Validate(), name)
	}
}

// 已激活的部署可以加建遥测日志，来源基线不变。加建前的流必须从未写入过，之后不能再改回不启用。
func TestTelemetryExpansion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	js := newJetStream(t)
	p := telemetryPlan(t)
	before := p
	before.Telemetry.Enabled = false
	_, err := natsinit.Init(ctx, js, 1, before)
	require.NoError(t, err)
	_, err = natsinit.Status(ctx, js, p)
	require.ErrorIs(t, err, mq.ErrStreamMismatch, "尚未加建")

	used := mq.TelemetryRawStream(0, mq.StreamOptions{Replicas: 1, MaxBytes: p.Telemetry.RawMaxBytes})
	require.NoError(t, mq.EnsureStreams(ctx, js, used))
	_, err = js.Publish(ctx, mq.TelemetryRawSubject(0), []byte("旧数据"))
	require.NoError(t, err)
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorContains(t, err, "已有发布历史")
	require.NoError(t, js.DeleteStream(ctx, used.Name))

	_, err = natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	_, err = natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err, "可重复执行")
	_, err = natsinit.Status(ctx, js, p)
	require.NoError(t, err)
	_, err = natsinit.Init(ctx, js, 1, before)
	require.ErrorContains(t, err, "计划外", "停用要关闭开关，不能去掉流")

	require.NoError(t, js.DeleteStream(ctx, "TELEMETRY_1"))
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.TelemetryStream(1, mq.StreamOptions{MaxBytes: p.Telemetry.LogMaxBytes})))
	_, err = natsinit.Status(ctx, js, p)
	require.ErrorContains(t, err, "已重建")
}

// 部署预建的重试消费者须与服务使用的完全一致，否则服务启动时会改写配置，部署检查随之失败。
func TestTelemetryConsumersMatchReaders(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	url := mqtest.RunServer(t)
	js := connectJetStream(t, url)
	p := telemetryPlan(t)
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)

	cfg := mq.DefaultConfig()
	cfg.Servers, cfg.Name = []string{url}, "reader"
	conn, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.WithoutCancel(ctx))) })
	log, err := telemetry.NewLog(conn, "data", "", uuid.MustParse(epochID), p.Partitions)
	require.NoError(t, err)
	for _, name := range telemetry.RequiredReaders() {
		created, err := js.Consumer(ctx, mq.StreamTelemetryRetry, telemetry.RetryDurable(name))
		require.NoError(t, err)
		require.Equal(t, -1, created.CachedInfo().Config.MaxDeliver, "服务端不限投递次数")
		r := &telemetry.Retrier{Reader: name, Log: log, Divert: telemetry.NewDiverter(conn, log, "data")}
		consumer, err := mq.NewConsumer(conn, r.Spec())
		require.NoError(t, err)
		run, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- consumer.Run(run) }()
		select {
		case <-consumer.Ready():
		case err := <-done:
			t.Fatalf("重试消费者 %s 没有就绪: %v", name, err)
		case <-time.After(30 * time.Second):
			t.Fatalf("重试消费者 %s 没有就绪", name)
		}
		cancel()
		require.NoError(t, <-done)
		after, err := js.Consumer(ctx, mq.StreamTelemetryRetry, telemetry.RetryDurable(name))
		require.NoError(t, err)
		got := after.CachedInfo().Config
		got.Description = "" // 服务启动时补上维护者说明，不影响投递
		require.Equal(t, created.CachedInfo().Config, got)
	}

	// 读者的临时消费者不影响部署检查，未登记的持久消费者仍然报错。
	follow, err := log.Follow(ctx, mq.StreamTelemetry, 0, 0)
	require.NoError(t, err)
	t.Cleanup(follow.Close)
	_, err = natsinit.Status(ctx, js, p)
	require.NoError(t, err)
	_, err = js.CreateConsumer(ctx, "TELEMETRY_0", jetstream.ConsumerConfig{Durable: "extra", AckPolicy: jetstream.AckNonePolicy})
	require.NoError(t, err)
	_, err = natsinit.Status(ctx, js, p)
	require.ErrorContains(t, err, "未登记")
	require.NoError(t, js.DeleteConsumer(ctx, "TELEMETRY_0", "extra"))

	require.NoError(t, js.DeleteConsumer(ctx, mq.StreamTelemetryRetry, "rule-eval-retry"))
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorIs(t, err, jetstream.ErrConsumerNotFound, "已登记的消费者丢失后不能自动重建")
}

// serve 模拟读者认领全部分区，处理器持有全部分区。
func serve(t *testing.T, st *telemetry.State, partitions int, readers ...string) {
	t.Helper()
	for _, name := range readers {
		for p := range partitions {
			at, err := st.ReaderPosition(t.Context(), name, p)
			require.NoError(t, err)
			_, err = st.SaveReaderPosition(t.Context(), name, p, at.Sequence, at.Revision)
			require.NoError(t, err)
		}
	}
}

func TestTelemetryLifecycle(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	js := newJetStream(t)
	p := telemetryPlan(t)
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	st := telemetry.NewStateFromJS(js, uuid.MustParse(epochID))

	missing, err := natsinit.RegisterTelemetry(ctx, js, p, false)
	require.NoError(t, err)
	require.Equal(t, telemetry.RequiredReaders(), missing)
	r, err := natsinit.TelemetryStatus(ctx, js, p)
	require.NoError(t, err)
	require.Empty(t, r.Readers, "预览不写入")
	require.ErrorIs(t, r.NotReady, telemetry.ErrUnregistered)
	missing, err = natsinit.RegisterTelemetry(ctx, js, p, true)
	require.NoError(t, err)
	require.Len(t, missing, 3)
	missing, err = natsinit.RegisterTelemetry(ctx, js, p, true)
	require.NoError(t, err)
	require.Empty(t, missing)

	_, _, err = natsinit.SwitchTelemetry(ctx, js, p, []int{0}, true, true)
	require.ErrorIs(t, err, telemetry.ErrUnregistered, "读者还没有在自己的数据库中登记")
	serve(t, st, p.Partitions, telemetry.RequiredReaders()...)
	_, _, err = natsinit.SwitchTelemetry(ctx, js, p, []int{0}, true, true)
	require.ErrorIs(t, err, telemetry.ErrUnregistered, "没有处理器")
	_, err = telemetry.NewOwners(st, clock.Real(), "processor-0", p.Partitions).Renew(ctx, nil)
	require.NoError(t, err)

	_, _, err = natsinit.SwitchTelemetry(ctx, js, p, []int{2}, true, true)
	require.ErrorContains(t, err, "超出")
	_, after, err := natsinit.SwitchTelemetry(ctx, js, p, []int{1}, true, false)
	require.NoError(t, err)
	require.Equal(t, []int{1}, after)
	_, _, err = natsinit.SwitchTelemetry(ctx, js, p, []int{1}, true, true)
	require.NoError(t, err)
	before, after, err := natsinit.SwitchTelemetry(ctx, js, p, []int{0}, true, true)
	require.NoError(t, err)
	require.Equal(t, []int{1}, before, "预览没有生效，上一次执行生效")
	require.Equal(t, []int{0, 1}, after, "打开一个分区不影响其他分区")

	_, err = natsinit.RemoveTelemetryReader(ctx, js, p, telemetry.ReaderRule, true)
	require.ErrorContains(t, err, "开关仍打开")
	r, err = natsinit.TelemetryStatus(ctx, js, p)
	require.NoError(t, err)
	require.NoError(t, r.NotReady)
	require.Equal(t, []int{0, 1}, r.Enabled)
	require.ErrorContains(t, r.Drained(), "开关仍打开")

	_, after, err = natsinit.SwitchTelemetry(ctx, js, p, []int{0, 1}, false, true)
	require.NoError(t, err)
	require.Empty(t, after)
	r, err = natsinit.TelemetryStatus(ctx, js, p)
	require.NoError(t, err)
	require.NoError(t, r.Drained())
}

func TestBootstrapTelemetry(t *testing.T) {
	for _, action := range []string{"ready", "cancel", "close"} {
		t.Run(action, func(t *testing.T) {
			t.Parallel()
			js := newJetStream(t)
			p := telemetryPlan(t)
			clk := clock.NewFake(time.Unix(1700000000, 0))
			p.Clock = clk
			_, err := natsinit.Init(t.Context(), js, 1, p)
			require.NoError(t, err)
			st := telemetry.NewStateFromJS(js, uuid.MustParse(epochID))
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			var enabled []int
			var runErr error
			go func() {
				defer close(done)
				enabled, runErr = natsinit.BootstrapTelemetry(ctx, js, p)
			}()
			defer func() { cancel(); <-done }()
			require.Eventually(t, func() bool { return clk.Waiters() > 0 }, 10*time.Second, time.Millisecond)
			names, err := st.Readers(ctx)
			require.NoError(t, err)
			require.ElementsMatch(t, telemetry.RequiredReaders(), names)
			_, rev, err := st.Switch(ctx)
			require.NoError(t, err)
			require.Zero(t, rev, "未就绪不能打开")
			if action == "cancel" {
				cancel()
				<-done
				require.ErrorIs(t, runErr, context.Canceled)
				require.ErrorIs(t, runErr, telemetry.ErrUnregistered)
				return
			}
			serve(t, st, p.Partitions, names...)
			_, err = telemetry.NewOwners(st, clock.Real(), "processor-0", p.Partitions).Renew(ctx, nil)
			require.NoError(t, err)
			want := []int{0, 1}
			if action == "close" {
				require.NoError(t, st.SetSwitch(ctx, nil, p.Partitions, 0))
				want = []int{}
			}
			clk.Advance(time.Second)
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("引导没有结束")
			}
			require.NoError(t, runErr)
			require.Equal(t, want, enabled)
			sw, rev, err := st.Switch(ctx)
			require.NoError(t, err)
			require.Positive(t, rev)
			require.Equal(t, want, sw.Partitions)
			if action == "ready" {
				_, _, err = natsinit.SwitchTelemetry(ctx, js, p, []int{0}, false, true)
				require.NoError(t, err)
				want = []int{1}
			}
			again, err := natsinit.BootstrapTelemetry(ctx, js, p)
			require.NoError(t, err)
			require.Equal(t, want, again, "重启保留人为选择")
		})
	}
}

// 任何一级还有没处理的数据都不能判为排空，否则更换来源代时会漏掉它们。
func TestTelemetryDrained(t *testing.T) {
	t.Parallel()
	full := func() natsinit.TelemetryReport {
		readers := make(map[string]telemetry.Position)
		for _, name := range telemetry.RequiredReaders() {
			readers[name] = telemetry.Position{Sequence: 7, Served: true}
		}
		return natsinit.TelemetryReport{
			Readers: telemetry.RequiredReaders(),
			Partitions: []natsinit.TelemetryPartition{{
				RawLast: 5, LogLast: 7, Source: telemetry.Source{Sequence: 5, Index: 3, Last: true}, Readers: readers,
			}},
		}
	}
	r := full()
	require.NoError(t, r.Drained())
	for want, change := range map[string]func(r *natsinit.TelemetryReport){
		"开关仍打开":     func(r *natsinit.TelemetryReport) { r.Enabled = []int{0} },
		"重试流还有 1 条": func(r *natsinit.TelemetryReport) { r.RetryMessages = 1 },
		"还有 1 个原始帧": func(r *natsinit.TelemetryReport) { r.Partitions[0].Source.Last = false },
		"rule-eval 在分区 0": func(r *natsinit.TelemetryReport) {
			r.Partitions[0].Readers[telemetry.ReaderRule] = telemetry.Position{Sequence: 6}
		},
	} {
		r := full()
		change(&r)
		require.ErrorContains(t, r.Drained(), want)
	}
}

func TestTelemetryRegisterRequiresEmptyLogs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	js := newJetStream(t)
	p := telemetryPlan(t)
	off := p
	off.Telemetry.Enabled = false
	_, err := natsinit.RegisterTelemetry(ctx, js, off, true)
	require.ErrorContains(t, err, "telemetry.enabled")
	_, err = natsinit.RegisterTelemetry(ctx, js, p, true)
	require.Error(t, err, "部署尚未激活")
	_, err = natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	_, err = js.Publish(ctx, mq.TelemetryRawSubject(1), []byte("登记前的数据"))
	require.NoError(t, err)
	_, err = natsinit.RegisterTelemetry(ctx, js, p, true)
	require.ErrorContains(t, err, "登记之前已有写入")
	st := telemetry.NewStateFromJS(js, uuid.MustParse(epochID))
	names, err := st.Readers(ctx)
	require.NoError(t, err)
	require.Empty(t, names)
}

// 其他来源代留下的状态不能沿用，但仍能关闭开关。
func TestTelemetryOtherEpoch(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	js := newJetStream(t)
	p := telemetryPlan(t)
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	old := telemetry.NewStateFromJS(js, uuid.MustParse(sinkTenant))
	for _, name := range telemetry.RequiredReaders() {
		require.NoError(t, old.AddReader(ctx, name, p.Partitions))
	}
	serve(t, old, p.Partitions, telemetry.RequiredReaders()...)
	_, err = telemetry.NewOwners(old, clock.Real(), "processor-0", p.Partitions).Renew(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, old.SetSwitch(ctx, []int{0}, p.Partitions, 0))

	_, err = natsinit.RegisterTelemetry(ctx, js, p, true)
	require.ErrorIs(t, err, telemetry.ErrEpoch)
	_, err = natsinit.TelemetryStatus(ctx, js, p)
	require.ErrorIs(t, err, telemetry.ErrEpoch)
	_, _, err = natsinit.SwitchTelemetry(ctx, js, p, []int{1}, true, true)
	require.ErrorIs(t, err, telemetry.ErrEpoch)
	for _, execute := range []bool{false, true} {
		before, after, err := natsinit.SwitchTelemetry(ctx, js, p, []int{1}, false, execute)
		require.NoError(t, err)
		require.Equal(t, []int{0}, before, "如实显示被清空的分区，不能报告没有变化")
		require.Empty(t, after)
	}
	sw, _, err := old.Switch(ctx)
	require.NoError(t, err)
	require.Empty(t, sw.Partitions)
}

func TestTelemetryRemoveReader(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	js := newJetStream(t)
	p := telemetryPlan(t)
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	_, err = natsinit.RegisterTelemetry(ctx, js, p, true)
	require.NoError(t, err)
	_, err = js.Publish(ctx, mq.TelemetrySubject(0), []byte("frame"))
	require.NoError(t, err)
	_, err = natsinit.RemoveTelemetryReader(ctx, js, p, "unknown", true)
	require.ErrorContains(t, err, "没有读者")
	pending, err := natsinit.RemoveTelemetryReader(ctx, js, p, telemetry.ReaderRule, false)
	require.NoError(t, err)
	require.EqualValues(t, 1, pending)
	_, err = natsinit.RemoveTelemetryReader(ctx, js, p, telemetry.ReaderRule, true)
	require.NoError(t, err)
	r, err := natsinit.TelemetryStatus(ctx, js, p)
	require.NoError(t, err)
	require.Equal(t, []string{telemetry.ReaderLatest, telemetry.ReaderTimeseries}, r.Readers)
	missing, err := natsinit.RegisterTelemetry(ctx, js, p, true)
	require.NoError(t, err, "曾经登记过的部署可以重新加入读者，缺少的数据由读者登记缺口")
	require.Equal(t, []string{telemetry.ReaderRule}, missing)
	require.True(t, errors.Is(r.NotReady, telemetry.ErrUnregistered))
}
