//go:build integration

package pipeline

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/test/chaos/natscluster"
)

// 启动与压测同一套凭据模板和集群配置，实际三副本确认通过后再开始注入。
func TestThreeNodeCluster(t *testing.T) {
	cluster := natscluster.Start(t)
	endpoint, err := url.Parse(cluster.URLs()[0])
	require.NoError(t, err)
	t.Setenv("IOT_NATS_PORT", endpoint.Port())
	t.Setenv("IOT_NATS_IOTCTL_PASSWORD", cluster.Password("iotctl"))
	b, err := openBus()
	require.NoError(t, err)
	t.Cleanup(b.conn.Close)
	createStreams(t, b, 3)
	ctx := t.Context()
	require.EventuallyWithT(t, func(tt *assert.CollectT) {
		require.NoError(tt, b.preflight(ctx, baseline))
	}, 30*time.Second, 250*time.Millisecond)
	t.Run("SharedBaseline", sessionObservation)
	t.Run("InspectBaseline", func(t *testing.T) { inspectBaseline(t, b) })
	queueObservation(t, b)
	replayObservation(t, b)
	advisoryObservation(t, b)
	t.Run("WriterWatermarks", func(t *testing.T) { writerWatermarks(t, b) })
	t.Run("WriterObservation", func(t *testing.T) {
		writerObservation(t, b, cluster.URLs()[1], cluster.Password("data-writer"))
	})
}

func createStreams(t *testing.T, b bus, replicas int) {
	t.Helper()
	ctx := t.Context()
	opts := mq.StreamOptions{Replicas: replicas, MaxBytes: 2 << 20}
	configs := []jetstream.StreamConfig{mq.DLQStream(opts), mq.TimerStream(opts), mq.ScriptRetryStream(opts)}
	for i := range configs {
		_, err := b.js.CreateStream(ctx, configs[i])
		require.NoError(t, err)
	}
	for i := range partitions {
		_, err := b.js.CreateStream(ctx, mq.UplinkStream(i, opts))
		require.NoError(t, err)
		_, err = b.js.CreateStream(ctx, mq.EventsStream(i, opts))
		require.NoError(t, err)
	}
	for name, consumers := range replayPlan() {
		for durable, spec := range consumers {
			_, err := b.js.CreateConsumer(ctx, name, jetstream.ConsumerConfig{
				Durable: durable, AckPolicy: jetstream.AckExplicitPolicy, FilterSubjects: spec.Filters,
				AckWait: spec.AckWait, MaxDeliver: mq.ServerMaxDeliver, MaxAckPending: spec.MaxAckPending,
			})
			require.NoError(t, err)
		}
	}
}

func queueObservation(t *testing.T, b bus) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, b.preflight(ctx, scriptSlow))
	clk := stepClock{clock.NewFake(time.Unix(1000, 0))}
	sample, err := b.sample(ctx, clk.Now(), reconnect)
	require.NoError(t, err)
	require.Zero(t, sample.total())
	rows, err := b.track(ctx, clk, baseline, clk.Now(), clk.Now().Add(20*time.Second))
	require.NoError(t, err)
	require.Len(t, rows, 4)
	floors, err := b.writerFloors(ctx, outage)
	require.NoError(t, err)
	require.Len(t, floors, partitions*2)
	ok, err := b.caughtUp(ctx, floors)
	require.NoError(t, err)
	require.True(t, ok)
	t.Run("AdapterOutage", func(t *testing.T) {
		e, _ := timedFault(t, outage)
		e.bus = b
		require.NoError(t, e.adapterCatchUp(t.Context()))
		require.Equal(t, int64(30*time.Minute/time.Millisecond), e.r.Events["adapter_ready"]-e.r.Events["adapter_stop"])
		require.Contains(t, e.r.Metrics, "catch_up_seconds")
	})
	ack, err := b.js.Publish(ctx, mq.ScriptRetrySubject("p0", false), []byte{1})
	require.NoError(t, err)
	require.Equal(t, mq.StreamScriptRetry, ack.Stream)
	require.ErrorIs(t, b.preflight(ctx, scriptSlow), errInvalid)
	sample, err = b.sample(ctx, clk.Now(), scriptSlow)
	require.NoError(t, err)
	require.Positive(t, sample.RetryRatio)

	_, err = b.js.PublishMsg(ctx, inputMessage())
	require.NoError(t, err)
	floors, err = b.writerFloors(ctx, columnSets)
	require.NoError(t, err)
	ok, err = b.caughtUp(ctx, floors)
	require.NoError(t, err)
	require.False(t, ok)
	require.NoError(t, b.checkDLQ(ctx, dlqFilter(outage, "")))
	r := (&layout{}).record()
	require.ErrorIs(t, b.arrivals(ctx, clk, clk.Now(), r), errInvalid, "没有向观测窗口注入重连流量")
}

func replayAPI(t *testing.T, b bus) *gateway {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "Bearer local-observer", r.Header.Get("Authorization"))
		n := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/dlqMessages/"), ":replay")
		seq, err := strconv.ParseUint(n, 10, 64)
		if !assert.NoError(t, err) {
			return
		}
		stream, err := b.js.Stream(r.Context(), mq.StreamDLQ)
		if !assert.NoError(t, err) {
			return
		}
		msg, err := stream.GetMsg(r.Context(), seq)
		if !assert.NoError(t, err) {
			return
		}
		name := msg.Header.Get(mq.HeaderDLQConsumer)
		svc, _, _ := strings.Cut(name, "-")
		assert.Equal(t, mq.DLQSubject(svc, name), msg.Subject)
		assert.ErrorIs(t, b.checkDLQ(r.Context(), msg.Subject), errFailed)
		origin, err := strconv.ParseUint(msg.Header.Get(mq.HeaderDLQSequence), 10, 64)
		if !assert.NoError(t, err) {
			return
		}
		source := msg.Header.Get(mq.HeaderDLQStream)
		c, err := b.js.Consumer(r.Context(), source, name)
		if !assert.NoError(t, err) {
			return
		}
		assert.True(t, reached(c.CachedInfo(), origin), "未确认的副本不能用于死信重放")
		// 只替换网关与 data 的运维 RPC。正文实际回到原流，由对应消费者处理和确认。
		h := maps.Clone(msg.Header)
		for k := range h {
			if strings.HasPrefix(k, "Iot-Dlq-") {
				delete(h, k)
			}
		}
		if p, ok := strings.CutPrefix(source, mq.StreamUplink+"_"); ok {
			h.Set("Iot-Source-Epoch", idgen.NewString())
			h.Set("Iot-Source-Partition", p)
			h.Set("Iot-Source-Sequence", strconv.FormatUint(origin, 10))
		}
		h.Set(mq.HeaderReplay, "1")
		h.Set(mq.HeaderMsgID, h.Get(mq.HeaderID)+"-r1")
		ack, err := b.js.PublishMsg(r.Context(), &nats.Msg{Subject: msg.Header.Get(mq.HeaderDLQSubject), Header: h, Data: msg.Data})
		if !assert.NoError(t, err) {
			return
		}
		assert.False(t, ack.Duplicate)
		assert.Equal(t, source, ack.Stream)
		assert.Greater(t, ack.Sequence, origin)

		assert.NoError(t, stream.DeleteMsg(r.Context(), seq))
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]int{"replayCount": 1}))
	}))
	t.Cleanup(srv.Close)
	return &gateway{base: srv.URL, client: srv.Client(), platformToken: func() (string, error) { return "local-observer", nil }}
}

// TestReplayObservation 在进程内的单节点 JetStream 重复执行三节点测试中的相同验证。
func TestReplayObservation(t *testing.T) {
	conn, err := nats.Connect(mqtest.RunServer(t))
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	b := bus{conn, js}
	createStreams(t, b, 1)
	replayObservation(t, b)
	t.Run("MissingAck", func(t *testing.T) { heldReplay(t, b) })
	require.NoError(t, js.DeleteConsumer(t.Context(), "EVENTS_7", "command-delivery"))
	_, err = b.consumers(t.Context())
	require.ErrorIs(t, err, errInvalid)
	require.ErrorContains(t, err, "EVENTS_7")
	require.ErrorContains(t, err, "command-delivery")
	// 设备请求没有重放样本，缺少消费者时仍要报告。
	require.NoError(t, js.DeleteConsumer(t.Context(), "EVENTS_6", "device-request"))
	_, err = b.consumers(t.Context())
	require.ErrorIs(t, err, errInvalid)
	require.ErrorContains(t, err, "EVENTS_6")
	require.ErrorContains(t, err, "device-request")
}

func heldReplay(t *testing.T, b bus) {
	t.Helper()
	ctx := t.Context()
	clk := stepClock{clock.NewFake(time.Unix(1000, 0))}
	m := inputMessage()
	m.Subject = mq.UplinkSubject(7)
	ack, err := b.js.PublishMsg(ctx, m)
	require.NoError(t, err)
	d := &durable{name: "processor-uplink", filters: map[string][]string{ack.Stream: {"iot.up.>"}}}
	ds := []*durable{d}
	retain(m, ack, ds)
	c, err := b.js.Consumer(ctx, ack.Stream, d.name)
	require.NoError(t, err)
	held, err := c.Next(jetstream.FetchMaxWait(5 * time.Second))
	require.NoError(t, err)
	r := (&layout{}).record()
	require.ErrorIs(t, b.awaitReplay(ctx, clk, ds, false, r), errFailed)
	require.NoError(t, held.DoubleAck(ctx))
	require.NoError(t, b.awaitReplay(ctx, clk, ds, false, r))
	require.ErrorIs(t, b.awaitReplay(ctx, clk, ds, true, r), errInvalid, "没有新投递不能通过重放验收")

	// 接口返回成功，但没有将消息发回原流。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]int{"replayCount": 1}))
	}))
	defer srv.Close()
	g := &gateway{base: srv.URL, client: srv.Client(), platformToken: func() (string, error) { return "local", nil }}
	err = b.replayOne(ctx, clk, g, d, d.candidates[0])
	require.ErrorIs(t, err, errInvalid)
	require.ErrorContains(t, err, "原主题")
	err = b.replayOne(ctx, clk, g, d, d.candidates[0])
	require.ErrorIs(t, err, errInvalid)
	require.ErrorContains(t, err, "未新写入 DLQ")
}

func consumeReplay(t *testing.T, b bus, count, received *atomic.Int32) func() {
	t.Helper()
	var active []jetstream.ConsumeContext
	for _, stream := range []string{"EVENTS_0", "UPLINK_0", mq.StreamTimers} {
		for name := range replayPlan()[stream] {
			c, err := b.js.Consumer(t.Context(), stream, name)
			require.NoError(t, err)
			work, err := c.Consume(func(m jetstream.Msg) {
				h := m.Headers()
				if strings.HasSuffix(h.Get(mq.HeaderMsgID), "-dup") {
					count.Add(1)
				}
				if h.Get(mq.HeaderReplay) == "1" {
					received.Add(1)
				}
				assert.NoError(t, m.Ack())
			})
			require.NoError(t, err)
			active = append(active, work)
		}
	}
	return func() {
		for _, work := range active {
			work.Stop()
			<-work.Closed()
		}
	}
}

func publishReplaySamples(t *testing.T, b bus) {
	t.Helper()
	tenant, product := idgen.New(), idgen.New()
	pub := func(subject, typ string, n int) {
		t.Helper()
		for range n {
			m := inputMessage()
			m.Subject = subject
			id := idgen.NewString()
			m.Header.Set(mq.HeaderID, id)
			m.Header.Set(mq.HeaderMsgID, id)
			m.Header.Set(mq.HeaderTenant, tenant.String())
			m.Header.Set(mq.HeaderType, typ)
			ack, err := b.js.PublishMsg(t.Context(), m)
			require.NoError(t, err)
			require.False(t, ack.Duplicate)
		}
	}
	pub(mq.UplinkSubject(0), mq.CETypeUplinkReceived, 1)
	pub(mq.TimerSubject("command", "resend"), mq.CETypeTimerFired, 1)
	pub(mq.TimerSubject("processor", "debounce"), mq.CETypeTimerFired, 1)
	pub(mq.EventSubject(0, mq.EventTypeProp, tenant, product), mq.CETypePropertyReported, 1)
	pub(mq.EventSubject(0, mq.EventTypeEvent, tenant, product), mq.CETypeEventReported, 1)
	pub(mq.EventSubject(0, mq.EventTypeCmd, tenant, product), mq.CETypeCommandStateChanged, 1)
	pub(mq.EventSubject(0, mq.EventTypeDelivery, tenant, product), mq.CETypeCommandDelivered, 1)
	pub(mq.EventSubject(0, mq.EventTypeReply, tenant, product), mq.CETypeServiceReplied, 1)
	// 抽样第 1、101 条，分别让 command-status、device-status 使用不同的重放身份。
	pub(mq.EventSubject(0, mq.EventTypeStatus, tenant, product), mq.CETypeStatusChanged, 101)
	pub(mq.EventSubject(0, mq.EventTypeRaw, tenant, product), mq.CETypeRawReported, 1)
	pub(mq.TimerSubject("notify", "orphan_check"), mq.CETypeTimerFired, 1)
	require.NoError(t, b.conn.FlushTimeout(5*time.Second))
	barrier := make(chan struct{})
	require.NoError(t, b.conn.Barrier(func() { close(barrier) }))
	select {
	case <-barrier:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
}

func replayObservation(t *testing.T, b bus) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	var wg sync.WaitGroup
	var duplicates, replays atomic.Int32
	stop := consumeReplay(t, b, &duplicates, &replays)
	defer stop()
	defer func() { cancel(); wg.Wait() }()
	clk := clock.NewFake(time.Unix(1000, 0))
	phase := period{End: clk.Now().Add(2 * time.Minute).UnixMilli()}
	g := replayAPI(t, b)
	done := make(chan error, 1)
	r := (&layout{}).record()
	wg.Go(func() { done <- b.redeliver(ctx, clk, g, phase, r) })
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, 15*time.Second, 10*time.Millisecond)
	publishReplaySamples(t, b)
	require.Eventually(t, func() bool { return clk.Waiters() == 2 }, 5*time.Second, 10*time.Millisecond)
	clk.Advance(31 * time.Second)
	// 三条上行与定时器。八条事件中，属性、命令、送达、应答各三方，两个状态各四方，事件与 RAW 各两方。巡检零重投。
	require.Eventually(t, func() bool { return clk.Waiters() == 1 && duplicates.Load() == 27 }, 10*time.Second, 10*time.Millisecond)
	clk.Advance(time.Minute)
	var result error
	require.Eventually(t, func() bool {
		select {
		case result = <-done:
			return true
		default:
			clk.Advance(100 * time.Millisecond)
			return false
		}
	}, 20*time.Second, 10*time.Millisecond)
	require.NoError(t, result)
	require.EqualValues(t, 27, replays.Load())
	require.Equal(t, 11.0, r.Metrics["duplicates"])
	for _, name := range []string{
		"processor-uplink", "processor-timer", "command-timer", "command-delivery", "command-reply",
		"command-status", "device-status", "rule-eval", "data-writer-latest", "data-writer-tdengine", "data-writer-cmdlog",
	} {
		require.Equal(t, 1.0, r.Metrics["dlq_replay."+name], name)
	}
	require.NoError(t, b.checkDLQ(ctx, "dlq.>"))
}

func advisoryObservation(t *testing.T, b bus) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	const name = "processor-script-p0"
	c, err := b.js.CreateConsumer(ctx, mq.StreamScriptRetry, jetstream.ConsumerConfig{
		Durable: name, AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: mq.ScriptRetrySubject("p0", false), MaxDeliver: mq.ServerMaxDeliver,
	})
	require.NoError(t, err)
	subject := "$JS.EVENT.ADVISORY.CONSUMER.MSG_NAKED." + mq.StreamScriptRetry + "." + name
	observed, err := b.conn.SubscribeSync(subject)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, observed.Unsubscribe()) })
	clk := clock.NewFake(time.Unix(1000, 0))
	done := make(chan error, 1)
	r := (&layout{}).record()
	wg.Go(func() { done <- b.retryWindow(ctx, clk, "p0", clk.Now().Add(time.Minute), r) })
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, 5*time.Second, 10*time.Millisecond)
	m, err := c.Next(jetstream.FetchMaxWait(5 * time.Second))
	require.NoError(t, err)
	require.NoError(t, m.Nak())
	_, err = observed.NextMsgWithContext(ctx)
	require.NoError(t, err)
	barrier := make(chan struct{})
	require.NoError(t, b.conn.Barrier(func() { close(barrier) }))
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-barrier:
	}
	clk.Advance(time.Minute)
	require.NoError(t, <-done)
	require.Equal(t, 1.0, r.Metrics["script_retry_max_nak_deliveries"])
	require.Equal(t, 2.0, r.Metrics["script_retry_max_deliveries"])
}

// 用独立临时目录和可控 CLI 检查真实 R3、监控回收顺序与指令/查询专项复用的会话生命周期。
func sessionObservation(t *testing.T) {
	b, err := openBus()
	require.NoError(t, err)
	t.Cleanup(b.conn.Close)
	token := os.Getenv("IOT_NATS_IOTCTL_PASSWORD")
	l := testLayout(t, smallBaseline)
	fixtureEnv(t, l)
	dir := filepath.Join(l.root, "deploy", "observability", "prometheus", "file_sd")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	clk := clock.Real()
	sim := timedFixture(t, l, clk.Now().Add(2*time.Minute))
	t.Setenv("IOT_NATS_IOTCTL_PASSWORD", token)
	m := testMonitor(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		assert.Equal(t, http.MethodPost, r.Method)
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]string{"silenceID": "sample"}))
	})

	users := accounts{"load_a": {DB: "a"}, "load_b": {DB: "b"}}
	j := &job{l: l, clk: clk, prepared: prepared{sim: sim, users: users}, bus: b, monitor: m, r: l.record()}
	ctx := t.Context()
	s, err := j.startSession(ctx)
	require.NoError(t, err)
	require.NotNil(t, s)
	require.NoError(t, s.Wait())
	require.NoError(t, s.Close())
	require.Equal(t, time.Minute, s.SteadyEnd.Sub(s.SteadyStart))
	require.Equal(t, "b", s.Databases["load_b"])
	require.NoFileExists(t, filepath.Join(dir, "load-test.local.yaml"))
	require.ErrorIs(t, s.ValidateBaseline(ctx), errInvalid)
	r := report{ID: s.RunID, Scenario: l.Name, Devices: l.devices(), Valid: true}
	for i := range 30 {
		r.Minutes = append(r.Minutes, loadMinute{Phase: "steady", At: int64(i+1) * 60000, Actual: 60000})
	}
	require.NoError(t, writeJSON(filepath.Join(s.RunDir, "report.json"), r))
	require.NoError(t, s.ValidateBaseline(ctx))
}

// 复用独立 R3 中真实的 8 个 UPLINK 消费者。受控时钟按每 5 秒取样一次，
// 模拟器的分钟报告由固定样本构造，本例只验证观测与核对逻辑。
func inspectBaseline(t *testing.T, b bus) {
	t.Helper()
	ctx := t.Context()
	e, _ := timedFault(t, smallBaseline)
	e.bus = b
	e.monitor = promMonitor(t, func(expr, _ string) string {
		assert.Contains(t, expr, "histogram_quantile(0.99")
		assert.Contains(t, expr, "[1800000ms]")
		return "0.2"
	})
	start := e.clk.Now()
	end := start.Add(30 * time.Minute)
	tl := timeline{ID: e.l.runID, Scenario: e.l.Name, Phases: []period{
		{"steady", start.UnixMilli(), end.UnixMilli(), true},
		{"drain", end.UnixMilli(), end.Add(time.Minute).UnixMilli(), false},
	}}
	require.NoError(t, e.inspect(ctx, tl))
	require.Len(t, e.rows, 360)
	var rows []backlog
	require.NoError(t, readJSON(filepath.Join(e.l.runDir, "queues.json"), &rows))
	require.Equal(t, e.rows, rows)
	r := report{ID: e.l.runID, Scenario: e.l.Name, Valid: true, Devices: e.l.devices()}
	for i := range 30 {
		r.Minutes = append(r.Minutes, loadMinute{Phase: "steady", At: start.Add(time.Duration(i) * time.Minute).UnixMilli(), Actual: 60000})
	}
	require.NoError(t, writeJSON(filepath.Join(e.l.runDir, "report.json"), r))
	require.NoError(t, e.check(ctx))
	require.Equal(t, 0.2, e.r.Metrics["steady.latest_p99_seconds"])
	require.Equal(t, 0.0, e.r.Metrics["steady.uplink_pending_max"])
}
