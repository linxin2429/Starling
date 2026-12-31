package telemetry

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

var origin = time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)

func ms(n int) time.Time { return origin.Add(time.Duration(n) * time.Millisecond) }

func TestMeterLatency(t *testing.T) {
	t.Parallel()
	m := newMeter(2, origin)
	for i := range 99 {
		m.frame(0, ms(i+20), 100, []time.Time{ms(i)}) // 每条 20 ms
	}
	m.frame(1, ms(320), 100, []time.Time{ms(120)}) // 1% 为 200 ms
	r := m.finish(ms(400))
	require.Equal(t, 21, r.P50)
	require.Equal(t, 21, r.P99, "第 99 条仍在 20 ms 的格内")
	require.InDelta(t, 200, r.MaxLatency, 0)
	require.InDelta(t, 250, r.RecordRate, 0)
	require.InDelta(t, 100, r.RecordBytes, 0)
	require.Empty(t, r.Quiet)

	m.frame(0, ms(420), 100, []time.Time{ms(220)})
	require.Equal(t, 201, m.finish(ms(420)).P99, "超过 1% 后落在 200 ms 的格内")
}

// 只有全部分区都没有新帧才算整体停顿，单个分区空闲不算。
func TestMeterStall(t *testing.T) {
	t.Parallel()
	m := newMeter(2, origin)
	m.frame(0, ms(100), 1, nil)
	m.frame(1, ms(300), 1, nil)
	m.frame(0, ms(500), 1, nil)
	m.frame(1, ms(480), 1, nil) // 取得锁较晚的较早到达
	r := m.finish(ms(600))
	require.InDelta(t, 200, r.MaxStall, 0)
	require.Zero(t, r.StallCount)

	m.frame(0, ms(850), 1, nil)
	m.frame(0, ms(1101), 1, nil)
	r = m.finish(ms(1500))
	require.InDelta(t, 399, r.MaxStall, 0)
	require.Equal(t, 2, r.StallCount, "250 ms 不算，251 ms 与末尾的 399 ms 计入")
	require.Equal(t, []Stall{{ms(850), 251}, {ms(1101), 399}}, r.Stalls)
}

func TestVerdict(t *testing.T) {
	t.Parallel()
	good := Report{RecordRate: 100_000, P99: 149}
	require.NoError(t, good.Verdict(100_000))
	for name, change := range map[string]func(*Report){
		"负载不足":     func(r *Report) { r.RecordRate = 99_999 },
		"没有数据":     func(r *Report) { r.Quiet = []int{3} },
		"时钟没有对齐":   func(r *Report) { r.ClockSkew = 1 },
		"到读者的 P99": func(r *Report) { r.P99 = 150 },
		"整体停顿":     func(r *Report) { r.StallCount = 1 },
	} {
		r := good
		change(&r)
		require.ErrorContains(t, r.Verdict(100_000), name)
	}
}

// 只计量开始之后写入的帧。
func TestMeasure(t *testing.T) {
	t.Parallel()
	cfg := mq.DefaultConfig()
	cfg.Servers, cfg.Partitions = []string{mqtest.RunServer(t)}, 2
	conn, err := mq.Connect(t.Context(), cfg, mq.WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	opts := mq.StreamOptions{MaxBytes: 16 << 20}
	require.NoError(t, mq.EnsureStreams(t.Context(), conn.JetStream(),
		mq.TelemetryStream(0, opts), mq.TelemetryStream(1, opts)))
	log, err := telemetry.NewLog(conn, "processor", "test", idgen.New(), 2)
	require.NoError(t, err)

	tails := make([]telemetry.Tail, 2)
	write := func(p int, seq int64, received time.Time) {
		next, err := log.Append(t.Context(), p, tails[p], frameOf(t, tails[p], seq, received))
		require.NoError(t, err)
		tails[p] = next
	}
	write(0, 1, time.Now().Add(-time.Hour)) // 开始之前的帧，计入时延就会超过一小时

	var report Report
	done := make(chan error, 1)
	clk := &started{Clock: clock.Real(), began: make(chan struct{})}
	go func() {
		var err error
		report, err = Measure(t.Context(), log, clk, 2*time.Second)
		done <- err
	}()
	<-clk.began
	write(0, 2, time.Now().Add(-100*time.Millisecond))
	require.NoError(t, <-done)
	require.EqualValues(t, 1, report.Records)
	require.GreaterOrEqual(t, report.P99, 100)
	require.Less(t, report.MaxLatency, float64(time.Hour.Milliseconds()))
	require.Equal(t, []int{1}, report.Quiet)
	require.Positive(t, report.StallCount, "其余时间没有新帧")
}

// started 在开始计量时发出通知。Measure 在建好全部读取之后才第一次读取时钟。
type started struct {
	clock.Clock
	once  sync.Once
	began chan struct{}
}

func (s *started) Now() time.Time {
	s.once.Do(func() { close(s.began) })
	return s.Clock.Now()
}

func frameOf(t *testing.T, tail telemetry.Tail, seq int64, received time.Time) *eventv1.TelemetryFrame {
	t.Helper()
	body, err := proto.Marshal(&eventv1.DeviceEvent{
		Mid: idgen.NewString(), Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT, TenantId: idgen.NewString(),
		ProductId: idgen.NewString(), DeviceId: idgen.NewString(), EventTime: timestamppb.New(received),
		ReceiveTime: timestamppb.New(received),
		Payload:     &eventv1.DeviceEvent_Raw{Raw: &eventv1.RawMessage{Topic: "t", Payload: []byte("x")}},
	})
	require.NoError(t, err)
	return &eventv1.TelemetryFrame{
		Start: tail.Frame.GetThrough(), Through: &eventv1.TelemetrySource{Sequence: seq, Last: true},
		Records: []*eventv1.TelemetryRecord{{Event: body, Sequence: seq}},
	}
}
