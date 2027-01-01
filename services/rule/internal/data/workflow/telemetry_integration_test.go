//go:build integration

package workflow

import (
	"context"
	"log/slog"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/mq/telemetry/journal"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
	ws "github.com/linxin2429/Starling/services/rule/internal/service/workflow"
)

const (
	eventsName = "EVENTS_0"
	logName    = "TELEMETRY_0"
)

// logRig 在一个分区上同时提供 EVENTS 与遥测日志，处理器由测试逐步模拟。
type logRig struct {
	*rig
	sources *Sources
	sched   *testScheduler
	builder *mq.Builder
	claim   *telemetry.Claim
}

func newLogRig(t *testing.T) *logRig {
	t.Helper()
	store, clk := integrationStore(t)
	x := newRig(t, store, clk)
	x.device()
	x.cat.b.ValidFrom = store.now().Add(-time.Second)
	cfg := mq.DefaultConfig()
	cfg.Name, cfg.Servers, cfg.Partitions = "rule-telemetry", []string{mqtest.RunServer(t)}, 1
	ctx := t.Context()
	conn, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	opts := mq.StreamOptions{}
	streams := append(mq.TelemetryStreams(1, opts, opts, opts, opts), mq.EventsStream(0, opts), mq.DLQStream(opts))
	require.NoError(t, mq.EnsureStreams(ctx, conn.JetStream(), streams...))
	events, err := conn.JetStream().Stream(ctx, eventsName)
	require.NoError(t, err)
	_, err = events.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: deviceSource, AckPolicy: jetstream.AckExplicitPolicy, FilterSubjects: []string{mq.EventsFilter()},
	})
	require.NoError(t, err)
	epoch := idgen.New()
	records, err := telemetry.NewLog(conn, "processor", "test", epoch, 1)
	require.NoError(t, err)
	sources := &Sources{Store: store, Bus: conn, Partitions: 1, Epoch: epoch, Telemetry: &TelemetryLog{
		Log: records, State: telemetry.NewState(conn, epoch), Journal: &journal.Journal{DB: store.DB, Epoch: epoch},
	}}
	require.NoError(t, sources.InspectSource(ctx, eventsName, deviceSource))
	x.engine.Coverage = sources
	r := &logRig{rig: x, sources: sources, sched: &testScheduler{}, builder: mq.NewBuilder("connector", nil, nil)}
	x.engine.Scheduler = r.sched
	return r
}

func (r *logRig) register(t *testing.T) {
	t.Helper()
	register(t, r.sources)
}

func register(t *testing.T, s *Sources) {
	t.Helper()
	require.NoError(t, s.Telemetry.State.AddReader(t.Context(), telemetry.ReaderRule, 1))
	done, err := s.RegisterLog(t.Context())
	require.NoError(t, err)
	require.True(t, done)
}

// missing 使用缺报窗口：10 秒没有上报就告警，不允许乱序等待。
func (r *logRig) missing(t *testing.T) {
	t.Helper()
	d := monitor()
	d.Nodes[0].Window = &re.Window{
		Kind: re.Missing, Width: 10 * time.Second, FirstGrace: time.Minute,
		Lateness: new(time.Duration(0)), OnEnter: "hot", OnExit: "cool",
	}
	d.Reads = nil
	r.compileWith(t, d, re.Schema{Fields: map[string]re.Field{"temp": {Type: re.Double, Unit: "℃"}}})
}

// arrive 表示接入节点已确认一条上报：它进入原始日志，还没有规范化。
func (r *logRig) arrive(t *testing.T) uint64 {
	t.Helper()
	msg, err := telemetry.BuildUplink(t.Context(), r.builder, idgen.New(), 0,
		[]*eventv1.UplinkFrameEntry{{Envelope: []byte{1}}})
	require.NoError(t, err)
	ack, err := r.sources.Bus.JetStream().PublishMsg(t.Context(), msg)
	require.NoError(t, err)
	return ack.Sequence
}

// normalize 把第 raw 帧的结果写入标准化日志。mark 为真时同时推进来源位置。
func (r *logRig) normalize(t *testing.T, raw uint64, mark bool, f *eventv1.TelemetryFrame) uint64 {
	t.Helper()
	ctx, l := t.Context(), r.sources.Telemetry
	tail, err := l.Log.Tail(ctx, 0)
	require.NoError(t, err)
	if f == nil {
		f = &eventv1.TelemetryFrame{}
	}
	f.Through = &eventv1.TelemetrySource{Sequence: int64(raw), Last: true}
	next, err := l.Log.Append(ctx, 0, tail, f)
	require.NoError(t, err)
	if mark {
		r.mark(t, raw)
	}
	return next.Sequence
}

func (r *logRig) mark(t *testing.T, raw uint64) {
	t.Helper()
	at, err := r.sources.Telemetry.State.SourcePosition(t.Context(), 0)
	require.NoError(t, err)
	_, err = r.sources.Telemetry.State.SaveSourcePosition(t.Context(), 0,
		telemetry.Source{Sequence: int64(raw), Last: true}, at.Revision)
	require.NoError(t, err)
}

// read 模拟读者处理一帧并提交位置。
func (r *logRig) read(t *testing.T, frame uint64, in *wf.Input) {
	t.Helper()
	ctx := t.Context()
	if in != nil {
		in.Position = wf.SourcePosition{Stream: logName, First: frame, Sequence: frame}
		_, err := r.engine.Process(ctx, *in)
		require.NoError(t, err)
	}
	if r.claim == nil {
		claim, err := r.sources.Telemetry.Journal.Claim(ctx, telemetry.ReaderRule, 0, idgen.New())
		require.NoError(t, err)
		require.NotNil(t, claim)
		r.claim = claim
	}
	require.NoError(t, r.sources.Telemetry.Journal.Commit(ctx, r.claim, frame, nil))
}

func (r *logRig) report(t *testing.T, value float64) {
	t.Helper()
	in := r.point(value)
	r.read(t, r.normalize(t, r.arrive(t), true, nil), &in)
}

func (r *logRig) expire(t *testing.T) {
	t.Helper()
	require.NoError(t, r.engine.ObserveTimer(t.Context(), r.sched.proof))
}

func (r *logRig) settle(t *testing.T) bool {
	t.Helper()
	r.clk.Advance(time.Second)
	r.tick(t, wf.Settle)
	return r.checkpoint(t).Snapshot.Active
}

func (r *logRig) logRow(t *testing.T) sourceRow {
	t.Helper()
	var row sourceRow
	require.NoError(t, r.sources.transaction(t.Context(), func(tx *gorm.DB) error {
		return one(tx.Raw(progressQuery, audit.PlatformTenantID, logName, deviceSource).Scan(&row))
	}))
	return row
}

func (r *logRig) reason(t *testing.T) string {
	t.Helper()
	var reason string
	require.NoError(t, r.db.transaction(t.Context(), r.tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw("SELECT reason FROM rule_wait WHERE tenant_id=? AND status='SETTLE'", r.tenant).Scan(&reason).Error
	}))
	return reason
}

// 上报已进入原始日志，处理器还在接管，标准化日志中看不到它。只核对 EVENTS 或只取标准化日志的末尾，
// 都会在这时误报缺报（模型 Settle 的 single 与 raw）。
func TestLogMissingWaitsForNormalization(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	r.register(t)
	r.missing(t)
	r.report(t, 6)
	r.tick(t, wf.Register)
	r.clk.Advance(9 * time.Second)
	late := r.point(7)
	raw := r.arrive(t)
	r.clk.Advance(time.Second)
	r.expire(t)
	require.False(t, r.settle(t), "原始日志中还有没规范化的上报")
	require.Equal(t, "SOURCE_BACKLOG", r.reason(t))

	// 已写入标准化日志，但来源位置还没有推进，此时不能认为截点之前的结果都已写入。
	frame := r.normalize(t, raw, false, nil)
	require.False(t, r.settle(t))
	r.mark(t, raw)
	require.False(t, r.settle(t), "读者还没有处理到截点")
	// 截点固定后，新的上报不能移动它。
	newer := r.normalize(t, r.arrive(t), true, nil)
	r.read(t, frame, &late)
	require.Greater(t, newer, frame)
	r.tick(t, wf.Register)
	require.False(t, r.checkpoint(t).Snapshot.Active, "上报续期后不再缺报")

	r.read(t, newer, nil)
	r.clk.Advance(10 * time.Second)
	r.expire(t)
	require.True(t, r.settle(t), "确实没有新的上报时按缺报告警")
}

// 截点保存在结算意图中。换一个副本继续时沿用原截点，不追逐新的上报。
func TestLogCutSurvivesReplica(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	r.register(t)
	r.missing(t)
	r.report(t, 6)
	r.tick(t, wf.Register)
	r.clk.Advance(10 * time.Second)
	raw := r.arrive(t)
	r.expire(t)
	require.False(t, r.settle(t))
	r.arrive(t)
	frame := r.normalize(t, raw, true, nil)
	require.False(t, r.settle(t))

	l := r.sources.Telemetry
	other := &Sources{Store: r.db, Bus: r.sources.Bus, Partitions: 1, Epoch: r.sources.Epoch, Telemetry: &TelemetryLog{
		Log: l.Log, State: l.State, Journal: l.Journal,
	}}
	r.engine.Coverage = other
	require.False(t, r.settle(t), "还没有核对过登记的副本只能等待")
	r.normalize(t, r.arrive(t), true, nil)
	r.arrive(t)
	r.read(t, frame, nil)
	require.True(t, r.settle(t), "原截点之前已经处理完")
}

// 截点之前还有保留的记录时位置停在它之前，不能结算。用尽重试后登记缺口，窗口从缺口之后重新计时，
// 不会一直等待（模型 Settle 的 pending 与 deadline）。
func TestLogHeldBlocksThenRestarts(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	r.register(t)
	r.missing(t)
	r.report(t, 6)
	r.tick(t, wf.Register)
	frame := r.normalize(t, r.arrive(t), true, nil)
	r.read(t, frame-1, nil)
	r.clk.Advance(10 * time.Second)
	r.expire(t)
	require.False(t, r.settle(t))
	require.Equal(t, "SOURCE_BACKLOG", r.reason(t))
	require.False(t, r.settle(t))

	require.NoError(t, r.sources.LoseFrames(t.Context(), 0, frame, frame, observe.GapDeadLetter, nil))
	r.read(t, frame, nil)
	require.False(t, r.settle(t), "跨越缺口的窗口不能按缺报告警")
	require.True(t, r.checkpoint(t).Snapshot.ResumedAt.Equal(r.logRow(t).PartitionGapEnd.Add(time.Microsecond)))
	row := r.logRow(t)
	require.Equal(t, frame, row.GapFirst)
	require.Equal(t, "DEAD_LETTER", row.GapReason)
	r.tick(t, wf.Register)
	r.clk.Advance(10*time.Second + clockMargin)
	r.expire(t)
	require.True(t, r.settle(t), "设备一直沉默，从缺口之后计满一个宽度仍要告警")
}

// 滚动升级时上一版本的副本读取遥测日志，本版本在 EVENTS 登记了别的设备的缺口。上一版本看到缺口就停止判断整个分区的窗口，
// 直接确认上报，只推进读者位置（模型 WindowGap 的 LoseOther）。它写进度行早于缺口，之后本版本又写过。
func TestLogLegacyReader(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	ctx := t.Context()
	r.register(t)
	r.missing(t)
	r.report(t, 6)
	r.tick(t, wf.Register)
	r.clk.Advance(time.Second)
	legacy := r.db.now()
	require.NoError(t, r.sources.transaction(ctx, func(tx *gorm.DB) error {
		return one(tx.Exec(`UPDATE rule_source_progress SET checked_at=?,updated_at=?
 WHERE tenant_id=? AND stream_name=? AND durable=?`, legacy, legacy, audit.PlatformTenantID, eventsName, deviceSource))
	}))
	r.clk.Advance(time.Second)
	require.NoError(t, r.sources.InspectSource(ctx, eventsName, deviceSource))
	require.NoError(t, r.sources.RecordSource(ctx, eventsName, deviceSource, []wf.SourceReceipt{{
		Sequence: 1, Lost: true, Owner: wf.SourceOwner{TenantID: r.tenant, DeviceID: uid()},
	}}))
	r.clk.Advance(time.Second)
	r.read(t, r.normalize(t, r.arrive(t), true, nil), nil)
	r.clk.Advance(7 * time.Second)
	r.expire(t)
	require.False(t, r.settle(t), "这台设备的上报已被上一版本确认")
	require.True(t, r.checkpoint(t).Snapshot.ResumedAt.Equal(legacy.Add(legacyWindow+time.Microsecond)))
}

// 认得出设备的帧按设备登记，同一租户在一个事务中写完，其他设备与整个分区不受影响。处理器整帧隔离时重复的设备只登记一次。
func TestLogLostDevices(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	r.register(t)
	r.missing(t)
	r.report(t, 6)
	r.tick(t, wf.Register)
	r.clk.Advance(time.Second)
	owners := make([]wf.SourceOwner, 0, 6)
	for range 2 {
		owners = append(owners, wf.SourceOwner{TenantID: r.tenant, DeviceID: uid()})
	}
	stranger := wf.SourceOwner{TenantID: uid(), DeviceID: uid()}
	owners = append(owners, stranger, owners[0], owners[1], stranger)
	frame := r.normalize(t, r.arrive(t), true, nil)
	require.NoError(t, r.sources.LoseFrames(t.Context(), 0, frame, frame, observe.GapIsolated, owners))
	r.read(t, frame, nil)
	row := r.logRow(t)
	require.True(t, row.PartitionGapEnd.IsZero())
	require.Equal(t, "ISOLATED", row.GapReason)
	for tenant, want := range map[string]int{r.tenant: 2, stranger.TenantID: 1} {
		var got struct{ Devices, Writes int }
		require.NoError(t, r.db.transaction(t.Context(), tenant, func(_ context.Context, tx *gorm.DB) error {
			return tx.Raw(`SELECT count(*) AS devices,count(DISTINCT xmin::text) AS writes
 FROM rule_device_gap WHERE tenant_id=? AND gap_end=?`, tenant, r.db.now().Add(clockMargin)).Scan(&got).Error
		}))
		require.Equal(t, want, got.Devices)
		require.Equal(t, 1, got.Writes)
	}
	r.clk.Advance(9 * time.Second)
	r.expire(t)
	require.True(t, r.settle(t), "没有丢数据的设备按原截止告警")
	require.True(t, r.checkpoint(t).Snapshot.ResumedAt.IsZero())
}

// 界限取两个来源中较晚的，状态窗口只看 EVENTS。
func TestLogGapBoundary(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	r.register(t)
	ctx := t.Context()
	r.compile(t, monitor())
	r.report(t, 12)
	require.NoError(t, r.sources.LoseFrames(ctx, 0, 2, 3, observe.GapFrameLost, nil))
	end := r.db.now().Add(clockMargin)
	q := wf.SourceWindow{
		DeviceID: r.cat.b.DeviceID, Source: re.Property,
		Input: wf.SourcePosition{Stream: logName, First: 4, Sequence: 4},
	}
	verify := func() time.Time {
		t.Helper()
		check, err := r.sources.VerifyWindow(ctx, q)
		require.NoError(t, err)
		return check.GapEnd
	}
	require.True(t, verify().Equal(end))
	q.Input = wf.SourcePosition{Stream: eventsName, First: 1, Sequence: 1}
	require.True(t, verify().Equal(end), "EVENTS 中的属性观测也不能越过遥测日志的缺口")
	q.Source = re.Status
	require.True(t, verify().IsZero(), "状态只来自 EVENTS")
	q.Input.Stream = logName
	_, err := r.sources.VerifyWindow(ctx, q)
	require.Error(t, err)
	q.Source, q.Input.Stream = re.Property, "TELEMETRY_1"
	_, err = r.sources.VerifyWindow(ctx, q)
	require.Error(t, err)
}

func TestLogRegistration(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	ctx := t.Context()
	r.missing(t)
	done, err := r.sources.RegisterLog(ctx)
	require.NoError(t, err)
	require.False(t, done, "名单中没有规则读者")
	found, err := r.sources.LogRegistered(ctx)
	require.NoError(t, err)
	require.False(t, found)

	// 登记前已有数据说明开关提前打开，从 0 或从末尾开始都会得出错误结论。
	require.NoError(t, r.sources.Telemetry.State.AddReader(ctx, telemetry.ReaderRule, 1))
	r.normalize(t, r.arrive(t), true, nil)
	_, err = r.sources.RegisterLog(ctx)
	require.ErrorIs(t, err, telemetry.ErrLost)
	found, err = r.sources.LogRegistered(ctx)
	require.NoError(t, err)
	require.False(t, found, "失败时整体回滚")

	r = newLogRig(t)
	r.missing(t)
	r.register(t)
	r.report(t, 6)
	r.register(t)
	found, err = r.sources.LogRegistered(ctx)
	require.NoError(t, err)
	require.True(t, found)

	// 没有启用遥测日志的副本无法核对新来源，必须拒绝结算，不能只看 EVENTS。
	r.tick(t, wf.Register)
	r.clk.Advance(10 * time.Second)
	r.expire(t)
	off := &Sources{Store: r.db, Bus: r.sources.Bus, Partitions: 1, Epoch: r.sources.Epoch}
	found, err = off.LogRegistered(ctx)
	require.NoError(t, err)
	require.True(t, found)
	r.engine.Coverage = off
	r.clk.Advance(time.Second)
	_, err = r.engine.TickTimers(ctx, r.tenant, wf.Settle, 8)
	require.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "%v", err)
	require.False(t, r.checkpoint(t).Snapshot.Active)
	r.engine.Coverage = r.sources
	require.True(t, r.settle(t))
}

// 同名重建后序号重新开始，旧位置不能为新日志背书。
func TestLogRebuiltIsSealed(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	ctx := t.Context()
	r.register(t)
	r.missing(t)
	r.report(t, 6)
	r.clk.Advance(3 * time.Minute)
	q := wf.SourceWindow{
		DeviceID: r.cat.b.DeviceID, Source: re.Property,
		Input: wf.SourcePosition{Stream: logName, First: 2, Sequence: 2},
	}
	require.NoError(t, r.sources.InspectSource(ctx, eventsName, deviceSource))
	_, err := r.sources.VerifyWindow(ctx, q)
	require.ErrorContains(t, err, "巡检")
	require.NoError(t, r.sources.InspectLog(ctx, 0))
	row := r.logRow(t)
	require.EqualValues(t, 1, row.Completed)
	require.Empty(t, row.GapReason, "裁剪与巡检不产生缺口")
	_, err = r.sources.VerifyWindow(ctx, q)
	require.NoError(t, err)

	js := r.sources.Bus.JetStream()
	require.NoError(t, js.DeleteStream(ctx, logName))
	_, err = js.CreateStream(ctx, mq.TelemetryStream(0, mq.StreamOptions{}))
	require.NoError(t, err)
	r.clk.Advance(time.Second)
	require.Error(t, r.sources.InspectLog(ctx, 0))
	require.Equal(t, sourceReplaced, r.logRow(t).GapReason)
	_, err = r.sources.VerifyWindow(ctx, q)
	require.Error(t, err)
	require.Error(t, r.sources.LoseFrames(ctx, 0, 1, 1, observe.GapFrameLost, nil))
	_, err = r.sources.RegisterLog(ctx)
	require.ErrorIs(t, err, telemetry.ErrLost, "同一来源代不能借重新登记解除封存")
	done, err := r.sources.RetireLog(ctx)
	require.NoError(t, err)
	require.True(t, done)
	require.Equal(t, sourceReplaced, r.logRow(t).GapReason, "当前来源代登记过，不归档")

	// 更换来源代后可以归档已封存的进度。
	next := r.disabled(idgen.New())
	require.NoError(t, r.sources.Telemetry.Journal.Release(ctx, r.claim))
	done, err = next.RetireLog(ctx)
	require.NoError(t, err)
	require.True(t, done)
	require.Equal(t, sourceRetired, r.logRow(t).GapReason)
}

// disabled 是没有启用遥测日志的副本。
func (r *logRig) disabled(epoch uuid.UUID) *Sources {
	return &Sources{Store: r.db, Bus: r.sources.Bus, Partitions: 1, Epoch: epoch}
}

// enabled 是以指定来源代启用遥测日志的副本。
func (r *logRig) enabled(t *testing.T, epoch uuid.UUID) *Sources {
	t.Helper()
	bus := r.sources.Bus
	records, err := telemetry.NewLog(bus, "processor", "test", epoch, 1)
	require.NoError(t, err)
	out := r.disabled(epoch)
	out.Telemetry = &TelemetryLog{
		Log: records, State: telemetry.NewState(bus, epoch), Journal: &journal.Journal{DB: r.db.DB, Epoch: epoch},
	}
	return out
}

// rebuild 模拟换代后的新环境，日志、重试流和状态存储都从空开始。
func (r *logRig) rebuild(t *testing.T) {
	t.Helper()
	ctx, js, opts := t.Context(), r.sources.Bus.JetStream(), mq.StreamOptions{}
	streams := mq.TelemetryStreams(1, opts, opts, opts, opts)
	for i := range streams {
		require.NoError(t, js.DeleteStream(ctx, streams[i].Name))
	}
	require.NoError(t, mq.EnsureStreams(ctx, js, streams...))
}

// follow 让规则使用新的来源，并从此刻开始新的状态段。
func (r *logRig) follow(t *testing.T, s *Sources) {
	t.Helper()
	r.clk.Advance(time.Millisecond)
	r.sources, r.claim, r.engine.Coverage = s, nil, s
	r.cat.b.StateEpoch, r.cat.b.ValidFrom = uid(), r.db.now()
	require.NoError(t, s.InspectSource(t.Context(), eventsName, deviceSource))
}

func (r *logRig) boundary(t *testing.T, s *Sources) time.Time {
	t.Helper()
	check, err := s.VerifyWindow(t.Context(), wf.SourceWindow{
		DeviceID: r.cat.b.DeviceID, Source: re.Property,
		Input: wf.SourcePosition{Stream: eventsName, First: 1, Sequence: 1},
	})
	require.NoError(t, err)
	return check.GapEnd
}

// 换代后不再启用遥测日志：换代前开始的窗口重新计时，之后只看 EVENTS，正常结算。
func TestLogRetired(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	ctx := t.Context()
	r.register(t)
	r.missing(t)
	r.report(t, 6)
	r.tick(t, wf.Register)
	require.NoError(t, r.sources.InspectLog(ctx, 0))
	checked := r.logRow(t).CheckedAt
	old, next := r.sources, r.disabled(idgen.New())
	for epoch, want := range map[uuid.UUID]bool{old.Epoch: true, uuid.Nil: true, next.Epoch: false} {
		found, err := r.disabled(epoch).LogRegistered(ctx)
		require.NoError(t, err)
		require.Equal(t, want, found, "没有配置来源代时按已登记处理")
	}

	// 旧来源代的副本仍持有分区，它登记的缺口还有用。
	_, err := next.RetireLog(ctx)
	require.ErrorContains(t, err, "等待它们退出")
	require.NoError(t, old.LoseFrames(ctx, 0, 1, 1, observe.GapFrameLost, nil))
	lostStart := r.logRow(t).GapStart
	require.NoError(t, old.Telemetry.Journal.Release(ctx, r.claim))
	r.clk.Advance(9 * time.Second)
	var group errgroup.Group
	for range 4 {
		group.Go(func() error {
			done, err := r.disabled(next.Epoch).RetireLog(ctx)
			if err == nil && !done {
				err = corrupt()
			}
			return err
		})
	}
	require.NoError(t, group.Wait())
	row := r.logRow(t)
	require.Equal(t, sourceRetired, row.GapReason)
	require.True(t, row.GapEnd.Equal(r.db.now().Add(clockMargin)))
	require.True(t, row.GapStart.Equal(lostStart), "沿用已登记的起点")
	require.True(t, row.CheckedAt.Equal(checked), "保留旧来源代最后一次核对的时刻")
	ended := row.GapEnd

	// 只归档一次，之后不再推后缺口的终点。
	r.clk.Advance(3 * time.Minute)
	done, err := next.RetireLog(ctx)
	require.NoError(t, err)
	require.True(t, done)
	require.True(t, r.logRow(t).GapEnd.Equal(ended))
	require.NoError(t, next.InspectSource(ctx, eventsName, deviceSource))
	require.True(t, r.boundary(t, next).Equal(ended), "归档后不要求近期巡检")

	// 迟迟没有退出的旧副本不能再更新进度，也不能据此结算。
	require.Error(t, old.LoseFrames(ctx, 0, 2, 2, observe.GapFrameLost, nil))
	require.Error(t, old.InspectLog(ctx, 0))
	_, err = old.VerifyWindow(ctx, wf.SourceWindow{
		DeviceID: r.cat.b.DeviceID, Source: re.Property,
		Input: wf.SourcePosition{Stream: logName, First: 2, Sequence: 2},
	})
	require.ErrorContains(t, err, "已归档")
	_, err = old.RegisterLog(ctx)
	require.ErrorIs(t, err, telemetry.ErrLost, "改回旧来源代也不能沿用归档的登记")

	r.engine.Coverage = next
	r.expire(t)
	require.False(t, r.settle(t), "换代前开始的窗口不能按缺报告警")
	require.True(t, r.checkpoint(t).Snapshot.ResumedAt.Equal(ended.Add(time.Microsecond)))
	// 重新计时后只等 EVENTS 的截点，旧日志的位置不再影响它，按缺报正常结算。
	r.tick(t, wf.Register)
	r.expire(t)
	require.True(t, r.settle(t))
}

// 换代后继续启用：进度换成新流，只保留归档缺口，新的窗口正常等待和结算。
func TestLogRenewed(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	ctx := t.Context()
	r.register(t)
	r.missing(t)
	r.report(t, 6)
	r.report(t, 7)
	r.tick(t, wf.Register)
	require.NoError(t, r.sources.InspectLog(ctx, 0))
	old := r.sources
	r.rebuild(t)
	next := r.enabled(t, idgen.New())
	require.NoError(t, next.Telemetry.State.AddReader(ctx, telemetry.ReaderRule, 1))
	_, err := next.RegisterLog(ctx)
	require.ErrorContains(t, err, "等待它们退出")
	require.EqualValues(t, 2, r.logRow(t).Completed)
	require.NoError(t, old.Telemetry.Journal.Release(ctx, r.claim))
	done, err := next.RetireLog(ctx)
	require.NoError(t, err)
	require.True(t, done)
	ended := r.logRow(t).GapEnd
	r.clk.Advance(time.Minute)
	register(t, next)
	row := r.logRow(t)
	b, err := next.Telemetry.Log.Bounds(ctx, mq.StreamTelemetry, 0)
	require.NoError(t, err)
	require.True(t, row.StreamSince.Equal(b.Created.Truncate(time.Microsecond)))
	require.Zero(t, row.Completed)
	require.Zero(t, row.TailSeq)
	require.Equal(t, sourceRenewed, row.GapReason)
	require.True(t, row.GapEnd.Equal(ended), "归档后只有 EVENTS 收到上报，登记时不必再推后")
	require.NoError(t, next.InspectLog(ctx, 0), "新流不会被当成重建而封存")

	// 没有退出的旧副本用旧位置核对新流，会把它误判为重建。
	require.Error(t, old.InspectLog(ctx, 0))
	require.Error(t, old.LoseFrames(ctx, 0, 1, 1, observe.GapFrameLost, nil))
	require.Equal(t, sourceRenewed, r.logRow(t).GapReason)
	_, err = old.VerifyWindow(ctx, wf.SourceWindow{
		DeviceID: r.cat.b.DeviceID, Source: re.Property,
		Input: wf.SourcePosition{Stream: logName, First: 3, Sequence: 3},
	})
	require.ErrorContains(t, err, "其他来源代")

	r.follow(t, next)
	require.True(t, r.boundary(t, next).Equal(ended))
	r.report(t, 6)
	r.tick(t, wf.Register)
	r.clk.Advance(10 * time.Second)
	raw := r.arrive(t)
	r.expire(t)
	require.False(t, r.settle(t), "新流中还有没处理的上报")
	require.Equal(t, "SOURCE_BACKLOG", r.reason(t))
	r.read(t, r.normalize(t, raw, true, nil), nil)
	require.True(t, r.settle(t))
}

// 上一版本归档的进度没有整个分区的界限，换成新流时按它的写入时刻补上，否则跨越归档的窗口会误报。
func TestLogRenewedFromLegacy(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	ctx := t.Context()
	r.register(t)
	r.clk.Advance(time.Second)
	legacy := r.db.now()
	require.NoError(t, r.sources.transaction(ctx, func(tx *gorm.DB) error {
		return one(tx.Exec(`UPDATE rule_source_progress SET gap_end=?,gap_reason=?,updated_at=?
 WHERE tenant_id=? AND stream_name=? AND durable=?`,
			legacy, sourceRetired, legacy, audit.PlatformTenantID, logName, deviceSource))
	}))
	r.rebuild(t)
	r.clk.Advance(time.Hour)
	next := r.enabled(t, idgen.New())
	register(t, next)
	r.follow(t, next)
	require.True(t, r.boundary(t, next).Equal(legacy.Add(legacyWindow)))
}

// 没有先归档就登记时，从旧登记最近一次核对到此刻补记缺口。两个副本同时登记只换一次流：
// 后登记的等到前一个完成后再读登记情况，否则会清掉读者刚登记的缺口。
func TestLogRenewedConcurrently(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	ctx := t.Context()
	r.register(t)
	checked := r.logRow(t).CheckedAt
	r.rebuild(t)
	epoch := idgen.New()
	first, second := r.enabled(t, epoch), r.enabled(t, epoch)
	require.NoError(t, first.Telemetry.State.AddReader(ctx, telemetry.ReaderRule, 1))
	r.clk.Advance(time.Minute)

	// 占住进度行，使三个操作按固定的次序排队。
	var group errgroup.Group
	queued := func(n int, step func() error) {
		t.Helper()
		group.Go(step)
		require.Eventually(t, func() bool {
			var waiting int
			err := r.db.DB.InTx(ctx, func(ctx context.Context) error {
				return r.db.DB.Conn(ctx).Raw(`SELECT count(*) FROM pg_stat_activity
 WHERE datname=current_database() AND wait_event_type='Lock'`).Scan(&waiting).Error
			}, db.TenantOptional())
			return err == nil && waiting == n
		}, 20*time.Second, 10*time.Millisecond)
	}
	registration := func(s *Sources) func() error {
		return func() error {
			done, err := s.RegisterLog(ctx)
			if err == nil && !done {
				err = corrupt()
			}
			return err
		}
	}
	require.NoError(t, r.sources.transaction(ctx, func(tx *gorm.DB) error {
		var row sourceRow
		if err := one(tx.Raw(progressQuery+" FOR UPDATE", audit.PlatformTenantID, logName, deviceSource).Scan(&row)); err != nil {
			return err
		}
		queued(1, registration(first))
		queued(2, func() error { return first.LoseFrames(ctx, 0, 7, 7, observe.GapFrameLost, nil) })
		queued(3, registration(second))
		return nil
	}))
	require.NoError(t, group.Wait())
	row := r.logRow(t)
	require.EqualValues(t, 7, row.GapFirst, "登记之后的缺口必须保留")
	require.EqualValues(t, 7, row.GapLast)
	require.True(t, row.GapStart.Equal(checked))
	require.True(t, row.GapEnd.Equal(r.db.now().Add(clockMargin)))
}

// 开关仍按旧来源代打开时，上报还在写入旧日志。只改了规则服务的来源代属于配置错误，归档会使窗口漏掉它们。
func TestLogRetireChecksSwitch(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	ctx := t.Context()
	r.register(t)
	set := func(epoch uuid.UUID, partitions string) {
		t.Helper()
		_, err := r.sources.Bus.JetStream().Publish(ctx, "$KV."+mq.BucketTelemetry+".switch",
			[]byte(`{"source_epoch":"`+epoch.String()+`","partitions":`+partitions+`}`))
		require.NoError(t, err)
	}
	next := r.disabled(idgen.New())
	set(r.sources.Epoch, "[0]")
	_, err := next.RetireLog(ctx)
	require.ErrorContains(t, err, "source_epoch")
	require.Empty(t, r.logRow(t).GapReason)
	set(r.sources.Epoch, "[]")
	done, err := next.RetireLog(ctx)
	require.NoError(t, err)
	require.True(t, done)
	require.Equal(t, sourceRetired, r.logRow(t).GapReason)

	// 新环境没有状态存储。
	require.NoError(t, r.sources.Bus.JetStream().DeleteStream(ctx, mq.StreamTelemetryState))
	done, err = next.RetireLog(ctx)
	require.NoError(t, err)
	require.True(t, done)
}

// flaky 使指定的上报在求值时单独失败，共享依赖保持正常。
type flaky struct {
	ws.Processor
	mid           string
	fails, failed atomic.Int64
}

func (f *flaky) Process(ctx context.Context, in wf.Input) (wf.CommitResult, error) {
	if in.Envelope.MID == f.mid && f.fails.Load() > 0 {
		f.fails.Add(-1)
		f.failed.Add(1)
		return wf.CommitResult{}, errorx.Internal(errorx.ReasonInternal, "单条失败")
	}
	return f.Processor.Process(ctx, in)
}

func (r *logRig) event(t *testing.T, value float64, raw uint64) (*eventv1.TelemetryRecord, string) {
	t.Helper()
	b, at, mid := &r.cat.b, timestamppb.New(r.db.now()), uid()
	body, err := proto.Marshal(&eventv1.DeviceEvent{
		Mid: mid, TenantId: r.tenant, DeviceId: b.DeviceID, ProductId: b.ProductID, EventTime: at, ReceiveTime: at,
		Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY,
		Payload: &eventv1.DeviceEvent_Property{Property: &eventv1.PropertyReport{
			ThingModelVersion: 1, SourceEpoch: r.sources.Telemetry.Journal.Epoch.String(),
			SourcePartition: new(uint32(1)), SourceSeq: int64(raw),
			Points: []*eventv1.PropertyPoint{{
				PropertyId: "temp", SampleTime: at, RuleEligible: new(true),
				Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_DoubleValue{DoubleValue: value}},
			}},
		}},
	})
	require.NoError(t, err)
	return &eventv1.TelemetryRecord{Event: body, Sequence: int64(raw)}, mid
}

// reader 是接在真实日志与数据库上的规则读者。
func (r *logRig) reader(t *testing.T, engine ws.Processor) (*telemetry.Reader, *ws.Frames) {
	t.Helper()
	l := r.sources.Telemetry
	frames := ws.NewFrames(ws.FrameOptions{
		Ingress: &ws.Ingress{Engine: engine, Partitions: 1}, Journal: r.sources,
		Dead: telemetry.NewDiverter(r.sources.Bus, l.Log, "rule"), Clock: clock.Real(),
		Logger: slog.New(slog.DiscardHandler),
		Full:   func() bool { return false }, Healthy: func(context.Context) error { return nil },
	})
	return telemetry.NewReader(l.Log, l.State, ws.ClaimJournal{Journal: l.Journal, Reset: frames.Reset},
		frames, nil, telemetry.ReaderOptions{Name: telemetry.ReaderRule, Owner: idgen.New()}), frames
}

func (r *logRig) push(t *testing.T, value float64) string {
	t.Helper()
	raw := r.arrive(t)
	rec, mid := r.event(t, value, raw)
	r.normalize(t, raw, true, &eventv1.TelemetryFrame{Records: []*eventv1.TelemetryRecord{rec}})
	return mid
}

func (r *logRig) position() uint64 {
	n, err := r.sources.Telemetry.Journal.Position(context.Background(), telemetry.ReaderRule, 0)
	if err != nil {
		return 0
	}
	return n
}

// 高温、低温、高温依次上报，低温首次求值失败。后面的高温必须等待低温先有结论，
// 否则允许乱序为 0 的持续窗口会把两次高温连成一段，到期后误告警（模型 Settle 的 queue）。
// 等待期间位置停在低温之前，读者退出后由接管者重读，次序不变。
func TestLogReaderKeepsDeviceOrder(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	r.register(t)
	r.compile(t, monitor())
	engine := &flaky{Processor: r.engine}
	engine.fails.Store(math.MaxInt64)
	r.push(t, 12)
	r.clk.Advance(5 * time.Second)
	engine.mid = r.push(t, 2)
	r.clk.Advance(4 * time.Second)
	r.push(t, 12)

	run := func(reader *telemetry.Reader) (stop func()) {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- reader.Run(ctx) }()
		return func() { cancel(); require.NoError(t, <-done) }
	}
	first, frames := r.reader(t, engine)
	stop := run(first)
	// 低温至少重试过一次，说明后面的高温已经读到并在排队。
	assert.Eventually(t, func() bool { return engine.failed.Load() >= 2 && r.position() == 1 },
		20*time.Second, 20*time.Millisecond)
	stop()
	require.EqualValues(t, 1, r.position(), "位置停在低温之前")
	require.Equal(t, r.db.now().Add(-9*time.Second), r.checkpoint(t).Snapshot.Start.UTC())
	held, err := frames.Settle(t.Context(), 0)
	require.NoError(t, err)
	require.Zero(t, held, "让出分区后不保留队列")

	engine.fails.Store(1)
	second, _ := r.reader(t, engine)
	stop = run(second)
	assert.Eventually(t, func() bool { return r.position() == 3 }, 20*time.Second, 50*time.Millisecond)
	stop()
	cp := r.checkpoint(t)
	require.Equal(t, r.db.now(), cp.Snapshot.Start.UTC(), "低温打断后从第二次高温重新计时")
	require.Zero(t, engine.fails.Load())
	require.Empty(t, r.logRow(t).GapReason)
	at, err := r.sources.Telemetry.State.ReaderPosition(t.Context(), telemetry.ReaderRule, 0)
	require.NoError(t, err)
	require.True(t, at.Served)
}

// 规则的死信重放经重试流交回规则服务，不登记未决，也不改变读者位置和缺口。
func TestLogReplay(t *testing.T) {
	t.Parallel()
	r := newLogRig(t)
	ctx := t.Context()
	r.register(t)
	r.compile(t, monitor())
	_, frames := r.reader(t, r.engine)
	l := r.sources.Telemetry
	retries, err := mq.NewConsumer(r.sources.Bus, (&telemetry.Retrier{
		Reader: telemetry.ReaderRule, Log: l.Log, Journal: l.Journal, Handler: frames,
		Divert: telemetry.NewDiverter(r.sources.Bus, l.Log, "rule"),
	}).Spec())
	require.NoError(t, err)
	rec, _ := r.event(t, 12, 1)
	msg, err := l.Log.BuildRetry(ctx, telemetry.ReaderRule, 0, 1, 1,
		[]*eventv1.TelemetryRetryItem{{Record: rec}})
	require.NoError(t, err)
	_, err = r.sources.Bus.JetStream().PublishMsg(ctx, msg)
	require.NoError(t, err)
	running, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- retries.Run(running) }()
	defer func() { cancel(); require.NoError(t, <-done) }()
	require.Eventually(t, func() bool {
		c, err := r.sources.Bus.JetStream().Consumer(ctx, mq.StreamTelemetryRetry, telemetry.RetryDurable(telemetry.ReaderRule))
		return err == nil && c.CachedInfo().AckFloor.Stream == 1
	}, 20*time.Second, 20*time.Millisecond)
	require.Equal(t, r.db.now(), r.checkpoint(t).Snapshot.Start.UTC())
	require.Zero(t, r.position())
	require.Empty(t, r.logRow(t).GapReason)
}
