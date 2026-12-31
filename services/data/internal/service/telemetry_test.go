package service

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/latest"
)

// frameRig 组装时序读者及其依赖的替身，日志只有一个分区，来源分区因此为 1。
type frameRig struct {
	t        *testing.T
	frames   *StoreFrames
	metrics  *recordedMetrics
	outcomes func(m *ingest.Message) ingest.Result
	writes   int
	paused   bool

	steps     []string
	incidents []coverage.Incident
	rejected  int
	evidence  error
	closed    []telemetry.Record
	repaired  map[uuid.UUID]uuid.UUID
}

func newFrameRig(t *testing.T) *frameRig {
	t.Helper()
	v, err := protovalidate.New()
	require.NoError(t, err)
	r := &frameRig{t: t, metrics: &recordedMetrics{}, repaired: make(map[uuid.UUID]uuid.UUID)}
	r.outcomes = func(*ingest.Message) ingest.Result { return ingest.Result{Outcome: ingest.Written} }
	epoch := idgen.New()
	progress := &Progress{Clock: clock.Real(), Epoch: epoch, Journal: r, Evidence: r, Metrics: &proofFailures{}}
	progress.Receipts.Partitions = 1
	progress.Pause = func() { r.paused = true }
	r.frames = &StoreFrames{
		Consumers: Consumers{
			Decoder: Decoder{Partitions: 1, Validator: v, SourceEpoch: epoch},
			Clock:   clock.Real(), Metrics: r.metrics, Progress: progress,
		},
		Writer: r, Paused: func() bool { return r.paused }, Journal: r, Signal: new(WriteSignal),
		Repaired: func(_ context.Context, tenant, incident uuid.UUID) error {
			r.repaired[incident] = tenant
			return nil
		},
	}
	return r
}

func (r *frameRig) Write(_ context.Context, messages []ingest.Message) []ingest.Result {
	r.writes++
	out := make([]ingest.Result, len(messages))
	for i := range messages {
		if err := messages[i].Invalid; err != nil {
			out[i] = ingest.Result{Outcome: ingest.Invalid, Err: err}
			continue
		}
		out[i] = r.outcomes(&messages[i])
	}
	return out
}

func (r *frameRig) Confirm(context.Context, []coverage.Completion) (int, bool, error) {
	r.t.Error("遥测日志不逐条确认序号")
	return 0, false, nil
}

func (r *frameRig) Reject(context.Context, int) error {
	r.rejected++
	r.steps = append(r.steps, "reject")
	return r.evidence
}

func (r *frameRig) Observe(context.Context, uuid.UUID, []coverage.Observation) error { return nil }

func (r *frameRig) RetainRaw(context.Context, uuid.UUID, map[uuid.UUID]time.Time) error {
	r.steps = append(r.steps, "retain")
	return r.evidence
}

func (r *frameRig) RecordGap(_ context.Context, g coverage.Incident) error {
	if r.evidence != nil {
		return r.evidence
	}
	require.True(r.t, g.Valid())
	r.steps = append(r.steps, "gap/"+g.Cause)
	r.incidents = append(r.incidents, g)
	return nil
}

func (r *frameRig) Close(_ context.Context, record telemetry.Record) error {
	r.steps = append(r.steps, "close")
	r.closed = append(r.closed, record)
	return nil
}

// record 构造一条属性记录，edit 可修改载荷，返回记录与事件。
func (r *frameRig) record(seq int64, edit func(*eventv1.DeviceEvent)) (*eventv1.TelemetryRecord, *eventv1.DeviceEvent) {
	r.t.Helper()
	_, ev, _ := reportFixture(r.t)
	p := ev.GetProperty()
	p.SourceEpoch, p.SourcePartition, p.SourceSeq = r.frames.Progress.Epoch.String(), new(uint32(1)), seq
	p.GetPoints()[0].RuleEligible, p.GetPoints()[0].SampleTime = new(true), ev.GetReceiveTime()
	if edit != nil {
		edit(ev)
	}
	raw, err := proto.Marshal(ev)
	require.NoError(r.t, err)
	return &eventv1.TelemetryRecord{Event: raw, Sequence: seq}, ev
}

func (r *frameRig) event(seq int64) (*eventv1.TelemetryRecord, *eventv1.DeviceEvent) {
	r.t.Helper()
	return r.record(seq, func(ev *eventv1.DeviceEvent) {
		ev.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT
		ev.Payload = &eventv1.DeviceEvent_Event{Event: &eventv1.EventReport{EventId: "alarm", Level: "info", ParamsJson: "{}"}}
	})
}

func frameOf(seq uint64, records ...*eventv1.TelemetryRecord) telemetry.Frame {
	return telemetry.Frame{Sequence: seq, Written: time.Now(), TelemetryFrame: &eventv1.TelemetryFrame{Records: records}}
}

func retryOf(frame uint64, replay int, index []int32, records ...*eventv1.TelemetryRecord) *telemetry.Retry {
	out := &telemetry.Retry{Replay: replay, Record: telemetry.Record{Reader: telemetry.ReaderTimeseries, Frame: frame}}
	for i, v := range records {
		out.Items = append(out.Items, &eventv1.TelemetryRetryItem{Index: index[i], Record: v})
	}
	return out
}

// 个别记录失败时其余记录照常写入，隔离结论只影响能识别的租户。
func TestStoreFramesIsolatesFailures(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newFrameRig(t)
		good, _ := r.record(3, nil)
		event, _ := r.event(3)
		moved, movedEvent := r.record(4, nil)
		moved.Sequence = 5
		old, oldEvent := r.record(4, func(ev *eventv1.DeviceEvent) { ev.GetProperty().SourcePartition = new(uint32(0)) })
		slow, slowEvent := r.record(6, nil)
		broken := &eventv1.TelemetryRecord{Event: []byte("损坏"), Sequence: 6}
		attempts := 0
		r.outcomes = func(m *ingest.Message) ingest.Result {
			if m.Mid.String() == slowEvent.GetMid() {
				attempts++
				return ingest.Result{Outcome: ingest.Retry, Err: errors.New("单条失败")}
			}
			return ingest.Result{Outcome: ingest.Written}
		}
		second := frameOf(8, broken, slow)
		tenant := idgen.New()
		second.Outcomes = []*eventv1.TelemetryOutcome{
			{Sequence: 5, Index: 1, Conclusion: eventv1.TelemetryOutcome_CONCLUSION_ISOLATED, TenantId: tenant.String()},
			{Sequence: 5, Index: 2, Conclusion: eventv1.TelemetryOutcome_CONCLUSION_ISOLATED, TenantId: tenant.String()},
			{Sequence: 5, Index: 3, Conclusion: eventv1.TelemetryOutcome_CONCLUSION_REJECTED, TenantId: tenant.String()},
			{Sequence: 6, Conclusion: eventv1.TelemetryOutcome_CONCLUSION_FRAME_ISOLATED},
		}
		frames := []telemetry.Frame{frameOf(7, good, event, moved, old), second, {Sequence: 9, Corrupt: true}}
		got, err := r.frames.Handle(t.Context(), 0, frames)
		require.NoError(t, err)
		require.Len(t, got, 3)
		require.Len(t, got[0], 2)
		require.Equal(t, 2, got[0][0].Index)
		require.Equal(t, uuid.MustParse(movedEvent.GetTenantId()), got[0][0].TenantID)
		require.True(t, got[0][0].Permanent, "内容非法，重试没有意义")
		require.Equal(t, 3, got[0][1].Index)
		require.Equal(t, uuid.MustParse(oldEvent.GetTenantId()), got[0][1].TenantID)
		require.Equal(t, []telemetry.Failure{
			{Index: 0, Permanent: true}, {Index: 1, TenantID: uuid.MustParse(slowEvent.GetTenantId())},
		}, got[1])
		require.Empty(t, got[2])
		require.Equal(t, writeAttempts, attempts)
		require.True(t, r.frames.Signal.Take())
		require.False(t, r.frames.Signal.Take())

		require.Equal(t, 2, r.rejected, "整帧隔离与损坏的帧影响整个分区")
		require.Len(t, r.incidents, 2)
		require.NotEqual(t, r.incidents[0].IncidentID, r.incidents[1].IncidentID)
		for _, g := range r.incidents {
			require.Equal(t, tenant, g.TenantID)
			require.Equal(t, "TELEMETRY_RAW_0", g.Stream)
			require.EqualValues(t, 5, g.Sequence)
			require.Equal(t, "missing", g.Cause)
		}
		before := slices.Clone(r.incidents)
		require.NoError(t, r.frames.conclude(t.Context(), 0, &second))
		require.Equal(t, before[0].IncidentID, r.incidents[2].IncidentID, "重读时编号不变")
		require.NoError(t, r.frames.Lost(t.Context(), 0, 3, 9))
		require.Equal(t, 4, r.rejected)
	})
}

// 解码时的缺陷只影响这一条，不能挡住分区，也不能让进程退出。
func TestStoreFramesContainsDecodePanic(t *testing.T) {
	t.Parallel()
	r := newFrameRig(t)
	first, _ := r.record(1, nil)
	second, _ := r.record(2, nil)
	var logged bytes.Buffer
	r.frames.Decoder.Validator = nil // 校验时解引用空指针
	r.frames.Logger = slog.New(slog.NewTextHandler(&logged, nil))
	got, err := r.frames.Handle(t.Context(), 0, []telemetry.Frame{frameOf(1, first, second)})
	require.NoError(t, err)
	require.Len(t, got[0], 2)
	for i, v := range got[0] {
		require.Equal(t, i, v.Index, "死信须对应出错的那条记录")
		require.True(t, v.Permanent)
		require.NotEqual(t, uuid.Nil, v.TenantID, "已识别的租户要保留，否则缺口会扩大到整个分区")
	}
	require.Contains(t, logged.String(), "decodeRecord")
	require.Contains(t, logged.String(), "index=1")
}

// 依赖故障时返回错误，读者停在原处，不产生失败记录。
func TestStoreFramesWaitsForDependency(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newFrameRig(t)
		good, _ := r.record(1, nil)
		frames := []telemetry.Frame{frameOf(1, good)}
		r.paused = true
		_, err := r.frames.Handle(t.Context(), 0, frames)
		require.ErrorIs(t, err, errPaused)
		_, err = r.frames.Retry(t.Context(), retryOf(1, 0, []int32{0}, good))
		require.ErrorIs(t, err, errPaused)
		require.Zero(t, r.writes, "暂停时不访问依赖")
		r.paused = false

		// 整体故障时没有任何写入成功，无论持续多久都原地等待。
		r.outcomes = func(*ingest.Message) ingest.Result {
			return ingest.Result{Outcome: ingest.Held, Err: ingest.ErrUnavailable}
		}
		for range 4 * suspectRounds {
			_, err = r.frames.Handle(t.Context(), 0, frames)
			require.ErrorIs(t, err, errPaused)
			require.ErrorIs(t, err, ingest.ErrUnavailable)
		}
		require.False(t, r.frames.Signal.Take())

		r.outcomes = func(*ingest.Message) ingest.Result { return ingest.Result{Outcome: ingest.Written} }
		got, err := r.frames.Handle(t.Context(), 0, frames)
		require.NoError(t, err)
		require.Equal(t, [][]telemetry.Failure{nil}, got)
		require.Empty(t, r.frames.trouble)

		// 证据库不可用时暂停，结论登记之前不能推进位置。
		r.evidence = errors.New("数据库不可用")
		lost := frameOf(2)
		lost.Outcomes = []*eventv1.TelemetryOutcome{{Sequence: 1, Conclusion: eventv1.TelemetryOutcome_CONCLUSION_FRAME_ISOLATED}}
		_, err = r.frames.Handle(t.Context(), 0, []telemetry.Frame{lost})
		require.ErrorIs(t, err, errPaused)
		require.ErrorIs(t, err, r.evidence)
		require.True(t, r.paused)
	})
}

// 一条记录反复触发熔断、其余写入却成功时，转存它，不能让整个分区停住。
func TestStoreFramesSuspectsRecord(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newFrameRig(t)
		good, _ := r.record(1, nil)
		bad, badEvent := r.record(1, nil)
		r.outcomes = func(m *ingest.Message) ingest.Result {
			if m.Mid.String() == badEvent.GetMid() {
				return ingest.Result{Outcome: ingest.Held, Err: ingest.ErrUnavailable}
			}
			return ingest.Result{Outcome: ingest.Written}
		}
		frames := []telemetry.Frame{frameOf(1, good, bad)}
		for range suspectRounds - 1 {
			_, err := r.frames.Handle(t.Context(), 0, frames)
			require.ErrorIs(t, err, errPaused)
		}
		got, err := r.frames.Handle(t.Context(), 0, frames)
		require.NoError(t, err)
		require.Len(t, got[0], 1)
		require.Equal(t, 1, got[0][0].Index)

		// 重试时只有这一条，依据是同一时期其他帧的写入成功。
		retry := retryOf(1, 0, []int32{1}, bad)
		other := []telemetry.Frame{frameOf(5, good)}
		for range suspectRounds - 1 {
			_, err := r.frames.Retry(t.Context(), retry)
			require.ErrorIs(t, err, errPaused)
			_, err = r.frames.Handle(t.Context(), 0, other)
			require.NoError(t, err)
		}
		failed, err := r.frames.Retry(t.Context(), retry)
		require.NoError(t, err)
		require.Equal(t, []int{0}, failed, "计入一次尝试，最终会用尽次数")
	})
}

// 不再重试时为每个租户登记缺口，由调用方随后关闭未决；重放成功后转为等待检查点核实。
func TestStoreFramesRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newFrameRig(t)
		a, first := r.record(1, nil)
		b, second := r.event(2)
		retry := retryOf(9, 0, []int32{0, 4}, a, b)
		r.outcomes = func(m *ingest.Message) ingest.Result {
			if m.Mid.String() == second.GetMid() {
				return ingest.Result{Outcome: ingest.Retry, Err: errors.New("单条失败")}
			}
			return ingest.Result{Outcome: ingest.Written}
		}
		failed, err := r.frames.Retry(t.Context(), retry)
		require.NoError(t, err)
		require.Equal(t, []int{1}, failed)
		require.Equal(t, 1, r.writes, "重试流自身控制次数，不在本地重复")

		r.evidence = errors.New("数据库不可用")
		require.ErrorIs(t, r.frames.Abandon(t.Context(), retry, retry.Items), r.evidence)
		r.evidence = nil
		require.NoError(t, r.frames.Abandon(t.Context(), retry, retry.Items))
		require.Equal(t, []string{"gap/missing", "gap/missing"}, r.steps)
		require.Equal(t, coverage.RawGap|coverage.MirrorGap, r.incidents[0].Sources)
		require.Equal(t, coverage.RawGap, r.incidents[1].Sources)
		require.Equal(t, "TELEMETRY_0", r.incidents[0].Stream)
		require.EqualValues(t, 9, r.incidents[0].Sequence)
		require.Less(t, r.incidents[0].End.Sub(r.incidents[0].Start), time.Second, "能解码时只影响该时段")

		replay := retryOf(9, 1, []int32{4}, b)
		require.NoError(t, r.frames.Replayed(t.Context(), replay))
		require.Equal(t, map[uuid.UUID]uuid.UUID{r.incidents[1].IncidentID: uuid.MustParse(second.GetTenantId())}, r.repaired)
		require.Empty(t, r.closed)

		// 主体无法识别的记录影响整个分区。重试消息丢失时按涉及的租户登记。
		broken := retryOf(10, 0, []int32{0}, &eventv1.TelemetryRecord{Event: []byte("损坏"), Sequence: 1})
		require.NoError(t, r.frames.Abandon(t.Context(), broken, broken.Items))
		require.Equal(t, 1, r.rejected)
		r.incidents = nil
		stray := &telemetry.Stray{Record: broken.Record, Open: telemetry.Open{Tenants: []uuid.UUID{uuid.MustParse(first.GetTenantId())}}}
		require.NoError(t, r.frames.Missing(t.Context(), stray))
		require.Len(t, r.incidents, 1)
		require.Greater(t, r.incidents[0].End.Sub(r.incidents[0].Start), 1000*24*time.Hour)
		require.Equal(t, []telemetry.Record{broken.Record}, r.closed)
	})
}

// 部分过期与缺少资格的记录已经写入，不重试，但须登记缺口。下界先于缺口保存。
func TestStoreFramesPartialResults(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newFrameRig(t)
		partial, partialEvent := r.record(1, func(ev *eventv1.DeviceEvent) {
			p := ev.GetProperty()
			p.Points = append(p.Points, proto.CloneOf(p.GetPoints()[0]))
			p.GetPoints()[1].PropertyId = "Humidity"
		})
		whole, wholeEvent := r.record(1, nil)
		legacy, _ := r.record(1, func(ev *eventv1.DeviceEvent) { ev.GetProperty().GetPoints()[0].RuleEligible = nil })
		r.outcomes = func(m *ingest.Message) ingest.Result {
			switch m.Mid.String() {
			case partialEvent.GetMid(), wholeEvent.GetMid():
				return ingest.Result{Outcome: ingest.Expired, Discarded: 1, RawThrough: time.Now()}
			}
			return ingest.Result{Outcome: ingest.Written, Mirror: true}
		}
		got, err := r.frames.Handle(t.Context(), 0, []telemetry.Frame{frameOf(1, partial, whole, legacy)})
		require.NoError(t, err)
		require.Empty(t, got[0])
		require.Equal(t, []string{"retain", "gap/retention", "gap/upgrade"}, r.steps)
		require.Equal(t, coverage.MirrorGap, r.incidents[1].Sources)
	})
}

// 最新值读者只处理属性，触发回填的位置为标准化日志的帧序号。
func TestLatestFrames(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newFrameRig(t)
		breaker := circuit.New(circuit.Options{Clock: clock.Real(), Failures: 100, Window: time.Second})
		store := &latestStore{failures: map[uuid.UUID]error{}}
		metrics := new(recordedMetrics)
		l := LatestFrames{Journal: r, Consumers: Consumers{
			Decoder: r.frames.Decoder, Clock: clock.Real(), Metrics: metrics, Valkey: breaker,
			Latest: latest.New(latest.Config{}, latest.Dependencies{Store: store, Valkey: breaker}),
		}}
		records := make([]*eventv1.TelemetryRecord, 0, mergeBatch+1)
		for range mergeBatch + 1 {
			v, _ := r.record(1, nil)
			records = append(records, v)
		}
		event, _ := r.event(2)
		bad, badEvent := r.record(2, nil)
		store.failures[uuid.MustParse(badEvent.GetDeviceId())] = errors.New("单键失败")
		frames := []telemetry.Frame{
			frameOf(4, records...),
			{Sequence: 5, Corrupt: true},
			frameOf(6, event, &eventv1.TelemetryRecord{Event: []byte("损坏")}, bad),
		}
		got, err := l.Handle(t.Context(), 0, frames)
		require.NoError(t, err)
		require.Empty(t, got[0])
		require.Empty(t, got[1])
		require.Len(t, got[2], 2)
		index := []int{got[2][0].Index, got[2][1].Index}
		slices.Sort(index)
		require.Equal(t, []int{1, 2}, index)
		for _, f := range got[2] {
			require.Equal(t, f.Index == 1, f.Permanent, "只有内容非法的不再重试")
		}
		require.Len(t, store.applied, mergeBatch+1+writeAttempts, "只重试失败的一条")
		assert.Equal(t, "TELEMETRY_0", store.applied[0].Stream)
		assert.EqualValues(t, 4, store.applied[0].Sequence)

		failed, err := l.Retry(t.Context(), retryOf(6, 0, []int32{2}, bad))
		require.NoError(t, err)
		require.Equal(t, []int{0}, failed)
		record := retryOf(6, 0, []int32{2}, bad)
		require.NoError(t, l.Abandon(t.Context(), record, record.Items))
		require.Empty(t, r.closed)
		require.NoError(t, l.Missing(t.Context(), &telemetry.Stray{Record: record.Record}))
		require.Equal(t, []telemetry.Record{record.Record}, r.closed)
		require.NoError(t, l.Replayed(t.Context(), record))
		require.NoError(t, l.Lost(t.Context(), 0, 1, 2))
		require.Len(t, r.closed, 1)
		require.Empty(t, r.incidents, "缺口由时序读者登记")

		breaker.Trip()
		applied := len(store.applied)
		_, err = l.Handle(t.Context(), 0, frames)
		require.ErrorIs(t, err, errPaused)
		_, err = l.Retry(t.Context(), record)
		require.ErrorIs(t, err, errPaused)
		require.Len(t, store.applied, applied, "熔断打开时不访问依赖")
	})
}

type panicValidator struct{ protovalidate.Validator }

func (panicValidator) Validate(proto.Message, ...protovalidate.ValidationOption) error {
	panic("缺陷")
}

// 使写入侧 panic 的记录进入死信后还会被查看和重放，此时只能判为不合法，不能使整页查询失败。
func TestValidateDLQRecordContainsPanic(t *testing.T) {
	t.Parallel()
	r := newFrameRig(t)
	v, ev := r.record(1, nil)
	d := r.frames.Decoder
	msg, _, err := telemetry.Expand(0, d.Partitions, v)
	require.NoError(t, err)
	from := ev.GetReceiveTime().AsTime().Add(-time.Hour)
	require.True(t, d.ValidateDLQRecord(0, v, msg.Subject, r.frames.Progress.Epoch, from))
	d.Validator = panicValidator{}
	require.False(t, d.ValidateDLQRecord(0, v, msg.Subject, r.frames.Progress.Epoch, from))
}
