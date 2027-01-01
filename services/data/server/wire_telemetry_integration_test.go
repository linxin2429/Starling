//go:build integration

package server

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/mq/telemetry/journal"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	dlqdata "github.com/linxin2429/Starling/services/data/internal/data/dlq"
)

// logRig 代替接入节点与处理器写入两级日志。
type logRig struct {
	*writerRig
	log   *telemetry.Log
	state *telemetry.State
	tail  telemetry.Tail
	raw   int64
	mark  uint64
}

func newLogRig(t *testing.T, r *writerRig) *logRig {
	t.Helper()
	epoch := uuid.MustParse(r.cfg.Writer.Ingest.SourceEpoch)
	records, err := telemetry.NewLog(r.conn, "processor", "it", epoch, 1)
	require.NoError(t, err)
	return &logRig{writerRig: r, log: records, state: telemetry.NewState(r.conn, epoch)}
}

// append 写入一个原始帧和对应的标准化帧，来源位置在标准化帧之后更新。
func (r *logRig) append(t *testing.T, outcomes []*eventv1.TelemetryOutcome, events ...mq.Event) uint64 {
	t.Helper()
	ctx := t.Context()
	ack, err := r.conn.JetStream().Publish(ctx, mq.TelemetryRawSubject(0), []byte{1})
	require.NoError(t, err)
	r.raw++
	require.EqualValues(t, r.raw, ack.Sequence)
	frame := &eventv1.TelemetryFrame{Outcomes: outcomes}
	count := max(len(events), 1)
	for i := range events {
		payload, ok := events[i].Payload.(*eventv1.DeviceEvent)
		require.True(t, ok)
		if p := payload.GetProperty(); p != nil {
			p.SourceEpoch, p.SourceSeq, p.SourcePartition = r.log.Epoch().String(), r.raw, new(uint32(1))
			for _, pt := range p.GetPoints() {
				pt.RuleEligible = new(true)
			}
		}
		body, err := proto.Marshal(payload)
		require.NoError(t, err)
		frame.Records = append(frame.Records, &eventv1.TelemetryRecord{Event: body, Sequence: r.raw, Index: int32(i)})
	}
	through := telemetry.Source{Sequence: r.raw, Index: int32(count - 1), Last: true}
	frame.Through = &eventv1.TelemetrySource{Sequence: through.Sequence, Index: through.Index, Last: true}
	r.tail, err = r.log.Append(ctx, 0, r.tail, frame)
	require.NoError(t, err)
	marked, err := r.state.SaveSourcePosition(ctx, 0, through, r.mark)
	require.NoError(t, err)
	r.mark = marked.Revision
	return r.tail.Sequence
}

func (r *logRig) scalar(ctx context.Context, t assert.TestingT, into any, query string, args ...any) {
	assert.NoError(t, r.pg.Migrator.InTx(db.WithTenant(ctx, r.tenant.String()), func(ctx context.Context) error {
		return r.pg.Migrator.Conn(ctx).Raw(query, args...).Scan(into).Error
	}))
}

// cut 等待覆盖指定原始帧的截点就绪，返回它的标准化日志目标。
func (r *logRig) cut(t *testing.T, raw int64) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var ready bool
		r.scalar(t.Context(), c, &ready, `SELECT EXISTS(SELECT 1 FROM ingest_checkpoint
 WHERE state='ready' AND cardinality(uplink)=2 AND uplink[2]>=? AND events[2]>=?)`, raw, r.tail.Sequence)
		assert.True(c, ready)
	}, 20*time.Second, 100*time.Millisecond)
}

// exhaust 把未决的次数记满，下一次重试直接收尾，不必等待全部退避。
func (r *logRig) exhaust(t *testing.T, reader string, frame uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		res := r.pg.Migrator.Conn(t.Context()).Exec(`UPDATE telemetry_open SET attempts=?
 WHERE reader=? AND frame_seq=? AND state='open'`, telemetry.MaxAttempts, reader, frame)
		return res.Error == nil && res.RowsAffected == 1
	}, 15*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		var state string
		r.scalar(t.Context(), t, &state, "SELECT state FROM telemetry_open WHERE reader=? AND frame_seq=?", reader, frame)
		return state == "closed"
	}, 15*time.Second, 50*time.Millisecond)
}

func TestWriterTelemetry(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	base := newWriterRig(t)
	base.activateWriter(t)
	base.cfg.Telemetry.Enabled = true
	o := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(ctx, base.conn.JetStream(), mq.TelemetryStreams(1, o, o, o, o)...))
	unit := base.run(t, "writer-log", conf.UnitWriter)
	base.ready(t)
	base.ensureModel(t, 1)
	base.readyCut(t, 0)
	r := newLogRig(t, base)

	// 名单写入之前不登记，也不影响就绪与现有链路。
	check := unit.app.Health()
	require.Eventually(t, func() bool { return check.Readiness(ctx).Up() }, 15*time.Second, 100*time.Millisecond)
	var logged int
	r.scalar(ctx, t, &logged, "SELECT count(*) FROM telemetry_reader")
	require.Zero(t, logged)
	for _, name := range []string{telemetry.ReaderTimeseries, telemetry.ReaderLatest} {
		require.NoError(t, r.state.AddReader(ctx, name, 1))
	}
	require.Eventually(t, func() bool {
		for _, name := range []string{telemetry.ReaderTimeseries, telemetry.ReaderLatest} {
			if at, err := r.state.ReaderPosition(ctx, name, 0); err != nil || !at.Served {
				return false
			}
		}
		return true
	}, 20*time.Second, 100*time.Millisecond, "登记后两个读者都应开始处理")

	at := time.Now().UTC().Truncate(time.Millisecond)
	good := r.property(at, rpm(17))
	event := r.event(at)
	event.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT
	event.Payload = &eventv1.DeviceEvent_Event{Event: &eventv1.EventReport{EventId: "alarm", Level: "info", ParamsJson: "{}"}}
	r.append(t, nil, good, r.deviceEvent(mq.EventTypeEvent, mq.CETypeEventReported, event))
	key := schema.Key{TenantID: r.tenant, ProductID: r.product}
	r.latest(t, 17, true) // 冷回填等待时序读者的位置，不等待 EVENTS 的消费进度。
	r.cut(t, 1)
	require.Equal(t, 1, r.rows(t, "iot_d30", r.stable()))
	require.Equal(t, 1, r.rows(t, "iot_d30", schema.MirrorTable("iot_d30", key).Stable))
	require.Equal(t, 1, r.rows(t, "iot_d30", schema.Events))

	// 上报使用的物模型版本 2 尚未同步，时序写入失败，最新值不受影响。隔离结论登记该租户的缺口。
	voltage := &eventv1.PropertyPoint{PropertyId: "voltage", Value: &eventv1.PropertyValue{
		Value: &eventv1.PropertyValue_IntValue{IntValue: 220},
	}}
	later := at.Add(time.Millisecond)
	ahead := r.property(later.Add(time.Millisecond), voltage)
	payload, ok := ahead.Payload.(*eventv1.DeviceEvent)
	require.True(t, ok)
	payload.GetProperty().ThingModelVersion = 2
	failed := r.append(t, []*eventv1.TelemetryOutcome{{
		Sequence: 2, Index: 2, Conclusion: eventv1.TelemetryOutcome_CONCLUSION_ISOLATED, TenantId: r.tenant.String(),
	}}, r.property(later, rpm(18)), ahead)
	r.latest(t, 18, true)
	require.Eventually(t, func() bool { return r.rows(t, "iot_d30", r.stable()) == 2 }, 10*time.Second, 100*time.Millisecond)
	var premature int
	r.scalar(ctx, t, &premature, "SELECT count(*) FROM ingest_checkpoint WHERE state='ready' AND uplink[2]>=2")
	require.Zero(t, premature, "未决关闭之前截点不能就绪")
	r.exhaust(t, telemetry.ReaderTimeseries, failed)
	r.cut(t, 2)
	gaps := func() (out []string) {
		r.scalar(ctx, t, &out, `SELECT (watermarks->>'stream')||'/'||state||'/'||cause FROM coverage_gap ORDER BY 1`)
		return out
	}
	require.Equal(t, []string{"TELEMETRY_0/open/missing", "TELEMETRY_RAW_0/open/missing"}, gaps())

	// 裁剪删除已处理的帧，标准化日志保留末帧。
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		raw, err := r.log.Bounds(ctx, mq.StreamTelemetryRaw, 0)
		assert.NoError(c, err)
		assert.EqualValues(c, 3, raw.First)
		standard, err := r.log.Bounds(ctx, mq.StreamTelemetry, 0)
		assert.NoError(c, err)
		assert.Equal(c, failed, standard.First)
		assert.Equal(c, failed, standard.Last)
	}, 15*time.Second, 100*time.Millisecond)

	// 发布新列之后重放，只写回时序读者。写成功后缺口由检查点核实，不直接结案。
	r.products.version.Store(2)
	r.ensureModel(t, 2)
	api := &wiring{app: unit.app, cfg: &r.cfg, mq: r.conn, db: r.pg.App}
	rules, err := api.replayOptions()
	require.NoError(t, err)
	letters := dlqdata.NewStream(r.conn, mq.NewPublisher(r.conn, mq.PublisherOptions{Service: conf.Name}), rules)
	letter, err := letters.Next(ctx, "data."+telemetry.ReaderTimeseries, 1)
	require.NoError(t, err)
	require.NoError(t, letter.CheckReplay())
	require.True(t, letter.Direct)
	duplicate, err := letters.Publish(ctx, letter, 1)
	require.NoError(t, err)
	require.False(t, duplicate)
	require.Eventually(t, func() bool { return r.rows(t, "iot_d30", r.stable()) == 3 }, 15*time.Second, 100*time.Millisecond)
	require.Eventually(t, func() bool {
		return slices.Contains(gaps(), "TELEMETRY_0/repair/write") || slices.Contains(gaps(), "TELEMETRY_0/resolved/write")
	}, 25*time.Second, 200*time.Millisecond, "重放写成功后由检查点核实缺口")
	require.Contains(t, gaps(), "TELEMETRY_RAW_0/open/missing", "隔离的信封没有写入，缺口保持打开")

	// 重启后从已提交的位置继续，不重复登记。登记过的来源不能只关闭配置。
	unit.stop()
	next := r.append(t, nil, r.property(at.Add(5*time.Millisecond), rpm(19)))
	cfg := r.cfg
	r.cfg.Telemetry.Enabled = false
	_, err = r.start(t)
	require.ErrorContains(t, err, "telemetry.enabled")
	r.cfg = cfg
	r.run(t, "writer-log-2", conf.UnitWriter)
	r.latest(t, 19, true)
	r.cut(t, 3)
	require.EqualValues(t, 3, next)
	require.Equal(t, 4, r.rows(t, "iot_d30", r.stable()))

	_, err = (&logUnit{log: r.log}).empty(ctx)
	require.ErrorContains(t, err, "登记前已有内容")
	r.strays(t, unit.app)
}

// strays 核对重试消息丢失的未决被关闭，消息仍在或未满一小时的保持打开。
func (r *logRig) strays(t *testing.T, a *app.App) {
	t.Helper()
	ctx := t.Context()
	const reader = "stray-it"
	kept, err := r.conn.JetStream().Publish(ctx, mq.TelemetryRetrySubject(reader, 0), []byte{1})
	require.NoError(t, err)
	other, err := r.conn.JetStream().Publish(ctx, mq.TelemetryRetrySubject("other-it", 0), []byte{1})
	require.NoError(t, err)
	for frame, row := range map[int64]struct {
		retry uint64
		age   int
	}{1: {kept.Sequence, 2}, 2: {other.Sequence, 2}, 3: {other.Sequence + 100, 2}, 4: {other.Sequence + 100, 0}} {
		res := r.pg.Migrator.Conn(ctx).Exec(`INSERT INTO telemetry_open
 (id,source_epoch,reader,log_partition,frame_seq,state,retry_seq,tenants,created_at)
 VALUES (?,?,?,0,?,'open',?,ARRAY[?::uuid],now()-?*interval '1 hour')`,
			idgen.New(), r.log.Epoch(), reader, frame, row.retry, r.tenant, row.age)
		require.NoError(t, res.Error)
	}
	u := &logUnit{app: a, conn: r.conn, journal: &journal.Journal{DB: r.pg.Writer, Epoch: r.log.Epoch()}}
	var frames []uint64
	require.NoError(t, u.closeStrays(ctx, &logReader{
		name: reader,
		missing: func(_ context.Context, s *telemetry.Stray) error {
			assert.Equal(t, []uuid.UUID{r.tenant}, s.Tenants)
			frames = append(frames, s.Record.Frame)
			return nil
		},
	}))
	slices.Sort(frames)
	require.Equal(t, []uint64{2, 3}, frames)
}

func (r *writerRig) start(t *testing.T) (*Handle, error) {
	t.Helper()
	cfg := r.cfg
	cfg.Units = []string{conf.UnitWriter}
	cfg.App.InstanceID = "writer-refused"
	return New(t.Context(), &cfg)
}
