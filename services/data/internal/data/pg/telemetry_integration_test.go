//go:build integration

package pg_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/mq/telemetry/journal"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/latest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

// logWindow 模拟两条链路的流尾和处理器位置，按检查点要求的布局返回取样。
type logWindow struct {
	t         *testing.T
	d         *testutil.DB
	j         *pg.Journal
	b         *proof.Baseline
	created   []pg.LogStreams
	tails     map[string]int64
	processed []int64
	// before 在每次取样前调用，n 是本轮第几次取样。
	before func(n int)
	calls  int
}

func newLogWindow(t *testing.T, d *testutil.DB) *logWindow {
	t.Helper()
	j, b := newJournal(t, d)
	j.Clock = clock.Real()
	at := time.Now().UTC().Truncate(time.Microsecond)
	return &logWindow{
		t: t, d: d, j: j, b: b, tails: map[string]int64{}, processed: make([]int64, 2),
		created: []pg.LogStreams{{Raw: at, Standard: at.Add(time.Second)}, {Raw: at.Add(2 * time.Second), Standard: at}},
	}
}

func (w *logWindow) Sample(_ context.Context, logs bool) (coverage.Sample, error) {
	w.calls++
	if w.before != nil {
		w.before(w.calls)
	}
	s := coverage.Sample{At: w.j.Clock.Now()}
	s.Digest[0], s.Leadership[0] = 7, 8
	add := func(name string, created time.Time) int64 {
		s.Tracks = append(s.Tracks, coverage.Track{
			Stream: name, CreatedAt: created, Digest: s.Digest, Consumers: []byte("[]"), Tail: w.tails[name],
		})
		return w.tails[name]
	}
	for p := range w.b.Uplink {
		s.Uplink = append(s.Uplink, add(w.b.Uplink[p].Name, w.b.Uplink[p].CreatedAt))
		s.Events = append(s.Events, add(w.b.Events[p].Name, w.b.Events[p].CreatedAt))
	}
	s.Retry = add(w.b.ScriptRetry.Name, w.b.ScriptRetry.CreatedAt)
	if logs {
		s.Processed = slices.Clone(w.processed)
		for p, c := range w.created {
			s.Uplink = append(s.Uplink, add(mq.PartitionStreamName(mq.StreamTelemetryRaw, p), c.Raw))
			s.Events = append(s.Events, add(mq.PartitionStreamName(mq.StreamTelemetry, p), c.Standard))
		}
	}
	return s, nil
}

func (w *logWindow) round() coverage.Round {
	w.t.Helper()
	w.calls = 0
	r, err := w.j.Round(w.t.Context(), w)
	require.NoError(w.t, err)
	return r
}

type cutState struct {
	ID             uuid.UUID
	State          string
	Uplink, Events string
}

// cut 返回最近一个截点，或指定截点的当前阶段。
func (w *logWindow) cut(id uuid.UUID) cutState {
	w.t.Helper()
	var out cutState
	const query = `SELECT id,state,uplink::text AS uplink,COALESCE(events::text,'') AS events FROM ingest_checkpoint
 WHERE ?::uuid IN (id,'00000000-0000-0000-0000-000000000000') ORDER BY cut_at DESC LIMIT 1`
	require.NoError(w.t, w.d.Migrator.Conn(w.t.Context()).Raw(query, id).Scan(&out).Error)
	require.NotEqual(w.t, uuid.Nil, out.ID)
	return out
}

func (w *logWindow) confirm(stream string, retry int64, events ...int64) {
	w.t.Helper()
	_, _, err := w.j.Confirm(w.t.Context(), []coverage.Completion{{
		Stream: stream, Sequences: []int64{w.tails[stream]}, MaxRetrySeq: retry, MaxEventSeq: events,
	}})
	require.NoError(w.t, err)
}

// latest 由没有租约的副本读取，它只核对证据，不推进任何位置。
func (w *logWindow) latest() time.Time {
	w.t.Helper()
	other := *w.j
	other.Owner = idgen.New()
	r, err := other.Round(w.t.Context(), nil)
	require.NoError(w.t, err)
	require.Zero(w.t, r.Lease)
	return r.Latest
}

func testTelemetryWindow(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	w := newLogWindow(t, d)
	raw, standard := mq.PartitionStreamName(mq.StreamTelemetryRaw, 0), mq.PartitionStreamName(mq.StreamTelemetry, 0)
	uplink, events := w.b.Uplink[0].Name, w.b.Events[0].Name

	// 登记之前固定的截点没有日志分量，升级后仍能按原有来源完成。
	w.tails[uplink] = 1
	lease := w.round().Lease
	old := w.cut(uuid.Nil)
	require.Equal(t, "{1,0}", old.Uplink)
	require.Error(t, w.j.RegisterLogs(ctx, lease+1, w.created), "没有租约不能登记")
	require.ErrorIs(t, w.j.RegisterLogs(ctx, lease, w.created[:1]), coverage.ErrEvidence)

	// 取样之后才登记时，本轮放弃结果，下一轮按新布局读取，不冻结来源。
	w.before = func(n int) {
		if n == 1 {
			require.NoError(t, w.j.RegisterLogs(ctx, lease, w.created))
		}
	}
	w.calls = 0
	_, err := w.j.Round(ctx, w)
	require.Error(t, err)
	require.NotErrorIs(t, err, coverage.ErrIdentity)
	w.before = nil
	require.NoError(t, w.j.RegisterLogs(ctx, lease, w.created), "重复登记没有副作用")
	rebuilt := slices.Clone(w.created)
	rebuilt[1].Standard = rebuilt[1].Standard.Add(time.Second)
	require.Error(t, w.j.RegisterLogs(ctx, lease, rebuilt), "日志重建后不能沿用原来的登记")
	require.NoError(t, w.j.Activate(ctx, w.b, []string{"p0", "p1"}), "重启时接受已登记的布局")

	w.round()
	w.confirm(uplink, 0, 1, 0)
	w.tails[events] = 1
	w.round()
	require.Equal(t, coverage.Events, w.cut(old.ID).State)
	w.confirm(events, 0)
	w.round()
	old = w.cut(old.ID)
	require.Equal(t, coverage.Ready, old.State)
	require.Equal(t, "{1,0}", old.Events)
	require.False(t, w.latest().IsZero(), "旧截点在登记之后仍是有效证据")

	// 来源位置停在 U 所在帧的中间时，该帧还没有处理完，不能取写入目标。
	w.tails[raw] = 3
	w.processed[0] = telemetry.Source{Sequence: 3, Index: 4}.Complete()
	r := w.round()
	cut := w.cut(uuid.Nil)
	require.Equal(t, "{1,0,3,0}", cut.Uplink)
	require.Equal(t, coverage.Uplink, cut.State)
	require.EqualValues(t, 1, r.UplinkMissing)

	// 写入目标取自越过 U 之后的另一次取样，处理器在此期间写入的帧也要等待。
	w.processed[0] = 3
	w.tails[standard] = 4
	w.before = func(n int) {
		if n == 2 {
			w.tails[standard] = 5
		}
	}
	r = w.round()
	w.before = nil
	cut = w.cut(cut.ID)
	require.Equal(t, coverage.Events, cut.State)
	require.Equal(t, "{1,0,5,0}", cut.Events)
	require.EqualValues(t, 5, r.EventsMissing)

	// 位置越过目标但仍有未决时不能就绪。
	log := &journal.Journal{DB: d.Writer, Epoch: w.j.Epoch}
	claim, err := log.Claim(ctx, telemetry.ReaderTimeseries, 0, idgen.New())
	require.NoError(t, err)
	require.NotNil(t, claim)
	open := telemetry.Open{Frame: 2, RetrySeq: 1, Tenants: []uuid.UUID{idgen.New()}}
	require.NoError(t, log.Commit(ctx, claim, 5, []telemetry.Open{open}))
	r = w.round()
	require.Equal(t, coverage.Events, w.cut(cut.ID).State)
	require.EqualValues(t, 4, r.EventsMissing)

	// 旧链路没有完成时，日志这一侧完成也不能就绪。
	w.tails[uplink] = 2
	w.round()
	mixed := w.cut(uuid.Nil)
	record := telemetry.Record{Reader: telemetry.ReaderTimeseries, Partition: 0, Frame: open.Frame}
	require.NoError(t, log.Close(ctx, record))
	r = w.round()
	require.Equal(t, coverage.Ready, w.cut(cut.ID).State)
	require.Equal(t, coverage.Uplink, w.cut(mixed.ID).State)
	require.EqualValues(t, 1, r.UplinkMissing)

	// 向量后一半也参与证明，任一来源的连续位置倒退都使截点失效。
	valid := w.latest()
	require.True(t, valid.After(time.Time{}))
	migrator := d.Migrator.Conn(ctx)
	for _, stream := range []string{raw, standard} {
		var seq int64
		require.NoError(t, migrator.Raw("SELECT contiguous_seq FROM ingest_progress WHERE stream=?", stream).Scan(&seq).Error)
		require.NoError(t, migrator.Exec("UPDATE ingest_progress SET contiguous_seq=0 WHERE stream=?", stream).Error)
		require.True(t, w.latest().Before(valid), stream)
		require.NoError(t, migrator.Exec("UPDATE ingest_progress SET contiguous_seq=? WHERE stream=?", seq, stream).Error)
	}
	w.confirm(uplink, 0, 1, 0)
	w.round()
	require.Equal(t, coverage.Ready, w.cut(mixed.ID).State)

	// 日志重建会使末尾倒退或创建时间变化，按身份错误停止。
	w.tails[standard] = 4
	w.calls = 0
	_, err = w.j.Round(ctx, w)
	require.ErrorIs(t, err, coverage.ErrIdentity)
	w.tails[standard], w.created = 5, rebuilt
	_, err = w.j.Round(ctx, w)
	require.ErrorIs(t, err, coverage.ErrIdentity)
}

// registerLogs 跳过 iotctl 与 NATS，直接登记两级日志。
func registerLogs(t *testing.T, j *pg.Journal) *journal.Journal {
	t.Helper()
	lease, err := j.Acquire(t.Context())
	require.NoError(t, err)
	at := time.Now().UTC().Truncate(time.Microsecond)
	logs := make([]pg.LogStreams, j.Partitions)
	for p := range logs {
		logs[p] = pg.LogStreams{Raw: at, Standard: at}
	}
	require.NoError(t, j.RegisterLogs(t.Context(), lease, logs))
	return &journal.Journal{DB: j.DB, Epoch: j.Epoch}
}

// 冷回填由标准化日志触发时，要等时序读者写完该帧，未决中的历史还没有写入。
func testTelemetryFill(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, _ := newJournal(t, d)
	log := registerLogs(t, j)
	_, writer, q := newCoverage(t, d, j)
	trigger := latest.Trigger{
		Device: ingest.Device{TenantID: q.TenantID, ProductID: q.ProductID, DeviceID: q.DeviceID},
		Stream: "TELEMETRY_1", Version: 1, Sequence: 2, FillID: idgen.New(), FillTime: j.Clock.Now(),
	}
	dir := schema.Directory{"Temp": {ID: "Temp", Columns: []schema.Field{{Name: "c_temp", Type: tsl.TypeDouble, Unit: "C"}}}}
	require.NoError(t, writer.RegisterModel(ctx, schema.Key{TenantID: q.TenantID, ProductID: q.ProductID}, 1, dir))
	q.Source = coverage.Raw
	snapshot, err := writer.Coverage(ctx, q)
	require.NoError(t, err)
	verify := func() error {
		_, err := writer.VerifyFill(ctx, trigger, snapshot.Databases, dir)
		return err
	}
	claim, err := log.Claim(ctx, telemetry.ReaderTimeseries, 1, idgen.New())
	require.NoError(t, err)
	require.NoError(t, log.Commit(ctx, claim, 1, nil))
	require.ErrorIs(t, verify(), biz.ErrIngestPending)
	require.NoError(t, log.Commit(ctx, claim, 3, []telemetry.Open{{Frame: 2, RetrySeq: 1}}))
	require.ErrorIs(t, verify(), biz.ErrIngestPending)
	record := telemetry.Record{Reader: telemetry.ReaderTimeseries, Partition: 1, Frame: 2}
	require.NoError(t, log.Close(ctx, record))
	require.NoError(t, verify())
	trigger.Stream = "TELEMETRY_0"
	require.ErrorIs(t, verify(), biz.ErrIngestPending, "其他分区的位置不能证明本分区")
}

// 中断之后只有遥测日志有写入时，同样由真实写入开启恢复，截点包含两级日志。
func testTelemetryOutage(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	w := newLogWindow(t, d)
	lease := w.round().Lease
	require.NoError(t, w.j.RegisterLogs(ctx, lease, w.created))
	w.round()
	require.NoError(t, w.j.MarkWritten(ctx), "没有中断时不产生影响")
	blocked := func(c assert.TestingT) bool {
		var out bool
		const query = "SELECT blocked FROM ingest_health WHERE source_partition=0"
		assert.NoError(c, d.Migrator.Conn(ctx).Raw(query).Scan(&out).Error)
		return out
	}
	require.NoError(t, w.j.Outage(ctx))
	w.round()
	require.NoError(t, w.j.Resume(ctx, lease))
	require.True(t, blocked(t), "没有真实写入时不能恢复")
	require.NoError(t, w.j.MarkWritten(ctx))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := w.j.Round(ctx, w)
		assert.NoError(c, err)
		assert.NoError(c, w.j.Resume(ctx, lease))
		assert.False(c, blocked(c))
	}, 15*time.Second, 200*time.Millisecond)
}

// 遥测记录的永久缺口不会自动结案。死信重放写成功后，仍要等检查点覆盖该帧。
func testTelemetryGap(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	w := newLogWindow(t, d)
	_, evidence, q := newCoverage(t, d, w.j)
	lease := w.round().Lease
	require.NoError(t, w.j.RegisterLogs(ctx, lease, w.created))
	log := &journal.Journal{DB: d.Writer, Epoch: w.j.Epoch}
	claim, err := log.Claim(ctx, telemetry.ReaderTimeseries, 0, idgen.New())
	require.NoError(t, err)
	require.NoError(t, log.Commit(ctx, claim, 7, nil))
	raw, standard := mq.PartitionStreamName(mq.StreamTelemetryRaw, 0), mq.PartitionStreamName(mq.StreamTelemetry, 0)
	w.tails[raw], w.processed[0], w.tails[standard] = 5, 5, 7

	now := time.Now()
	incident := coverage.Incident{
		TenantID: q.TenantID, IncidentID: coverage.IncidentKey(w.j.Epoch, standard+"/0", 6), Sources: coverage.RawGap,
		Start: now.Add(-time.Second), End: now, Cause: "missing", Stream: standard, Sequence: 6,
	}
	isolated := incident
	isolated.IncidentID, isolated.Stream, isolated.Sequence = coverage.IncidentKey(w.j.Epoch, raw+"/0", 4), raw, 4
	for _, g := range []*coverage.Incident{&incident, &isolated} {
		require.NoError(t, evidence.RecordGap(ctx, *g))
	}
	state := func(id uuid.UUID) string {
		t.Helper()
		var out string
		require.NoError(t, d.Migrator.InTx(db.WithTenant(ctx, q.TenantID.String()), func(ctx context.Context) error {
			return d.Migrator.Conn(ctx).Raw("SELECT state||'/'||cause FROM coverage_gap WHERE incident_id=?", id).Scan(&out).Error
		}))
		return out
	}
	recovered := func() {
		t.Helper()
		// 截点取自两秒前的上界，须晚于缺口的更新时间。核实后进入聚合重算阶段。
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			_, err := w.j.Round(ctx, w)
			assert.NoError(c, err)
			assert.NoError(c, evidence.Recover(ctx, q.TenantID))
			assert.Equal(c, "repair/write", state(incident.IncidentID))
		}, 15*time.Second, 200*time.Millisecond)
	}
	w.round()
	w.round()
	require.NoError(t, evidence.Recover(ctx, q.TenantID))
	require.Equal(t, "open/missing", state(incident.IncidentID))
	require.NoError(t, evidence.Repaired(ctx, idgen.New(), incident.IncidentID), "其他租户不受影响")
	require.Equal(t, "open/missing", state(incident.IncidentID))
	require.NoError(t, evidence.Repaired(ctx, q.TenantID, incident.IncidentID))
	require.NoError(t, evidence.Repaired(ctx, q.TenantID, isolated.IncidentID))
	require.Equal(t, "open/write", state(incident.IncidentID))
	require.NoError(t, evidence.Recover(ctx, q.TenantID))
	require.Equal(t, "open/write", state(incident.IncidentID), "没有晚于补写时刻的检查点时不能结案")
	recovered()
	require.Equal(t, "open/write", state(isolated.IncidentID), "原始日志的位置不能证明记录已写入")
}
