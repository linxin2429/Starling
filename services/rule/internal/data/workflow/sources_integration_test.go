//go:build integration

package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func sourceRig(t *testing.T) (*rig, *Sources, jetstream.Stream) {
	t.Helper()
	dbs, clk := integrationStore(t)
	x := newRig(t, dbs, clk)
	x.device()
	x.compile(t, monitor())
	cfg := mq.DefaultConfig()
	cfg.Name, cfg.Servers = "rule-sources", []string{mqtest.StartNATS(t)}
	ctx := t.Context()
	conn, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	js := conn.JetStream()
	stream, err := js.CreateStream(ctx, mq.EventsStream(0, mq.StreamOptions{}))
	require.NoError(t, err)
	sources := &Sources{Store: dbs, Bus: conn, Partitions: 1}
	require.NoError(t, sources.InspectSource(ctx, "EVENTS_0", deviceSource))
	_, err = stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: deviceSource, AckPolicy: jetstream.AckExplicitPolicy, FilterSubjects: []string{mq.EventsFilter()},
	})
	require.NoError(t, err)
	x.engine.Coverage = sources
	return x, sources, stream
}

func sourcePublish(t *testing.T, s *Sources, n uint64) wf.SourcePosition {
	t.Helper()
	subj := mq.EventSubject(0, mq.EventTypeProp, idgen.New(), idgen.New())
	ack, err := s.Bus.JetStream().Publish(t.Context(), subj, []byte{1})
	require.NoError(t, err)
	require.Equal(t, n, ack.Sequence)
	return wf.SourcePosition{Stream: ack.Stream, Sequence: n, First: n}
}

func sourceRead(t *testing.T, s *Sources) sourceRow {
	t.Helper()
	var row sourceRow
	require.NoError(t, s.Store.DB.InTx(db.WithTenant(t.Context(), audit.PlatformTenantID), func(ctx context.Context) error {
		return one(s.Store.DB.Conn(ctx).Raw(progressQuery, audit.PlatformTenantID, "EVENTS_0", deviceSource).Scan(&row))
	}))
	return row
}

// 在截止前已收到低温，先让定时器入库，确保证据未齐时既不会开警，也不会消耗原定时器。
func TestSourceCutBeforeTimer(t *testing.T) {
	ctx := t.Context()
	x, s, _ := sourceRig(t)
	scheduler := &testScheduler{}
	x.engine.Scheduler = scheduler
	process := func(in wf.Input) {
		t.Helper()
		_, err := x.engine.Process(ctx, in)
		require.NoError(t, err)
		require.NoError(t, s.RecordSource(ctx, "EVENTS_0", deviceSource, []wf.SourceReceipt{{Sequence: in.Position.Sequence}}))
	}
	first := x.point(12)
	first.Position = sourcePublish(t, s, 1)
	process(first)
	x.tick(t, wf.Register)
	initial := x.checkpoint(t)
	x.clk.Advance(5 * time.Second)
	cold := x.point(2)
	cold.Position = sourcePublish(t, s, 2)
	x.clk.Advance(5 * time.Second)
	require.NoError(t, x.engine.ObserveTimer(ctx, scheduler.proof))
	x.tick(t, wf.Settle)
	require.Equal(t, initial.Snapshot.Revision, x.checkpoint(t).Snapshot.Revision)
	hot := x.point(12)
	hot.Position = sourcePublish(t, s, 3)
	_, err := x.engine.Process(ctx, hot)
	require.ErrorIs(t, err, wf.ErrSourceBacklog)
	process(cold)
	require.False(t, x.checkpoint(t).Snapshot.Active)
	x.clk.Advance(time.Second)
	n, err := x.engine.TickTimers(ctx, x.tenant, wf.Settle, 8)
	require.NoError(t, err)
	require.Zero(t, n)
	process(hot)
	x.tick(t, wf.Register)
	x.clk.Advance(10 * time.Second)
	require.NoError(t, x.engine.ObserveTimer(ctx, scheduler.proof))
	sourcePublish(t, s, 4)
	x.tick(t, wf.Settle)
	require.False(t, x.checkpoint(t).Snapshot.Active)
	// 模拟别的副本接手。后续新输入不应移动首次观察到的截点 4。
	other := &Sources{Store: x.db, Bus: s.Bus, Partitions: 1}
	x.engine.Coverage = other
	sourcePublish(t, s, 5)
	require.NoError(t, s.RecordSource(ctx, "EVENTS_0", deviceSource, []wf.SourceReceipt{{Sequence: 4}}))
	x.clk.Advance(time.Second)
	x.tick(t, wf.Settle)
	require.True(t, x.checkpoint(t).Snapshot.Active)
	require.Equal(t, "RAISE", x.claim(t, "ACTION").Intent.Signal)
	require.EqualValues(t, 4, sourceRead(t, s).Completed)
}

// 认不出设备的丢失影响整个分区。到期时跨越缺口就重新计时，不误报，之后无需停用再启用就能继续判断。
// 已触发的告警跨越新的缺口后保持，由缺口之后的上报重新计满时长才恢复。
func TestSourceLossRestartsWindow(t *testing.T) {
	x, s, stream := sourceRig(t)
	ctx := t.Context()
	first := x.point(12)
	first.Position = sourcePublish(t, s, 1)
	_, err := x.engine.Process(ctx, first)
	require.NoError(t, err)
	require.NoError(t, s.RecordSource(ctx, "EVENTS_0", deviceSource, []wf.SourceReceipt{{Sequence: 1}}))
	origin := x.checkpoint(t).Snapshot.ValidFrom
	scheduler := &testScheduler{}
	x.engine.Scheduler = scheduler
	x.tick(t, wf.Register)
	sourcePublish(t, s, 2)
	require.NoError(t, stream.Purge(ctx))
	x.clk.Advance(10 * time.Second)
	require.NoError(t, x.engine.ObserveTimer(ctx, scheduler.proof))
	x.tick(t, wf.Settle)
	row := sourceRead(t, s)
	require.EqualValues(t, 2, row.GapFirst)
	require.EqualValues(t, 2, row.GapLast)
	require.Equal(t, "RETENTION", row.GapReason)
	end := x.db.now().Add(clockMargin)
	require.True(t, row.PartitionGapEnd.Equal(end))
	require.True(t, row.ScopedAt.Equal(row.UpdatedAt))
	got := x.checkpoint(t)
	require.False(t, got.Snapshot.Active)
	require.True(t, got.Snapshot.ResumedAt.Equal(end.Add(time.Microsecond)))
	require.True(t, got.Snapshot.ValidFrom.Equal(origin), "上一版本按绑定的生效时刻核对")
	x.clk.Advance(time.Second)
	next := x.point(12)
	next.Position = sourcePublish(t, s, 3)
	_, err = x.engine.Process(ctx, next)
	require.NoError(t, err)
	require.Equal(t, got.Snapshot.Revision, x.checkpoint(t).Snapshot.Revision, "界限以内收到的上报不参与判断")
	require.NoError(t, s.RecordSource(ctx, "EVENTS_0", deviceSource, []wf.SourceReceipt{{Sequence: 3}}))
	report := func(value float64, n uint64) {
		t.Helper()
		in := x.point(value)
		in.Position = sourcePublish(t, s, n)
		_, err := x.engine.Process(t.Context(), in)
		require.NoError(t, err)
		require.NoError(t, s.RecordSource(t.Context(), "EVENTS_0", deviceSource, []wf.SourceReceipt{{Sequence: n}}))
	}
	settle := func() bool {
		t.Helper()
		x.tick(t, wf.Register)
		x.clk.Advance(10 * time.Second)
		require.NoError(t, x.engine.ObserveTimer(t.Context(), scheduler.proof))
		x.tick(t, wf.Settle)
		return x.checkpoint(t).Snapshot.Active
	}
	x.clk.Advance(2 * time.Second)
	report(12, 4)
	require.True(t, settle())
	require.Equal(t, "RAISE", x.claim(t, "ACTION").Intent.Signal)
	sourcePublish(t, s, 5)
	require.NoError(t, s.RecordSource(ctx, "EVENTS_0", deviceSource, []wf.SourceReceipt{{Sequence: 5, Lost: true}}))
	x.clk.Advance(3 * time.Second)
	report(2, 6)
	require.True(t, x.checkpoint(t).Snapshot.Active)
	require.False(t, settle())
	row = sourceRead(t, s)
	require.EqualValues(t, 5, row.GapLast)
	require.Equal(t, "DEAD_LETTER", row.GapReason)
	var count int
	require.NoError(t, x.db.DB.InTx(db.WithTenant(ctx, x.tenant), func(txCtx context.Context) error {
		return x.db.DB.Conn(txCtx).Raw("SELECT count(*) FROM rule_source_progress").Scan(&count).Error
	}))
	require.Zero(t, count)
}

// 缺报等待在上一个到期证明先到达时，不得越过已抵达物理流但尚未提交的合格续报。
func TestSourceMissingRenewalBeforeWake(t *testing.T) {
	ctx := t.Context()
	x, s, _ := sourceRig(t)
	x.cat.b.ValidFrom = x.db.now().Add(-time.Second)
	d := monitor()
	d.Nodes[0].Window = &re.Window{
		Kind: re.Missing, Width: 10 * time.Second, FirstGrace: time.Minute,
		Lateness: new(time.Duration(0)), OnEnter: "hot", OnExit: "cool",
	}
	// 与托管缺报策略一致：主测点只作触发，单位来自物模型。
	d.Reads = nil
	x.compileWith(t, d, re.Schema{Fields: map[string]re.Field{"temp": {Type: re.Double, Unit: "℃"}}})
	scheduler := &testScheduler{}
	x.engine.Scheduler = scheduler
	report := func(in wf.Input) {
		t.Helper()
		_, err := x.engine.Process(ctx, in)
		require.NoError(t, err)
		require.NoError(t, s.RecordSource(ctx, "EVENTS_0", deviceSource, []wf.SourceReceipt{{Sequence: in.Position.Sequence}}))
	}
	initial := x.point(6)
	initial.Position = sourcePublish(t, s, 1)
	report(initial)
	x.tick(t, wf.Register)
	old := scheduler.proof
	require.Equal(t, x.db.now().Add(10*time.Second), old.FireAt.UTC())
	x.clk.Advance(9 * time.Second)
	next := x.point(7)
	next.Position = sourcePublish(t, s, 2)
	x.clk.Advance(time.Second)
	require.NoError(t, x.engine.ObserveTimer(ctx, old))
	x.tick(t, wf.Settle)
	require.False(t, x.checkpoint(t).Snapshot.Active)
	x.clk.Advance(time.Second)
	x.tick(t, wf.Settle)
	require.False(t, x.checkpoint(t).Snapshot.Active)
	report(next)
	x.tick(t, wf.Register)
	require.Greater(t, scheduler.proof.Generation, old.Generation)
	require.Equal(t, old.FireAt.Add(9*time.Second), scheduler.proof.FireAt)
	require.NoError(t, x.engine.ObserveTimer(ctx, old))
	x.clk.Advance(time.Second)
	n, err := x.engine.TickTimers(ctx, x.tenant, wf.Settle, 8)
	require.NoError(t, err)
	require.Zero(t, n)
	require.False(t, x.checkpoint(t).Snapshot.Active)
	x.clk.Advance(7 * time.Second)
	require.NoError(t, x.engine.ObserveTimer(ctx, scheduler.proof))
	x.tick(t, wf.Settle)
	require.True(t, x.checkpoint(t).Snapshot.Active)
	require.Equal(t, "RAISE", x.claim(t, "ACTION").Intent.Signal)
}

// 仅重建当前测试容器内创建的流，验证旧检查点不能给新流相同的物理序号背书。
func TestSourceRecreatedStreamIsNotAProof(t *testing.T) {
	ctx := t.Context()
	x, s, stream := sourceRig(t)
	const name = "EVENTS_0"
	pos := sourcePublish(t, s, 1)
	require.NoError(t, s.InspectSource(ctx, name, deviceSource))
	require.NoError(t, s.RecordSource(ctx, name, deviceSource, []wf.SourceReceipt{{Sequence: 1}}))
	q := wf.SourceWindow{DeviceID: x.cat.b.DeviceID, Input: pos}
	_, err := s.VerifyWindow(ctx, wf.SourceWindow{})
	require.Error(t, err)
	q.Input.Stream = "EVENTS_2"
	_, err = s.VerifyWindow(ctx, q)
	require.Error(t, err)
	q.Input = pos
	x.clk.Advance(3 * time.Minute)
	_, err = s.VerifyWindow(ctx, q)
	require.Error(t, err)
	require.NoError(t, s.InspectSource(ctx, name, deviceSource))
	require.False(t, sourceRead(t, s).StalledSince.IsZero())
	_, err = s.VerifyWindow(ctx, q)
	require.NoError(t, err)
	require.NoError(t, s.InspectSource(ctx, name, "rule-security"))
	require.NoError(t, s.RecordSource(ctx, name, "rule-security", []wf.SourceReceipt{{Sequence: 2, Lost: true}}))
	require.NoError(t, s.InspectSource(ctx, name, "rule-security"))
	require.Zero(t, sourceRead(t, s).GapLast)
	require.NoError(t, stream.DeleteConsumer(ctx, deviceSource))
	q.Wake = &wf.Wake{}
	_, err = s.VerifyWindow(ctx, q)
	require.Error(t, err)
	q.Wake = nil
	js := s.Bus.JetStream()
	require.NoError(t, js.DeleteStream(ctx, name))
	require.Error(t, s.InspectSource(ctx, name, deviceSource))
	_, err = js.CreateStream(ctx, mq.EventsStream(0, mq.StreamOptions{}))
	require.NoError(t, err)
	x.clk.Advance(time.Second)
	require.Error(t, s.InspectSource(ctx, name, deviceSource))
	row := sourceRead(t, s)
	require.Equal(t, sourceReplaced, row.GapReason)
	require.EqualValues(t, 1, row.Completed)
	require.Error(t, s.RecordSource(ctx, name, deviceSource, []wf.SourceReceipt{{Sequence: 1}}))
	_, err = s.VerifyWindow(ctx, q)
	require.Error(t, err)
}
