//go:build integration

package workflow

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// gapRig 是一台设备的缺报窗口：10 秒没有上报就告警。位置由测试逐步登记。
type gapRig struct {
	*rig
	s      *Sources
	stream jetstream.Stream
	sched  *testScheduler
	last   uint64
}

func newGapRig(t *testing.T) *gapRig {
	t.Helper()
	x, s, stream := sourceRig(t)
	x.cat.b.ValidFrom = x.db.now().Add(-time.Second)
	d := monitor()
	d.Nodes[0].Window = &re.Window{
		Kind: re.Missing, Width: 10 * time.Second, FirstGrace: time.Minute,
		Lateness: new(time.Duration(0)), OnEnter: "hot", OnExit: "cool",
	}
	d.Reads = nil
	x.compileWith(t, d, re.Schema{Fields: map[string]re.Field{"temp": {Type: re.Double, Unit: "℃"}}})
	r := &gapRig{rig: x, s: s, stream: stream, sched: &testScheduler{}}
	x.engine.Scheduler = r.sched
	return r
}

// arrive 表示一条上报写入 EVENTS，还没有处理。
func (r *gapRig) arrive(t *testing.T) uint64 {
	t.Helper()
	r.last++
	sourcePublish(t, r.s, r.last)
	return r.last
}

func (r *gapRig) report(t *testing.T) {
	t.Helper()
	in := r.point(6)
	n := r.arrive(t)
	in.Position = wf.SourcePosition{Stream: "EVENTS_0", First: n, Sequence: n}
	_, err := r.engine.Process(t.Context(), in)
	require.NoError(t, err)
	r.settled(t, wf.SourceReceipt{Sequence: n})
}

func (r *gapRig) settled(t *testing.T, records ...wf.SourceReceipt) {
	t.Helper()
	require.NoError(t, r.s.RecordSource(t.Context(), "EVENTS_0", deviceSource, records))
}

func (r *gapRig) owner() wf.SourceOwner {
	return wf.SourceOwner{TenantID: r.tenant, DeviceID: r.cat.b.DeviceID}
}

// due 登记等待并推进到原定的到期时刻。
func (r *gapRig) due(t *testing.T) {
	t.Helper()
	r.tick(t, wf.Register)
	if wait := r.sched.proof.FireAt.Sub(r.clk.Now()); wait > 0 {
		r.clk.Advance(wait)
	}
	require.NoError(t, r.engine.ObserveTimer(t.Context(), r.sched.proof))
}

func (r *gapRig) settle(t *testing.T) bool {
	t.Helper()
	r.tick(t, wf.Settle)
	return r.checkpoint(t).Snapshot.Active
}

func (r *gapRig) deviceGap(t *testing.T, o wf.SourceOwner) (gap struct {
	GapEnd, CreatedAt time.Time
	Reason            string
	N                 int
},
) {
	t.Helper()
	require.NoError(t, r.db.transaction(t.Context(), o.TenantID, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT min(gap_end) AS gap_end,min(created_at) AS created_at,min(reason) AS reason,count(*) AS n
 FROM rule_device_gap WHERE tenant_id=? AND device_id=?`, o.TenantID, o.DeviceID).Scan(&gap).Error
	}))
	return gap
}

// 认得出设备的丢失只让这台设备重新计时，同分区的其他设备到期照常告警。
func TestGapScopedToDevice(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	r.clk.Advance(4 * time.Second)
	lost := r.arrive(t)
	other := r.owner()
	other.DeviceID = uid()
	r.settled(t, wf.SourceReceipt{Sequence: lost, Lost: true, Owner: other})
	row := sourceRead(t, r.s)
	require.True(t, row.PartitionGapEnd.IsZero())
	require.True(t, row.GapEnd.Equal(r.db.now().Add(clockMargin)), "上一版本据此停止判断")
	gap := r.deviceGap(t, other)
	require.True(t, gap.GapEnd.Equal(r.db.now().Add(clockMargin)))
	require.Equal(t, "DEAD_LETTER", gap.Reason)
	r.due(t)
	require.True(t, r.settle(t), "没有丢数据的设备按原截止告警")
	require.True(t, r.checkpoint(t).Snapshot.ResumedAt.IsZero())
}

// 丢数据的设备从界限之后计满一个宽度。期间不误报，一直沉默最终仍告警，新起点随状态保存。
func TestGapRestartsDevice(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	r.clk.Advance(4 * time.Second)
	lost := r.arrive(t)
	r.settled(t, wf.SourceReceipt{Sequence: lost, Lost: true, Owner: r.owner()})
	end := r.db.now().Add(clockMargin)
	r.due(t)
	require.False(t, r.settle(t), "丢失的上报说明设备并没有沉默")
	require.True(t, r.checkpoint(t).Snapshot.ResumedAt.Equal(end.Add(time.Microsecond)))
	r.due(t)
	require.True(t, r.sched.proof.FireAt.Equal(end.Add(10*time.Second+time.Millisecond)))
	require.True(t, r.settle(t))
	require.Equal(t, "RAISE", r.claim(t, "ACTION").Intent.Signal)

	// 已触发的缺报跨越新的缺口后保持，下一条有效上报恢复，新起点由这条观测一并保存。
	r.clk.Advance(time.Second)
	lost = r.arrive(t)
	r.settled(t, wf.SourceReceipt{Sequence: lost, Lost: true, Owner: r.owner()})
	require.True(t, r.checkpoint(t).Snapshot.Active)
	r.clk.Advance(3 * time.Second)
	r.report(t)
	got := r.checkpoint(t)
	require.False(t, got.Snapshot.Active)
	require.True(t, got.Snapshot.ResumedAt.Equal(got.GapEnd.Add(time.Microsecond)))
	// 由另一条上报重新开始计时，与恢复告警的那条分开。
	r.clk.Advance(time.Second)
	r.report(t)
	r.due(t)
	require.True(t, r.settle(t), "保存新起点后不再反复重新计时")
}

// 还没有状态的设备丢了第一条上报，首次求值也能看到缺口。
func TestGapBeforeFirstState(t *testing.T) {
	r := newGapRig(t)
	lost := r.arrive(t)
	r.settled(t, wf.SourceReceipt{Sequence: lost, Lost: true, Owner: r.owner()})
	got := r.checkpoint(t)
	require.False(t, got.Found)
	require.True(t, got.GapEnd.Equal(r.db.now().Add(clockMargin)))
	r.clk.Advance(time.Second)
	r.report(t)
	got = r.checkpoint(t)
	require.True(t, got.Found)
	require.True(t, got.Snapshot.ResumedAt.Equal(got.GapEnd.Add(time.Microsecond)))
}

// 先登记设备缺口，再推进位置（模型 WindowGap 的 First）。设备缺口没有写成功时位置不能前进，
// 否则窗口会看到位置已经越过，却看不到缺口，把丢失当成没有上报。
func TestGapRecordedBeforePosition(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	r.clk.Advance(4 * time.Second)
	lost := r.arrive(t)
	require.Error(t, r.s.RecordSource(t.Context(), "EVENTS_0", deviceSource, []wf.SourceReceipt{{
		Sequence: lost, Lost: true, Owner: wf.SourceOwner{TenantID: "unwritable", DeviceID: r.cat.b.DeviceID},
	}}))
	require.Equal(t, lost-1, sourceRead(t, r.s).Completed)
	r.due(t)
	require.False(t, r.settle(t))
	// 消息重投后再登记一次。
	r.settled(t, wf.SourceReceipt{Sequence: lost, Lost: true, Owner: r.owner()})
	first := r.deviceGap(t, r.owner())
	require.True(t, first.GapEnd.Equal(r.db.now().Add(clockMargin)))
	// 界限只取较大值，时钟较慢的副本登记下一条丢失时不会让它后退。
	require.NoError(t, r.slow(time.Second).RecordSource(t.Context(), "EVENTS_0", deviceSource,
		[]wf.SourceReceipt{{Sequence: r.arrive(t), Lost: true, Owner: r.owner()}}))
	require.Equal(t, first, r.deviceGap(t, r.owner()))
	r.clk.Advance(time.Second)
	require.False(t, r.settle(t))
	require.True(t, r.checkpoint(t).Snapshot.ResumedAt.Equal(first.GapEnd.Add(time.Microsecond)))
}

// 死信写不进去时，已经登记的消息会再次处理并再次失败。它不是新的丢失，界限不能随重试后移，否则窗口一直重新计时，
// 设备沉默也不告警。位置越过前序空缺的消息也一样。
func TestGapRecordedOnce(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	hole, lost := r.arrive(t), r.arrive(t)
	r.settled(t, wf.SourceReceipt{Sequence: lost, Lost: true, Owner: r.owner()})
	first := r.deviceGap(t, r.owner())
	require.Less(t, sourceRead(t, r.s).Completed, hole)
	again := func() {
		t.Helper()
		r.clk.Advance(3 * time.Second)
		r.settled(t, wf.SourceReceipt{Sequence: lost, Lost: true, Owner: r.owner()})
		require.Equal(t, first, r.deviceGap(t, r.owner()))
	}
	again()
	r.settled(t, wf.SourceReceipt{Sequence: hole})
	require.Equal(t, lost, sourceRead(t, r.s).Completed)
	again()
	require.True(t, sourceRead(t, r.s).GapEnd.Equal(first.GapEnd))
}

// slow 是时钟落后的另一个副本。
func (r *gapRig) slow(behind time.Duration) *Sources {
	db := NewStore(r.db.Options)
	db.Clock = clock.NewFake(r.clk.Now().Add(-behind))
	s := &Sources{Store: db, Bus: r.s.Bus, Partitions: 1}
	s.pin("EVENTS_0", deviceSource, r.s.origin("EVENTS_0", deviceSource))
	return s
}

// interleaved 在求值的两次读取之间插入一步，不论先读哪一个。
type interleaved struct {
	wf.Store
	wf.Coverage
	once sync.Once
	step func()
}

func (i *interleaved) VerifyWindow(ctx context.Context, q wf.SourceWindow) (wf.SourceCheck, error) {
	defer i.once.Do(i.step)
	return i.Coverage.VerifyWindow(ctx, q)
}

func (i *interleaved) LoadState(
	ctx context.Context, k re.StateKey, from time.Time, digest [32]byte,
) (wf.Checkpoint, error) {
	defer i.once.Do(i.step)
	return i.Store.LoadState(ctx, k, from, digest)
}

// 先读位置，再读设备缺口（模型 WindowGap 的 Fresh）。两次读取之间登记的缺口必须能看到。
func TestGapBetweenReads(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	r.clk.Advance(4 * time.Second)
	lost := r.arrive(t)
	r.due(t)
	mid := &interleaved{Store: r.db, Coverage: r.s, step: func() {
		r.settled(t, wf.SourceReceipt{Sequence: lost, Lost: true, Owner: r.owner()})
	}}
	r.engine.Store, r.engine.Coverage = mid, mid
	r.tick(t, wf.Settle)
	require.False(t, r.checkpoint(t).Snapshot.Active, "位置读取之后才登记的缺口不能被当成没有上报")
	require.True(t, r.checkpoint(t).Snapshot.ResumedAt.Equal(r.db.now().Add(clockMargin+time.Microsecond)))
}

// 登记副本的时钟比接入节点慢 2 秒（模型 WindowGap 的 Margin）。没有余量时，界限早于丢失上报的接收时刻，
// 窗口会从它之前起算，提前告警。
func TestGapClockMargin(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	r.clk.Advance(4 * time.Second)
	received, lost := r.db.now(), r.arrive(t)
	require.NoError(t, r.slow(2*time.Second).RecordSource(t.Context(), "EVENTS_0", deviceSource,
		[]wf.SourceReceipt{{Sequence: lost, Lost: true, Owner: r.owner()}}))
	require.False(t, r.deviceGap(t, r.owner()).GapEnd.Before(received))
	r.due(t)
	require.False(t, r.settle(t))
	r.due(t)
	require.True(t, r.sched.proof.FireAt.After(received.Add(10*time.Second)), "新截止之前的整个宽度都没有丢失")
	require.True(t, r.settle(t))
}

// 上一版本发现缺口后直接确认冻结窗口的上报，不留记录（模型 WindowGap 的 Detect 与 Horizon）。
// 它最近一次写入之后的两分钟内都按缺口处理，本版本写入时把界限保存下来。
func TestGapFromLegacyReplica(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	ctx := t.Context()
	legacy := func(gap any) {
		t.Helper()
		require.NoError(t, r.s.transaction(ctx, func(tx *gorm.DB) error {
			return one(tx.Exec(`UPDATE rule_source_progress SET gap_end=?,checked_at=?,updated_at=?,updated_by='system:rule'
 WHERE tenant_id=? AND stream_name='EVENTS_0' AND durable=?`, gap, r.db.now(), r.db.now(), audit.PlatformTenantID, deviceSource))
		}))
	}
	boundary := func() time.Time {
		t.Helper()
		check, err := r.s.VerifyWindow(ctx, wf.SourceWindow{
			DeviceID: r.cat.b.DeviceID, Source: re.Property,
			Input: wf.SourcePosition{Stream: "EVENTS_0", First: 1, Sequence: 1},
		})
		require.NoError(t, err)
		return check.GapEnd
	}
	r.clk.Advance(time.Second)
	legacy(nil)
	require.True(t, boundary().IsZero(), "没有缺口时上一版本照常判断")
	r.clk.Advance(time.Second)
	legacy(r.db.now())
	end := r.db.now().Add(legacyWindow)
	require.True(t, boundary().Equal(end))

	r.clk.Advance(time.Second)
	require.NoError(t, r.s.InspectSource(ctx, "EVENTS_0", deviceSource))
	require.True(t, sourceRead(t, r.s).PartitionGapEnd.Equal(end), "本版本写入后不再依赖上一版本的写入时刻")
	r.clk.Advance(time.Second)
	require.NoError(t, r.s.InspectSource(ctx, "EVENTS_0", deviceSource))
	require.True(t, boundary().Equal(end), "上一版本退出后界限不再后移")

	r.due(t)
	require.False(t, r.settle(t))
	require.True(t, r.checkpoint(t).Snapshot.ResumedAt.Equal(end.Add(time.Microsecond)))
}

// 最后一次处理中途退出，死信又写不进去时，上报没有处置记录，也没有确认，位置停在它之前。窗口只等待，不误报，也不越过它处理后续观测。
// 死信写入并终止之后，确认位置越过已登记的位置，巡检按整个分区登记缺口，窗口重新计时。
func TestGapWaitsForDeadLetter(t *testing.T) {
	r := newGapRig(t)
	ctx := t.Context()
	consumer, err := r.stream.Consumer(ctx, deviceSource)
	require.NoError(t, err)
	r.report(t)
	r.clk.Advance(4 * time.Second)
	stuck := r.arrive(t)
	batch, err := consumer.Fetch(2)
	require.NoError(t, err)
	var held jetstream.Msg
	for msg := range batch.Messages() {
		if held != nil {
			t.Fatal("多取了消息")
		}
		meta, err := msg.Metadata()
		require.NoError(t, err)
		if meta.Sequence.Stream == stuck {
			held = msg
			continue
		}
		require.NoError(t, msg.DoubleAck(ctx))
	}
	require.NoError(t, batch.Error())

	r.due(t)
	for range 3 {
		require.False(t, r.settle(t))
		require.NoError(t, r.s.InspectSource(ctx, "EVENTS_0", deviceSource))
		r.clk.Advance(time.Second)
	}
	row := sourceRead(t, r.s)
	require.Equal(t, stuck-1, row.Completed)
	require.True(t, row.GapEnd.IsZero(), "还没有结论，不登记缺口")
	next := r.point(6)
	n := r.arrive(t)
	next.Position = wf.SourcePosition{Stream: "EVENTS_0", First: n, Sequence: n}
	_, err = r.engine.Process(ctx, next)
	require.ErrorIs(t, err, wf.ErrSourceBacklog)

	require.NoError(t, held.DoubleAck(ctx))
	require.NoError(t, r.s.InspectSource(ctx, "EVENTS_0", deviceSource))
	row = sourceRead(t, r.s)
	// 消息全部确认后由代理异步删除，巡检可能先看到确认位置，也可能先看到首序号前移。
	require.Contains(t, []string{"MISSING_PROOF", "RETENTION"}, row.GapReason)
	require.Equal(t, stuck, row.Completed)
	require.True(t, row.PartitionGapEnd.Equal(r.db.now().Add(clockMargin)))
	require.False(t, r.settle(t))
	require.True(t, r.checkpoint(t).Snapshot.ResumedAt.Equal(row.PartitionGapEnd.Add(time.Microsecond)))
	_, err = r.engine.Process(ctx, next)
	require.NoError(t, err, "前序有结论后照常处理")
}

type appliedAlarm struct{ alarmv1.InternalServiceClient }

func (appliedAlarm) ApplySignal(
	context.Context, *alarmv1.ApplySignalRequest, ...grpc.CallOption,
) (*alarmv1.ApplySignalResponse, error) {
	return &alarmv1.ApplySignalResponse{
		AlarmId: uid(), Revision: 1, Outcome: alarmv1.SignalOutcome_SIGNAL_OUTCOME_APPLIED,
	}, nil
}

// 离线时长告警从断开一直走到告警服务，两次核对都使用真实的 Remote。断开时刻在事件中精确到纳秒，device 保存到微秒，
// 规则状态保存到毫秒，三者不相等也是同一次离线。
func TestOfflineAlarm(t *testing.T) {
	const epoch = 4
	prepare := func(t *testing.T) (*gapRig, *devicev1.DeviceConnectivity) {
		t.Helper()
		r := newGapRig(t)
		d := monitor()
		d.Trigger, d.Reads = re.Trigger{Kind: re.Status}, nil
		d.Nodes[0].Window = &re.Window{Kind: re.Offline, Width: 10 * time.Second, OnEnter: "hot", OnExit: "cool"}
		r.compile(t, d)
		in := r.point(0)
		in.Envelope.Source, in.Envelope.Fields = re.Status, nil
		in.Envelope.State, in.Envelope.Epoch = "OFFLINE", epoch
		in.Envelope.EventTime = r.db.now().Truncate(time.Second).Add(123_456_789)
		r.clk.Advance(time.Second)
		in.Envelope.ReceiveTime = r.db.now()
		n := r.arrive(t)
		in.Position = wf.SourcePosition{Stream: "EVENTS_0", First: n, Sequence: n}
		_, err := r.engine.Process(t.Context(), in)
		require.NoError(t, err)
		r.settled(t, wf.SourceReceipt{Sequence: n})
		conn := &devicev1.DeviceConnectivity{
			State: devicev1.DeviceConnectivity_STATE_OFFLINE, Epoch: epoch,
			ChangeTime: timestamppb.New(in.Envelope.EventTime.Truncate(time.Microsecond)),
		}
		r.engine.Remote = &Remote{Clock: r.clk, Alarm: appliedAlarm{}, Device: &deviceStub{device: &devicev1.RuleScopeDevice{
			DeviceId: r.cat.b.DeviceID, ProductId: r.cat.b.ProductID, Found: true, Connectivity: conn,
		}}}
		return r, conn
	}
	lose := func(t *testing.T, r *gapRig) {
		t.Helper()
		r.settled(t, wf.SourceReceipt{Sequence: r.arrive(t), Lost: true, Owner: r.owner()})
	}
	deliver := func(t *testing.T, r *gapRig) string {
		t.Helper()
		a := r.claim(t, "ACTION")
		require.Equal(t, "RAISE", a.Intent.Signal)
		require.NoError(t, r.engine.Deliver(t.Context(), a))
		return r.execution(t, a.View.ExecutionID).Status
	}
	t.Run("continuous", func(t *testing.T) {
		r, conn := prepare(t)
		r.due(t)
		require.True(t, r.settle(t))
		// 派发时 device 落后也只是推迟，不跳过告警。
		conn.State = devicev1.DeviceConnectivity_STATE_ONLINE
		err := r.engine.Deliver(t.Context(), r.claim(t, "ACTION"))
		require.True(t, errorx.IsReason(err, errorx.ReasonUnavailable), "%v", err)
		conn.State = devicev1.DeviceConnectivity_STATE_OFFLINE
		r.clk.Advance(time.Second)
		require.Equal(t, wf.Succeeded, deliver(t, r))
	})
	t.Run("gap", func(t *testing.T) {
		r, _ := prepare(t)
		lose(t, r)
		r.due(t)
		require.True(t, r.settle(t), "仍在这次离线中，不取消也不重新计时")
		require.Equal(t, wf.Succeeded, deliver(t, r))
	})
	t.Run("lagging", func(t *testing.T) {
		r, conn := prepare(t)
		lose(t, r)
		conn.State = devicev1.DeviceConnectivity_STATE_ONLINE
		r.due(t)
		tick := func(want int) {
			t.Helper()
			n, err := r.engine.TickTimers(t.Context(), r.tenant, wf.Settle, 32)
			require.Equal(t, want, n)
			require.Equal(t, want > 0, errorx.IsReason(err, errorx.ReasonUnavailable), "%v", err)
		}
		tick(1)
		got := r.checkpoint(t).Snapshot
		require.False(t, got.Active || got.FireTime.IsZero(), "device 还没有处理到这次离线，继续等待")
		// 间隔逐次加倍，不会一直占用这个租户的到期结算。
		r.clk.Advance(time.Second)
		tick(1)
		r.clk.Advance(time.Second)
		tick(0)
		r.clk.Advance(time.Second)
		tick(1)
		conn.State = devicev1.DeviceConnectivity_STATE_OFFLINE
		r.clk.Advance(time.Minute)
		require.True(t, r.settle(t))
		require.Equal(t, wf.Succeeded, deliver(t, r))
	})
	t.Run("reconnected", func(t *testing.T) {
		r, conn := prepare(t)
		lose(t, r)
		conn.Epoch++
		r.due(t)
		require.False(t, r.settle(t))
		require.True(t, r.checkpoint(t).Snapshot.FireTime.IsZero(), "已经重新连接，这次离线不再计时")
	})
}
