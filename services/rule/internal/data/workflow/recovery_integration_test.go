//go:build integration

package workflow

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/mq"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

const recoveryOperator = "ops-1"

// replica 是还没有核对过来源的新副本。
func replica(s *Sources) *Sources {
	return &Sources{Store: s.Store, Bus: s.Bus, Partitions: 1}
}

// rebuild 删除并重建一条流，序号重新开始。
func rebuild(t *testing.T, s *Sources, cfg jetstream.StreamConfig) {
	t.Helper()
	js := s.Bus.JetStream()
	require.NoError(t, js.DeleteStream(t.Context(), cfg.Name))
	_, err := js.CreateStream(t.Context(), cfg)
	require.NoError(t, err)
}

// replaced 重建 EVENTS_0 并由新副本发现，来源随即封存。返回这个新副本。
func (r *gapRig) replaced(t *testing.T) *Sources {
	t.Helper()
	rebuild(t, r.s, mq.EventsStream(0, mq.StreamOptions{}))
	r.last = 0
	_, err := r.s.Bus.JetStream().CreateConsumer(t.Context(), "EVENTS_0", jetstream.ConsumerConfig{
		Durable: deviceSource, AckPolicy: jetstream.AckExplicitPolicy, FilterSubjects: []string{mq.EventsFilter()},
	})
	require.NoError(t, err)
	next := replica(r.s)
	require.Error(t, next.InspectSource(t.Context(), "EVENTS_0", deviceSource))
	require.Equal(t, sourceReplaced, sourceRead(t, r.s).GapReason)
	return next
}

// onlySealed 返回唯一一条封存的来源。
func onlySealed(t *testing.T, s *Sources) (SealedSource, string) {
	t.Helper()
	got, err := s.Sealed(t.Context())
	require.NoError(t, err)
	require.Len(t, got.Sources, 1)
	return got.Sources[0], got.Digest
}

func recovered(t *testing.T, s *Sources) {
	t.Helper()
	got, err := s.Sealed(t.Context())
	require.NoError(t, err)
	_, err = s.Recover(t.Context(), got.Digest, recoveryOperator)
	require.NoError(t, err)
}

// recoveryAudits 返回恢复留下的审计。
func recoveryAudits(t *testing.T, s *Sources) []*eventv1.AuditRecord {
	t.Helper()
	var rows []struct{ Payload []byte }
	require.NoError(t, s.Store.transaction(t.Context(), audit.PlatformTenantID, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw("SELECT payload FROM mq_outbox WHERE subject='audit.rule.source_progress.recovered'").Scan(&rows).Error
	}))
	out := make([]*eventv1.AuditRecord, len(rows))
	for i, row := range rows {
		out[i] = new(eventv1.AuditRecord)
		require.NoError(t, proto.Unmarshal(row.Payload, out[i]))
	}
	return out
}

// busAt 连接指定的 NATS。
func busAt(t *testing.T, url string) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Name, cfg.Servers = "rule-recovery", []string{url}
	conn, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	return conn
}

// elsewhere 返回有同名流的另一套 NATS。
func elsewhere(t *testing.T) *mq.Conn {
	t.Helper()
	conn := busAt(t, mqtest.RunServer(t))
	_, err := conn.JetStream().CreateStream(t.Context(), mq.EventsStream(0, mq.StreamOptions{}))
	require.NoError(t, err)
	return conn
}

// 流重建后恢复：跨越缺口的窗口重新计时，不再等待旧流的截点，新上报照常处理，设备沉默仍会告警。
func TestRecoveryReplacedStream(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	r.arrive(t)
	r.due(t)
	require.False(t, r.settle(t), "截点固定为旧流的第 2 条，它还没有处理")
	next := r.replaced(t)
	r.clk.Advance(time.Second)
	r.engine.Coverage = next
	src, digest := onlySealed(t, next)
	require.Equal(t, ReplaceStream, src.Action)
	require.Equal(t, sourceReplaced, src.Reason)
	require.EqualValues(t, 1, src.Completed)
	require.NotEqual(t, src.Registered.Created, src.Current.Created)
	require.Zero(t, src.Current.Last)
	_, err := next.Recover(t.Context(), digest, recoveryOperator)
	require.NoError(t, err)
	row := sourceRead(t, next)
	end := r.db.now().Add(clockMargin)
	require.Equal(t, sourceRecovered, row.GapReason)
	require.True(t, row.StreamSince.Equal(src.Current.Created))
	require.True(t, row.PartitionGapEnd.Equal(end))
	require.True(t, row.ScopedAt.Equal(row.UpdatedAt))
	require.Zero(t, row.Completed)
	require.NoError(t, next.InspectSource(t.Context(), "EVENTS_0", deviceSource))

	r.clk.Advance(time.Second)
	require.False(t, r.settle(t))
	require.True(t, r.checkpoint(t).Snapshot.ResumedAt.Equal(end.Add(time.Microsecond)))
	r.clk.Advance(3 * time.Second)
	r.s = next
	r.report(t)
	require.EqualValues(t, 1, sourceRead(t, next).Completed)
	r.due(t)
	require.True(t, r.settle(t))
}

// 没有退出的旧副本不能向恢复后的登记写入旧流的序号，巡检时退出。与恢复同时登记也一样。封存期间核对过现有流的副本可以继续。
func TestRecoveryStaleReplica(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	stale := r.s
	old := []wf.SourceReceipt{{Sequence: 1}, {Sequence: 2}, {Sequence: 3}}
	require.Error(t, replica(stale).RecordSource(t.Context(), "EVENTS_0", deviceSource, old), "没有核对过的副本不能登记")
	next := r.replaced(t)
	require.ErrorIs(t, next.RecordSource(t.Context(), "EVENTS_0", deviceSource, old[:1]), wf.ErrSourceSealed)
	done := make(chan struct{})
	var group errgroup.Group
	for range 4 {
		group.Go(func() error {
			for {
				err := stale.RecordSource(t.Context(), "EVENTS_0", deviceSource, old)
				select {
				case <-done:
					return err
				default:
				}
			}
		})
	}
	recovered(t, next)
	close(done)
	require.ErrorIs(t, group.Wait(), wf.ErrSourceRenewed)
	require.Zero(t, sourceRead(t, next).Completed)
	require.ErrorIs(t, stale.InspectSource(t.Context(), "EVENTS_0", deviceSource), wf.ErrSourceRenewed)

	// 旧副本巡检过现有流，也不能改为承认它。
	require.Error(t, stale.RecordSource(t.Context(), "EVENTS_0", deviceSource, old))
	require.NoError(t, next.RecordSource(t.Context(), "EVENTS_0", deviceSource, old[:1]))
	require.EqualValues(t, 1, sourceRead(t, next).Completed)

	// 再次重建并恢复之后，它保留的投递同样过期。
	require.NoError(t, next.InspectSource(t.Context(), "EVENTS_0", deviceSource))
	recovered(t, r.replaced(t))
	require.ErrorIs(t, next.RecordSource(t.Context(), "EVENTS_0", deviceSource, old), wf.ErrSourceRenewed)
	require.ErrorIs(t, next.InspectSource(t.Context(), "EVENTS_0", deviceSource), wf.ErrSourceRenewed)
}

// 运行中的副本断线后连到另一套 NATS，可能保留着那里的投递。发现流不同就封存并退出，连回来也不能再登记，
// 否则那边的序号会记到现有流上。重新启动后只认当时连到的流，不会反复退出。
func TestRecoveryMovedReplica(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	ctx, home, other := t.Context(), r.s.Bus, elsewhere(t)
	foreign := []wf.SourceReceipt{{Sequence: 2}, {Sequence: 3}}
	r.s.Bus = other
	require.ErrorIs(t, r.s.InspectSource(ctx, "EVENTS_0", deviceSource), wf.ErrSourceRenewed)
	require.Equal(t, sourceReplaced, sourceRead(t, r.s).GapReason)
	r.s.Bus = home
	src, _ := onlySealed(t, r.s)
	require.Equal(t, KeepPosition, src.Action)
	recovered(t, r.s)
	require.Error(t, r.s.RecordSource(ctx, "EVENTS_0", deviceSource, foreign))
	require.ErrorIs(t, r.s.InspectSource(ctx, "EVENTS_0", deviceSource), wf.ErrSourceRenewed)
	require.EqualValues(t, 1, sourceRead(t, r.s).Completed)

	restarted := &Sources{Store: r.s.Store, Bus: other, Partitions: 1}
	for range 3 {
		err := restarted.InspectSource(ctx, "EVENTS_0", deviceSource)
		require.ErrorIs(t, err, wf.ErrSourceSealed)
		require.NotErrorIs(t, err, wf.ErrSourceRenewed)
	}
	recovered(t, r.s)
	require.NoError(t, replica(r.s).InspectSource(ctx, "EVENTS_0", deviceSource))

	// 封存写不进去时也要退出。
	moved := replica(r.s)
	require.NoError(t, moved.InspectSource(ctx, "EVENTS_0", deviceSource))
	moved.Bus = other
	require.NoError(t, r.db.transaction(ctx, audit.PlatformTenantID, func(_ context.Context, tx *gorm.DB) error {
		require.NoError(t, tx.Exec("SELECT id FROM rule_source_progress FOR UPDATE").Error)
		short, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		require.ErrorIs(t, moved.InspectSource(short, "EVENTS_0", deviceSource), wf.ErrSourceRenewed)
		return nil
	}))
	require.Error(t, moved.RecordSource(ctx, "EVENTS_0", deviceSource, foreign))
	require.Equal(t, sourceRecovered, sourceRead(t, r.s).GapReason)
}

// 结算比每分钟一次的巡检频繁，可能先看到流不同并写入封存。副本同样不能再登记，并在下一次巡检时退出。
func TestRecoveryMovedSettlement(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	ctx, home, other := t.Context(), r.s.Bus, elsewhere(t)
	_, err := other.JetStream().CreateConsumer(ctx, "EVENTS_0", jetstream.ConsumerConfig{
		Durable: deviceSource, AckPolicy: jetstream.AckExplicitPolicy, FilterSubjects: []string{mq.EventsFilter()},
	})
	require.NoError(t, err)
	r.s.Bus = other
	_, err = r.s.VerifyWindow(ctx, wf.SourceWindow{
		DeviceID: r.cat.b.DeviceID, Source: re.Property, Wake: &wf.Wake{},
	})
	require.ErrorIs(t, err, wf.ErrSourceSealed)
	require.Equal(t, sourceReplaced, sourceRead(t, r.s).GapReason)

	r.s.Bus = home
	recovered(t, r.s)
	foreign := []wf.SourceReceipt{{Sequence: 2}, {Sequence: 3}}
	require.Error(t, r.s.RecordSource(ctx, "EVENTS_0", deviceSource, foreign))
	require.EqualValues(t, 1, sourceRead(t, r.s).Completed)
	require.ErrorIs(t, r.s.InspectSource(ctx, "EVENTS_0", deviceSource), wf.ErrSourceRenewed)
}

// 连错 NATS 造成的封存在改正后解除：保留已登记的位置，舍弃另一套环境混入的序号，不需要重新启动。
// 混入的序号留下来时，相同序号的新上报会被当成已处理，还在途就按缺报告警。
func TestRecoverySameStream(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	r.arrive(t)
	r.settled(t, wf.SourceReceipt{Sequence: 3}, wf.SourceReceipt{Sequence: 5}, wf.SourceReceipt{Sequence: 6})
	wrong := &Sources{Store: r.s.Store, Bus: elsewhere(t), Partitions: 1}
	require.Error(t, wrong.InspectSource(t.Context(), "EVENTS_0", deviceSource))
	require.Error(t, wrong.RecordSource(t.Context(), "EVENTS_0", deviceSource, []wf.SourceReceipt{{Sequence: 4}}))

	r.clk.Advance(5 * time.Second)
	src, _ := onlySealed(t, r.s)
	require.Equal(t, KeepPosition, src.Action)
	require.Equal(t, src.Registered.Created, src.Current.Created)
	require.EqualValues(t, 2, src.Current.Last)
	recovered(t, r.s)
	row := sourceRead(t, r.s)
	require.Equal(t, sourceRecovered, row.GapReason)
	require.True(t, row.PartitionGapEnd.Equal(r.db.now().Add(clockMargin)),
		"封存期间的上报可能写到了另一套环境，也是缺口")
	require.EqualValues(t, 1, row.Completed)
	require.JSONEq(t, "[]", string(row.Sparse))
	require.NoError(t, r.s.InspectSource(t.Context(), "EVENTS_0", deviceSource), "流没有更换，正在运行的副本不必退出")

	r.clk.Advance(3 * time.Second)
	r.settled(t, wf.SourceReceipt{Sequence: 2})
	require.EqualValues(t, 2, sourceRead(t, r.s).Completed)
	r.due(t)
	require.False(t, r.settle(t), "跨越缺口，重新计时")
	r.arrive(t)
	r.due(t)
	require.False(t, r.settle(t), "第 3 条还在途，不能当成已处理")
	r.settled(t, wf.SourceReceipt{Sequence: 3})
	r.clk.Advance(time.Second)
	require.True(t, r.settle(t))
}

// 摘要只对核对过的状态有效。现有流收到新消息不影响，再次重建、再次封存后须重新核对，重复执行不再登记缺口。
func TestRecoveryDigest(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	next := r.replaced(t)
	ctx := t.Context()
	_, first := onlySealed(t, next)
	r.arrive(t)
	_, again := onlySealed(t, next)
	require.Equal(t, first, again)
	r.replaced(t)
	before := sourceRead(t, next)
	_, err := next.Recover(ctx, first, recoveryOperator)
	require.ErrorContains(t, err, "摘要不符")
	require.Equal(t, before, sourceRead(t, next))

	_, digest := onlySealed(t, next)
	var group errgroup.Group
	// 先占住这一行，等几次恢复都已开始再放开，使它们确实同时执行。
	require.NoError(t, r.db.transaction(ctx, audit.PlatformTenantID, func(_ context.Context, tx *gorm.DB) error {
		if err := tx.Exec("SELECT id FROM rule_source_progress FOR UPDATE").Error; err != nil {
			return err
		}
		for range 3 {
			group.Go(func() error {
				_, err := next.Recover(ctx, digest, recoveryOperator)
				return err
			})
		}
		require.Eventually(t, func() bool {
			var n int
			err := tx.Raw("SELECT count(*) FROM pg_locks WHERE NOT granted").Scan(&n).Error
			return err == nil && n == 3
		}, 20*time.Second, 10*time.Millisecond)
		return nil
	}))
	require.NoError(t, group.Wait())
	records := recoveryAudits(t, next)
	require.Len(t, records, 1, "同时执行只恢复一次")
	require.Equal(t, "rule", records[0].GetActor().GetId())
	old, current := records[0].GetOldValue().AsMap(), records[0].GetNewValue().AsMap()
	require.Equal(t, recoveryOperator, current["operator"])
	require.Equal(t, digest, current["digest"])
	was, now := old["sources"].([]any)[0].(map[string]any), current["sources"].([]any)[0].(map[string]any)
	require.Equal(t, sourceReplaced, was["reason"])
	require.Equal(t, before.StreamSince.UTC().Format(time.RFC3339Nano), was["created"])
	require.Equal(t, "1", was["completed"])
	require.Equal(t, sourceRecovered, now["reason"])
	require.Equal(t, "0", now["completed"])
	after := sourceRead(t, next)
	r.clk.Advance(time.Minute)
	got, err := next.Recover(ctx, digest, recoveryOperator)
	require.NoError(t, err)
	require.Empty(t, got.Sources)
	require.Equal(t, after, sourceRead(t, next))
	require.Len(t, recoveryAudits(t, next), 1)

	r.replaced(t)
	_, err = next.Recover(ctx, digest, recoveryOperator)
	require.ErrorContains(t, err, "摘要不符", "旧摘要不能解除新的封存")
}

// 等待 NATS 应答期间不能占着登记的行锁，否则全部副本都不能登记位置（PG-43）。
func TestRecoverySamplesOutsideTransaction(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	r.replaced(t)
	proxy := mqtest.NewProxy(t, strings.TrimPrefix(r.s.Bus.NATS().ConnectedUrl(), "nats://"))
	slow := &Sources{Store: r.s.Store, Bus: busAt(t, "nats://"+proxy.Addr()), Partitions: 1}
	t.Cleanup(proxy.Cut) // 先断开，关闭连接时不必等挂起的服务端
	_, digest := onlySealed(t, slow)
	proxy.Hang()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := slow.Recover(ctx, digest, recoveryOperator)
		done <- err
	}()
	require.Never(t, func() bool {
		var n int
		err := r.db.transaction(t.Context(), audit.PlatformTenantID, func(_ context.Context, tx *gorm.DB) error {
			return tx.Raw(`SELECT count(*) FROM pg_locks WHERE mode='RowShareLock'
 AND relation='rule_source_progress'::regclass`).Scan(&n).Error
		})
		return err != nil || n > 0
	}, time.Second, 20*time.Millisecond)
	cancel()
	require.Error(t, <-done)
	require.Equal(t, sourceReplaced, sourceRead(t, r.s).GapReason)
}

// 上一版本的副本最后写入的登记，恢复时也要把它停止判断的时段并入界限。
func TestRecoveryFromLegacyReplica(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	next := r.replaced(t)
	r.clk.Advance(time.Second)
	written := r.db.now()
	require.NoError(t, next.transaction(t.Context(), func(tx *gorm.DB) error {
		return one(tx.Exec("UPDATE rule_source_progress SET updated_at=? WHERE stream_name='EVENTS_0'", written))
	}))
	recovered(t, next)
	require.True(t, sourceRead(t, next).PartitionGapEnd.After(written.Add(legacyWindow)))
}

// 代理仍在报告无法定位的丢失，或流还没有重建时，跳过这条来源，不挡住其他来源。
func TestRecoverySkipsUnavailableStream(t *testing.T) {
	r := newGapRig(t)
	r.report(t)
	ctx := t.Context()
	skipped := func(note string) {
		t.Helper()
		before, audits := sourceRead(t, r.s), len(recoveryAudits(t, r.s))
		found, err := r.s.Sealed(t.Context())
		require.NoError(t, err)
		i := slices.IndexFunc(found.Sources, func(src SealedSource) bool { return src.Stream == "EVENTS_0" })
		_, err = r.s.Recover(t.Context(), found.Digest, recoveryOperator)
		require.NoError(t, err)
		require.Equal(t, before, sourceRead(t, r.s))
		src, _ := onlySealed(t, r.s)
		require.Equal(t, "EVENTS_0", src.Stream, "其他来源已经恢复")
		require.Equal(t, RebuildStream, found.Sources[i].Action)
		require.Contains(t, found.Sources[i].Note, note)
		require.Len(t, recoveryAudits(t, r.s), audits+len(found.Sources)-1)
	}
	// 真实代理只在存储损坏时报告丢失，这里直接登记它的结论。
	require.Error(t, r.s.update(ctx, "EVENTS_0", deviceSource, nil, func(_ *gorm.DB, row *sourceRow) error {
		row.replace(r.db.now(), observe.GapUnlocatedLoss)
		return nil
	}))
	opts := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(ctx, r.s.Bus.JetStream(), mq.DomainStream(opts)))
	require.NoError(t, r.s.InspectSource(ctx, mq.StreamDomain, "rule-alarm"))
	rebuild(t, r.s, mq.DomainStream(opts))
	require.Error(t, replica(r.s).InspectSource(ctx, mq.StreamDomain, "rule-alarm"))
	skipped("仍在报告")
	require.NoError(t, r.s.Bus.JetStream().DeleteStream(ctx, "EVENTS_0"))
	skipped("不存在")
	_, err := r.s.Bus.JetStream().CreateStream(ctx, mq.EventsStream(0, mq.StreamOptions{}))
	require.NoError(t, err)
	src, _ := onlySealed(t, r.s)
	require.Equal(t, ReplaceStream, src.Action)
	recovered(t, r.s)
	require.Equal(t, sourceRecovered, sourceRead(t, r.s).GapReason)
	require.Len(t, recoveryAudits(t, r.s), 2)
}

// DOMAIN 与 TIMERS 用同一条命令恢复，一条流上的每个消费者各有登记。遥测日志只列出，须更换来源代。
func TestRecoverySharedStreams(t *testing.T) {
	_, s, _ := sourceRig(t)
	ctx, opts := t.Context(), mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(ctx, s.Bus.JetStream(), mq.DomainStream(opts), mq.TimerStream(opts)))
	shared := []sourceKey{
		{mq.StreamDomain, "rule-alarm"}, {mq.StreamDomain, "rule-notify"}, {mq.StreamTimers, "rule-timer"},
	}
	for _, key := range shared {
		require.NoError(t, s.InspectSource(ctx, key.stream, key.durable))
	}
	rebuild(t, s, mq.DomainStream(opts))
	rebuild(t, s, mq.TimerStream(opts))
	next := replica(s)
	for _, key := range shared {
		require.Error(t, next.InspectSource(ctx, key.stream, key.durable))
	}
	log := telemetryStream(0)
	require.Error(t, s.update(ctx, log, deviceSource, &sourceRow{StreamSince: s.Store.now(), CheckedAt: s.Store.now()},
		func(_ *gorm.DB, row *sourceRow) error {
			row.replace(s.Store.now(), observe.GapStreamReplaced)
			return nil
		}))
	got, err := next.Sealed(ctx)
	require.NoError(t, err)
	require.Len(t, got.Sources, 4)
	for i, want := range append(shared[:2:2], sourceKey{log, deviceSource}, shared[2]) {
		src := got.Sources[i]
		require.Equal(t, want, sourceKey{src.Stream, src.Durable})
		if src.Stream == log {
			require.Equal(t, ChangeEpoch, src.Action)
			require.Nil(t, src.Current)
		} else {
			require.Equal(t, ReplaceStream, src.Action)
		}
	}
	_, err = next.Recover(ctx, got.Digest, recoveryOperator)
	require.NoError(t, err)
	require.Len(t, recoveryAudits(t, next), 1)
	for _, key := range shared {
		require.ErrorIs(t, s.InspectSource(ctx, key.stream, key.durable), wf.ErrSourceRenewed)
		require.NoError(t, next.InspectSource(ctx, key.stream, key.durable))
		require.NoError(t, next.RecordSource(ctx, key.stream, key.durable, []wf.SourceReceipt{{Sequence: 1, Lost: true}}))
	}
	left, _ := onlySealed(t, next)
	require.Equal(t, log, left.Stream, "遥测日志保持封存")
	again, err := next.Sealed(ctx)
	require.NoError(t, err)
	_, err = next.Recover(ctx, again.Digest, recoveryOperator)
	require.NoError(t, err)
	require.Len(t, recoveryAudits(t, next), 1, "没有可恢复的来源时不写审计")
}
