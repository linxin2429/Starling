package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

type env struct {
	conn  *mq.Conn
	epoch uuid.UUID
	log   *Log
	state *State
}

func newEnv(t *testing.T, partitions int) *env {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.RunServer(t)}
	cfg.Partitions = partitions
	conn, err := mq.Connect(t.Context(), cfg, mq.WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	opts := mq.StreamOptions{MaxBytes: 64 << 20}
	require.NoError(t, mq.EnsureStreams(t.Context(), conn.JetStream(),
		mq.TelemetryStreams(partitions, opts, opts, opts, opts)...))
	e := &env{conn: conn, epoch: idgen.New()}
	e.log, err = NewLog(conn, "processor", "test", e.epoch, partitions)
	require.NoError(t, err)
	e.state = NewState(conn, e.epoch)
	return e
}

func at(seq int64, index int32, last bool) Source {
	return Source{Sequence: seq, Index: index, Last: last}
}

func frame(through Source, records ...string) *eventv1.TelemetryFrame {
	f := &eventv1.TelemetryFrame{Through: through.proto()}
	for i, r := range records {
		f.Records = append(f.Records, &eventv1.TelemetryRecord{
			Event: []byte(r), Sequence: max(through.Sequence, 1), Index: int32(i),
		})
	}
	return f
}

func (e *env) append(t *testing.T, tail Tail, through Source, records ...string) Tail {
	t.Helper()
	next, err := e.log.Append(t.Context(), 0, tail, frame(through, records...))
	require.NoError(t, err)
	return next
}

func TestAppendComparesTail(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	ctx := t.Context()
	empty, err := e.log.Tail(ctx, 0)
	require.NoError(t, err)
	require.Zero(t, empty.Sequence)
	first := e.append(t, empty, at(1, 1, false), "a")
	require.EqualValues(t, 1, first.Sequence)

	// 另一个写者仍持有旧末尾。它算出的结果不同，也不能写入（模型 Commit 的 fence）。
	_, err = e.log.Append(ctx, 0, empty, frame(at(1, 2, true), "b"))
	require.ErrorIs(t, err, ErrConflict)
	tail, err := e.log.Tail(ctx, 0)
	require.NoError(t, err)
	require.Equal(t, at(1, 1, false), tail.Through())
	require.Equal(t, []byte("a"), tail.Frame.GetRecords()[0].GetEvent())
	require.Equal(t, "test", tail.Frame.GetWriter())

	// 区间必须接续末帧，不能回退或停在原处的更早位置。
	_, err = e.log.Append(ctx, 0, tail, frame(at(1, 0, false), "c"))
	require.ErrorContains(t, err, "不接续")
	// 终点与末帧相同的是空帧，用于让旧末帧可以裁剪。
	blank := e.append(t, tail, at(1, 1, false))
	require.EqualValues(t, 2, blank.Sequence)
}

func TestAppendOneWinner(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	tail, err := e.log.Tail(t.Context(), 0)
	require.NoError(t, err)
	for round := range int64(50) {
		results := make([]error, 2)
		tails := make([]Tail, 2)
		var g sync.WaitGroup
		for w := range results {
			g.Go(func() {
				tails[w], results[w] = e.log.Append(t.Context(), 0, tail, frame(at(round+1, 0, true), fmt.Sprint(w)))
			})
		}
		g.Wait()
		winner := 0
		if results[0] != nil {
			winner = 1
		}
		require.NoError(t, results[winner])
		require.ErrorIs(t, results[1-winner], ErrConflict)
		tail, err = e.log.Tail(t.Context(), 0)
		require.NoError(t, err)
		require.Equal(t, tails[winner].Sequence, tail.Sequence)
		require.Equal(t, fmt.Sprint(winner), string(tail.Frame.GetRecords()[0].GetEvent()))
	}
}

func TestTailRequiresLastFrame(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	tail, err := e.log.Tail(t.Context(), 0)
	require.NoError(t, err)
	for i := range int64(3) {
		tail = e.append(t, tail, at(i+1, 0, true), "x")
	}
	require.Error(t, e.log.purge(t.Context(), mq.StreamTelemetry, 0, 3, 3), "不能清掉末帧")
	require.Error(t, e.log.purge(t.Context(), mq.StreamTelemetry, 0, 0, 3), "拒绝无条件清理")
	require.NoError(t, e.log.purge(t.Context(), mq.StreamTelemetry, 0, 2, 3))
	kept, err := e.log.Tail(t.Context(), 0)
	require.NoError(t, err)
	require.Equal(t, at(3, 0, true), kept.Through())

	// 末帧被绕过封装清掉后，不能当成新建的空流从头写（模型 Commit 的 tail）。
	s, err := e.conn.JetStream().Stream(t.Context(), mq.PartitionStreamName(mq.StreamTelemetry, 0))
	require.NoError(t, err)
	require.NoError(t, s.Purge(t.Context()))
	_, err = e.log.Tail(t.Context(), 0)
	require.ErrorIs(t, err, ErrLost)
}

func TestFollowReportsGap(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	tail, err := e.log.Tail(t.Context(), 0)
	require.NoError(t, err)
	for i := range int64(5) {
		tail = e.append(t, tail, at(i+1, 0, true), fmt.Sprint(i))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	read := func(after uint64, want int) ([]Message, error) {
		f, err := e.log.Follow(ctx, mq.StreamTelemetry, 0, after)
		require.NoError(t, err)
		defer f.Close()
		var out []Message
		for len(out) < want {
			got, err := f.Next(ctx, nil, want-len(out), 1<<20)
			if err != nil {
				return out, err
			}
			out = append(out, got...)
		}
		return out, nil
	}
	got, err := read(2, 3)
	require.NoError(t, err)
	require.EqualValues(t, 3, got[0].Sequence)
	require.EqualValues(t, 5, got[2].Sequence)
	f, err := DecodeFrame(&got[0].Message)
	require.NoError(t, err)
	require.Equal(t, "2", string(f.GetRecords()[0].GetEvent()))

	require.NoError(t, e.log.purge(ctx, mq.StreamTelemetry, 0, 3, 5))
	_, err = read(1, 1)
	var gap *GapError
	require.ErrorAs(t, err, &gap)
	require.Equal(t, GapError{Want: 2, Got: 4}, *gap)
}

func TestFullLogRecoversWithoutHole(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	js, ctx := e.conn.JetStream(), t.Context()
	cfg := mq.TelemetryStream(0, mq.StreamOptions{MaxBytes: 4096})
	require.NoError(t, js.DeleteStream(ctx, cfg.Name))
	_, err := js.CreateStream(ctx, cfg)
	require.NoError(t, err)
	tail, err := e.log.Tail(ctx, 0)
	require.NoError(t, err)
	var i int64
	for {
		i++
		next, err := e.log.Append(ctx, 0, tail, frame(at(i, 0, true), "x"))
		if err != nil {
			require.ErrorIs(t, err, ErrFull)
			break
		}
		tail = next
	}
	require.NoError(t, e.log.purge(ctx, mq.StreamTelemetry, 0, tail.Sequence-1, tail.Sequence))
	next := e.append(t, tail, at(i, 0, true), "x")
	require.Equal(t, tail.Sequence+1, next.Sequence)
}

func TestStateRejectsStaleWriter(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 2)
	ctx := t.Context()
	old, err := e.state.SourcePosition(ctx, 0)
	require.NoError(t, err)
	require.Zero(t, old.Revision)
	first, err := e.state.SaveSourcePosition(ctx, 0, at(1, 0, true), old.Revision)
	require.NoError(t, err)
	newer, err := e.state.SaveSourcePosition(ctx, 0, at(2, 0, true), first.Revision)
	require.NoError(t, err)
	// 失去分区的写者补写旧位置时被拒绝，位置不会倒退。
	_, err = e.state.SaveSourcePosition(ctx, 0, at(1, 5, true), first.Revision)
	require.ErrorIs(t, err, ErrStale)
	got, err := e.state.SourcePosition(ctx, 0)
	require.NoError(t, err)
	require.Equal(t, newer, got)
	other := NewState(e.conn, idgen.New())
	_, err = other.SourcePosition(ctx, 0)
	require.ErrorIs(t, err, ErrEpoch)
}

func TestRosterAndSwitch(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 2)
	ctx := t.Context()
	names, err := e.state.Readers(ctx)
	require.NoError(t, err)
	require.Empty(t, names)
	require.NoError(t, e.state.AddReader(ctx, "rule-eval", 2))
	require.NoError(t, e.state.AddReader(ctx, "data-writer-tdengine", 2))
	require.NoError(t, e.state.AddReader(ctx, "rule-eval", 2))
	names, err = e.state.Readers(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"data-writer-tdengine", "rule-eval"}, names)
	at, err := e.state.ReaderPosition(ctx, ReaderRule, 1)
	require.NoError(t, err)
	require.NotZero(t, at.Revision)
	require.False(t, at.Served, "加入名单只写初始位置，不代表已有读者处理")
	require.Zero(t, at.Sequence)
	require.NoError(t, e.state.RemoveReader(ctx, "data-writer-tdengine"))
	require.Error(t, e.state.RemoveReader(ctx, "rule-eval"), "最后一个读者不能移除")
}

// 读者登记新来源之前写入的数据不会计入窗口截点（模型 Window 的 register），所以缺少任何一项都不能打开开关。
func TestSwitchRequiresReadiness(t *testing.T) {
	t.Parallel()
	const partitions = 2
	e := newEnv(t, partitions)
	ctx := t.Context()
	set := func(enabled ...int) error {
		_, rev, err := e.state.Switch(ctx)
		require.NoError(t, err)
		return e.state.SetSwitch(ctx, enabled, partitions, rev)
	}
	require.NoError(t, set(), "关闭不需要条件")
	require.ErrorIs(t, set(0), ErrUnregistered)
	_, err := NewOwners(e.state, clock.Real(), "a", partitions).Renew(ctx, nil)
	require.NoError(t, err)
	for i, name := range RequiredReaders() {
		require.ErrorIs(t, set(0), ErrUnregistered, "只有 %d 个读者就绪", i)
		require.NoError(t, e.state.AddReader(ctx, name, partitions))
		for p := range partitions {
			require.ErrorIs(t, set(0), ErrUnregistered)
			at, err := e.state.ReaderPosition(ctx, name, p)
			require.NoError(t, err)
			_, err = e.state.SaveReaderPosition(ctx, name, p, 0, at.Revision)
			require.NoError(t, err)
		}
	}
	require.Error(t, set(2), "分区越界")
	require.NoError(t, set(1, 0, 1))
	sw, rev, err := NewState(e.conn, uuid.Nil).Switch(ctx)
	require.NoError(t, err)
	require.Equal(t, Switch{Epoch: e.epoch.String(), Partitions: []int{0, 1}}, sw)
	require.ErrorIs(t, e.state.SetSwitch(ctx, nil, partitions, rev-1), ErrStale)
	require.NoError(t, set())
}

// 服务停止后留下的归属和位置不能算就绪，否则打开后没有副本处理，上报会一直积压。
func TestSwitchRejectsStoppedServices(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	ctx := t.Context()
	e.state.alive = 2 * time.Second
	owners := NewOwners(e.state, clock.Real(), "a", 1)
	names := RequiredReaders()
	renew := func() {
		_, err := owners.Renew(ctx, nil)
		require.NoError(t, err)
	}
	refresh := func(names ...string) {
		for _, name := range names {
			at, err := e.state.ReaderPosition(ctx, name, 0)
			require.NoError(t, err)
			_, err = e.state.SaveReaderPosition(ctx, name, 0, 0, at.Revision)
			require.NoError(t, err)
		}
	}
	for _, name := range names {
		require.NoError(t, e.state.AddReader(ctx, name, 1))
	}
	renew()
	refresh(names...)
	require.NoError(t, e.state.Ready(ctx, 1))
	require.Eventually(t, func() bool { return e.state.Ready(ctx, 1) != nil }, patience, 50*time.Millisecond)
	refresh(names...)
	require.ErrorContains(t, e.state.Ready(ctx, 1), "没有处理器")
	renew()
	require.NoError(t, e.state.Ready(ctx, 1))
	require.Eventually(t, func() bool { return e.state.Ready(ctx, 1) != nil }, patience, 50*time.Millisecond)
	renew()
	refresh(names[1:]...)
	require.ErrorContains(t, e.state.Ready(ctx, 1), "读者 "+names[0]+" 已停止处理分区 0")
}

func TestStateRequiresRegistration(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	require.NoError(t, e.conn.JetStream().DeleteStream(t.Context(), mq.StreamTelemetryState))
	_, _, err := NewState(e.conn, e.epoch).Switch(t.Context())
	require.ErrorIs(t, err, ErrUnregistered)
	cfg := mq.TelemetryStateStream(mq.StreamOptions{})
	cfg.AllowDirect = true
	_, err = e.conn.JetStream().CreateStream(t.Context(), cfg)
	require.NoError(t, err)
	_, _, err = NewState(e.conn, e.epoch).Switch(t.Context())
	require.ErrorIs(t, err, mq.ErrStreamMismatch)
}

func message(m *nats.Msg) *mq.Message {
	return &mq.Message{Subject: m.Subject, Header: m.Header, Data: m.Data}
}

func TestUplinkFrameRoundTrip(t *testing.T) {
	t.Parallel()
	b := mq.NewBuilder("connector", nil, nil)
	entries := []*eventv1.UplinkFrameEntry{{Envelope: []byte("bad envelope")}, {Envelope: []byte("b"), Traceparent: "00-1"}}
	id := idgen.New()
	msg, err := BuildUplink(t.Context(), b, id, 3, entries)
	require.NoError(t, err)
	require.Equal(t, "iot.telraw.3", msg.Subject)
	require.Equal(t, id.String(), msg.Header.Get(mq.HeaderMsgID))
	require.Empty(t, msg.Header.Get(mq.HeaderTenant), "一帧含多个租户")
	got, err := DecodeUplink(message(msg))
	require.NoError(t, err)
	require.Equal(t, "bad envelope", string(got.GetEntries()[0].GetEnvelope()))

	_, err = BuildUplink(t.Context(), b, id, 0, nil)
	require.ErrorIs(t, err, ErrTooLarge)
	for name, mutate := range map[string]func(*nats.Msg){
		"截断":     func(m *nats.Msg) { m.Data = m.Data[:len(m.Data)-2] },
		"缺少编码":   func(m *nats.Msg) { m.Header.Del(HeaderCodec) },
		"声明过短":   func(m *nats.Msg) { m.Header.Set(HeaderSize, "3") },
		"声明超限":   func(m *nats.Msg) { m.Header.Set(HeaderSize, "4194305") },
		"声明前导零":  func(m *nats.Msg) { m.Header.Set(HeaderSize, "0"+m.Header.Get(HeaderSize)) },
		"类型不符":   func(m *nats.Msg) { m.Header.Set(mq.HeaderType, mq.CETypeTelemetryFramed) },
		"不是压缩内容": func(m *nats.Msg) { m.Data = []byte("plain") },
	} {
		bad := &nats.Msg{Subject: msg.Subject, Header: nats.Header{}, Data: append([]byte(nil), msg.Data...)}
		for k, v := range msg.Header {
			bad.Header[k] = append([]string(nil), v...)
		}
		mutate(bad)
		_, err := DecodeUplink(message(bad))
		require.ErrorIs(t, err, ErrCorrupt, name)
	}
}

func TestInflateBounded(t *testing.T) {
	t.Parallel()
	c, err := codec()
	require.NoError(t, err)
	// 压缩炸弹：声明很小，内容展开后远超上限。
	bomb := c.enc.EncodeAll(make([]byte, 64<<20), nil)
	h := nats.Header{HeaderCodec: {codecZstd}, HeaderSize: {"100"}}
	_, err = open(h, bomb)
	require.ErrorIs(t, err, ErrCorrupt)
	_, err = seal([]byte(strings.Repeat("a", MaxInflated+1)), nats.Header{})
	require.ErrorIs(t, err, ErrTooLarge)
}

func TestParseSource(t *testing.T) {
	t.Parallel()
	for _, s := range []Source{{}, at(1, 0, true), at(9, 255, false)} {
		got, err := ParseSource(s.String())
		require.NoError(t, err)
		require.Equal(t, s, got)
	}
	for _, raw := range []string{"", "1.0", "1.0.2", "01.0.1", "1.256.0", "-1.0.0", "0.1.0", "0.0.1", "1.0.0.0"} {
		_, err := ParseSource(raw)
		require.ErrorIs(t, err, ErrCorrupt, raw)
	}
	require.EqualValues(t, 0, Source{}.Complete())
	require.EqualValues(t, 4, at(5, 3, false).Complete(), "只处理了一部分的帧不算完成")
	require.EqualValues(t, 5, at(5, 3, true).Complete())
}

func FuzzDecodeUplink(f *testing.F) {
	b := mq.NewBuilder("connector", nil, nil)
	msg, err := BuildUplink(f.Context(), b, idgen.New(), 0, []*eventv1.UplinkFrameEntry{{Envelope: []byte("a")}})
	require.NoError(f, err)
	f.Add(msg.Header.Get(HeaderSize), msg.Data)
	f.Add("4194304", []byte{0x28, 0xb5, 0x2f, 0xfd})
	f.Fuzz(func(t *testing.T, size string, data []byte) {
		h := nats.Header{HeaderCodec: {codecZstd}, HeaderSize: {size}, mq.HeaderType: {mq.CETypeUplinkFramed}}
		got, err := DecodeUplink(&mq.Message{Header: h, Data: data})
		if err != nil {
			require.ErrorIs(t, err, ErrCorrupt)
			return
		}
		require.NotEmpty(t, got.GetEntries())
	})
}

func FuzzDecodeFrame(f *testing.F) {
	msg, err := build(f.Context(), mq.NewBuilder("processor", nil, nil), &mq.Event{
		Subject: mq.TelemetrySubject(0), Type: mq.CETypeTelemetryFramed,
	}, &eventv1.TelemetryFrame{
		SourceEpoch: idgen.NewString(), Start: Source{}.proto(), Through: at(1, 0, true).proto(),
	})
	require.NoError(f, err)
	f.Add(msg.Header.Get(HeaderSize), msg.Data)
	f.Fuzz(func(t *testing.T, size string, data []byte) {
		h := nats.Header{HeaderCodec: {codecZstd}, HeaderSize: {size}, mq.HeaderType: {mq.CETypeTelemetryFramed}}
		got, err := DecodeFrame(&mq.Message{Header: h, Data: data})
		if err != nil {
			require.ErrorIs(t, err, ErrCorrupt)
			return
		}
		require.True(t, Contiguous(SourceOf(got.GetStart()), got))
	})
}
