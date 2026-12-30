package ingest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"math"
	"strings"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// lostReply 让真实请求先落盘，再替换调用者看到的返回值，复现未决提交。
type lostReply struct {
	jetstream.JetStream
	replace func(*jetstream.PubAck) (*jetstream.PubAck, error)
}

func (j lostReply) Publish(ctx context.Context, subject string, data []byte, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	ack, err := j.JetStream.Publish(ctx, subject, data, opts...)
	if err != nil {
		return nil, err
	}
	return j.replace(ack)
}

func TestPlanMayRecoverButVerificationRequiresFreshAck(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	g := initial(t, s, 0)
	for i, reply := range []struct {
		name    string
		replace func(*jetstream.PubAck) (*jetstream.PubAck, error)
	}{
		{"超时", func(*jetstream.PubAck) (*jetstream.PubAck, error) { return nil, nats.ErrTimeout }},
		{"空确认", func(*jetstream.PubAck) (*jetstream.PubAck, error) { return nil, nil }},
		{"重复", func(a *jetstream.PubAck) (*jetstream.PubAck, error) { a.Duplicate = true; return a, nil }},
		{"错误流", func(a *jetstream.PubAck) (*jetstream.PubAck, error) { a.Stream = "UNEXPECTED"; return a, nil }},
		{"无序号", func(a *jetstream.PubAck) (*jetstream.PubAck, error) { a.Sequence = 0; return a, nil }},
		{"超大序号", func(a *jetstream.PubAck) (*jetstream.PubAck, error) { a.Sequence = math.MaxUint64; return a, nil }},
	} {
		t.Run(reply.name, func(t *testing.T) {
			unreliable := NewStoreFromJS(lostReply{s.js, reply.replace})
			seq := int64(i + 1)
			data := bytes.Repeat([]byte{byte(i + 1)}, partSize+7)
			reserved := 0
			plan, err := unreliable.Select(ctx, g, seq, "reply", data, func(size int) error { reserved = size; return nil })
			require.NoError(t, err)
			require.Equal(t, len(data), reserved)
			require.Equal(t, data, plan.Data)
			require.NotSame(t, &data[0], &plan.Data[0])
			require.ErrorIs(t, unreliable.Verify(ctx, g, 0, []Plan{plan}), ErrAmbiguous)
			// 已落盘的校验槽不能用来补做确认。成功路径要从最新 guard 重新选择。
			fresh, err := s.ReadGuard(ctx, g.Epoch, g.Partition)
			require.NoError(t, err)
			retry, ok, err := s.Lookup(ctx, fresh, seq, "reply")
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, s.Verify(ctx, fresh, 1, []Plan{retry}))
		})
	}
	unreliable := NewStoreFromJS(lostReply{s.js, func(*jetstream.PubAck) (*jetstream.PubAck, error) { return nil, nats.ErrTimeout }})
	uncertain, err := unreliable.AdvanceGuard(ctx, g, 8)
	require.ErrorIs(t, err, ErrAmbiguous)
	require.Zero(t, uncertain)
	_, err = s.Purge(ctx, uncertain, 1, 4)
	require.ErrorIs(t, err, ErrInvalid)
	now, err := s.ReadGuard(ctx, g.Epoch, g.Partition)
	require.NoError(t, err)
	require.EqualValues(t, 8, now.RetiredThrough)
	require.Greater(t, now.GuardSeq, g.GuardSeq)
	_, err = s.AdvanceGuard(ctx, g, 8)
	require.ErrorIs(t, err, ErrConflict)
}

func TestGuardCorruption(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	g := initial(t, s, 0)
	key, err := GuardSubject(epochID, 0)
	require.NoError(t, err)
	message := &eventv1.IngestGuard{FormatVersion: formatVersion, SourceEpoch: epochID, SourcePartition: new(int32(1)), BlockSize: 4}
	body, err := marshal(message)
	require.NoError(t, err)
	for _, bad := range [][]byte{{0xff}, {0x48, 1}, body} {
		g.GuardSeq, err = s.compareWrite(ctx, mq.StreamProcGuard, key, key, g.GuardSeq, bad)
		require.NoError(t, err)
		_, err = s.ReadGuard(ctx, epochID, 0)
		require.ErrorIs(t, err, ErrCorrupt)
	}
	// 即使正文正确，缺失 CAS 头或者带去重键也不能作为新的可信边界。
	message.SourcePartition = new(int32(0))
	body, err = marshal(message)
	require.NoError(t, err)
	_, err = s.js.Publish(ctx, key, body)
	require.NoError(t, err)
	_, err = s.ReadGuard(ctx, epochID, 0)
	require.ErrorIs(t, err, ErrCorrupt)
	_, err = s.js.Publish(ctx, key, body, jetstream.WithMsgID(idgen.NewString()))
	require.NoError(t, err)
	_, err = s.ReadGuard(ctx, epochID, 0)
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestPlanCorruptionDoesNotReselect(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	g := initial(t, s, 0)
	_, err := s.planStream(ctx, g)
	require.NoError(t, err)
	sum := sha256.Sum256([]byte("a"))
	head := &eventv1.IngestPlanHead{
		FormatVersion: formatVersion, SourceEpoch: g.Epoch, SourcePartition: new(int32(0)),
		Phase: "ingress", AttemptId: idgen.NewString(), SizeBytes: 1, InlineData: []byte("a"), Digest: sum[:],
	}
	var seq int64
	for name, mutate := range map[string]func(*eventv1.IngestPlanHead){
		"版本不兼容": func(v *eventv1.IngestPlanHead) { v.FormatVersion++ },
		"缺失分区":  func(v *eventv1.IngestPlanHead) { v.SourcePartition = nil },
		"旧代":    func(v *eventv1.IngestPlanHead) { v.SourceEpoch = idgen.NewString() },
		"阶段不匹配": func(v *eventv1.IngestPlanHead) { v.Phase = "decode" },
		"候选无效":  func(v *eventv1.IngestPlanHead) { v.AttemptId = "*" },
		"摘要不匹配": func(v *eventv1.IngestPlanHead) { v.InlineData = []byte("b") },
		"长度不匹配": func(v *eventv1.IngestPlanHead) { v.SizeBytes = 2 },
		"空":     func(v *eventv1.IngestPlanHead) { v.SizeBytes = 0 },
		"越界":    func(v *eventv1.IngestPlanHead) { v.SizeBytes = maxPlanSize + 1 },
		"内外混用":  func(v *eventv1.IngestPlanHead) { v.PartDigests = [][]byte{sum[:]} },
		"分片不够": func(v *eventv1.IngestPlanHead) {
			v.InlineData = nil
			v.SizeBytes = partSize + 1
			v.PartDigests = [][]byte{sum[:]}
		},
		"短摘要": func(v *eventv1.IngestPlanHead) {
			v.InlineData = nil
			v.SizeBytes = partSize + 1
			v.PartDigests = [][]byte{sum[:], {1}}
		},
		"缺失已选片": func(v *eventv1.IngestPlanHead) {
			v.InlineData = nil
			v.SizeBytes = partSize + 1
			v.PartDigests = [][]byte{sum[:], sum[:]}
		},
		"未知字段": func(v *eventv1.IngestPlanHead) { v.ProtoReflect().SetUnknown([]byte{0x78, 1}) },
	} {
		t.Run(name, func(t *testing.T) {
			seq++
			k, err := locate(g, seq, "ingress")
			require.NoError(t, err)
			msg := proto.CloneOf(head)
			msg.SourceSeq = seq
			mutate(msg)
			data, err := marshal(msg)
			require.NoError(t, err)
			_, err = s.compareWrite(ctx, k.stream, k.base+".head", k.base+".head", 0, data)
			require.NoError(t, err)
			_, ok, err := s.Lookup(ctx, g, seq, "ingress")
			require.ErrorIs(t, err, ErrCorrupt)
			require.False(t, ok)
			_, err = s.Select(ctx, g, seq, "ingress", []byte("replacement"))
			require.ErrorIs(t, err, ErrCorrupt)
		})
	}
}

func TestCorruptedFragmentAndConcurrentRetirement(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	g := initial(t, s, 0)
	data := bytes.Repeat([]byte{1}, partSize+2)
	p, err := s.Select(ctx, g, 1, "reply", data)
	require.NoError(t, err)
	stream, err := s.planStream(ctx, g)
	require.NoError(t, err)
	rec, err := s.read(ctx, stream, p.key.base+".head")
	require.NoError(t, err)
	var h eventv1.IngestPlanHead
	require.NoError(t, unmarshal(rec.Data, &h))
	h.PartDigests[1][0]++
	_, err = s.readParts(ctx, stream, p.key, &h)
	require.ErrorIs(t, err, ErrCorrupt)
	// 读头和读片之间清理，边界推进能证明该位置已经关闭。
	_, _, err = s.Lookup(ctx, g, 1, "reply", func(int) error {
		next, err := s.AdvanceGuard(ctx, g, 1)
		require.NoError(t, err)
		count, err := s.Purge(ctx, next, 1, 1)
		require.NoError(t, err)
		require.EqualValues(t, 3, count)
		return nil
	})
	require.ErrorIs(t, err, ErrConflict)
	require.NotErrorIs(t, err, ErrCorrupt)
}

func TestFullPlanCannotBlockGuard(t *testing.T) {
	s := storeAt(t, mqtest.RunServer(t), 1, 64<<10)
	ctx := t.Context()
	g := initial(t, s, 0)
	p, err := s.Select(ctx, g, 1, "ingress", []byte("retained"))
	require.NoError(t, err)
	for _, size := range []int{128 << 10, partSize + 1} {
		_, err = s.Select(ctx, g, 2, "ingress", make([]byte, size))
		require.True(t, mq.IsStreamFull(err), "%v", err)
		_, ok, err := s.Lookup(ctx, g, 2, "ingress")
		require.NoError(t, err)
		require.False(t, ok)
	}
	old, err := s.Select(ctx, g, 1, "ingress", make([]byte, 128<<10))
	require.NoError(t, err)
	require.Equal(t, p, old)
	require.NoError(t, s.Verify(ctx, g, 1, []Plan{p}))
	next, err := s.AdvanceGuard(ctx, g, 1)
	require.NoError(t, err)
	require.ErrorIs(t, s.Verify(ctx, g, 1, []Plan{p}), ErrConflict)
	n, err := s.Purge(ctx, next, 1, 1)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
}

func TestInvalidBindingsAndBudget(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	g := initial(t, s, 0)
	changed := g
	changed.Epoch = idgen.NewString()
	_, _, err := s.Lookup(ctx, changed, 1, "ingress")
	require.ErrorIs(t, err, mq.ErrStreamMismatch)
	_, err = s.Select(ctx, changed, 1, "ingress", []byte("invalid"))
	require.ErrorIs(t, err, mq.ErrStreamMismatch)
	_, err = s.AdvanceGuard(ctx, changed, 1)
	require.ErrorIs(t, err, mq.ErrStreamMismatch)
	changed.RetiredThrough = 4
	_, err = s.Count(ctx, changed, 1, 4)
	require.ErrorIs(t, err, mq.ErrStreamMismatch)
	_, err = s.Purge(ctx, changed, 1, 4)
	require.ErrorIs(t, err, mq.ErrStreamMismatch)

	_, err = s.Usage(ctx, 9)
	require.Error(t, err)
	_, err = s.compareWrite(ctx, "s", "key", "key", -1, []byte("bad"))
	require.ErrorIs(t, err, ErrInvalid)
	_, err = s.guardStream(ctx, "invalid")
	require.ErrorIs(t, err, ErrInvalid)
	_, err = s.planStream(ctx, Guard{})
	require.ErrorIs(t, err, ErrInvalid)
	_, err = marshal(&eventv1.IngestPlanHead{SourceEpoch: "\xff"})
	require.Error(t, err)

	small, err := s.Select(ctx, g, 2, "reply", []byte(strings.Repeat("x", 17<<10)))
	require.NoError(t, err)
	many := make([]Plan, 512)
	for i := range many {
		many[i] = small
	}
	require.ErrorIs(t, s.Verify(ctx, g, 0, many), ErrInvalid)
	s.ids = idgen.NewSequence()
	require.ErrorIs(t, s.Verify(ctx, g, 0, []Plan{small}), ErrInvalid)
	_, err = s.Select(ctx, g, 3, "reply", []byte("new"))
	require.ErrorIs(t, err, ErrInvalid)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = s.Usage(canceled, 1)
	require.ErrorIs(t, err, context.Canceled)
	_, err = s.ReadGuard(canceled, g.Epoch, 0)
	require.ErrorIs(t, err, context.Canceled)
	_, _, err = s.Lookup(canceled, g, 1, "reply")
	require.ErrorIs(t, err, context.Canceled)
	_, err = s.AdvanceGuard(canceled, g, 8)
	require.ErrorIs(t, err, context.Canceled)
	_, err = s.Count(canceled, Guard{Epoch: g.Epoch, BlockSize: 4, RetiredThrough: 8, GuardSeq: 1}, 1, 4)
	require.ErrorIs(t, err, context.Canceled)
}

func TestConditionHeadersMustMatchSubject(t *testing.T) {
	t.Parallel()
	guard := mq.StreamProcGuard
	plan := mq.PartitionStreamName(mq.StreamProcPlan, 0)
	valid := func(stream string) *jetstream.RawStreamMsg {
		return &jetstream.RawStreamMsg{
			Data:     []byte("record"),
			Sequence: 6,
			Header:   nats.Header{jetstream.ExpectedStreamHeader: {stream}, jetstream.ExpectedLastSubjSeqHeader: {"0"}},
		}
	}
	for _, stream := range []string{guard, plan} {
		msg := valid(stream)
		require.True(t, conditionalRecord(msg, stream))
		msg.Header.Set(jetstream.ExpectedLastSubjSeqHeader, "5")
		require.Equal(t, stream == guard, conditionalRecord(msg, stream))
		for _, seq := range []string{"01", "-1", "6", "7", "18446744073709551615"} {
			msg.Header.Set(jetstream.ExpectedLastSubjSeqHeader, seq)
			require.False(t, conditionalRecord(msg, stream))
		}
		for _, header := range []string{mq.HeaderMsgID, jetstream.ExpectedLastSubjSeqSubjHeader, jetstream.ExpectedLastSubjSeqHeader, jetstream.ExpectedStreamHeader} {
			msg := valid(stream)
			msg.Header.Add(header, "")
			require.False(t, conditionalRecord(msg, stream))
		}
	}
	msg := valid(guard)
	msg.Data = make([]byte, 2048)
	require.False(t, conditionalRecord(msg, guard))
}

func TestHeadCanonicalWire(t *testing.T) {
	t.Parallel()
	data := bytes.Repeat([]byte{42}, partSize)
	digest := sha256.Sum256(data)
	head := &eventv1.IngestPlanHead{
		FormatVersion: formatVersion, SourceEpoch: epochID, SourcePartition: new(int32(0)), SourceSeq: 42,
		Phase: "ingress", AttemptId: idgen.NewString(), SizeBytes: partSize, InlineData: data, Digest: digest[:],
	}
	wire, err := marshal(head)
	require.NoError(t, err)
	var decoded eventv1.IngestPlanHead
	require.NoError(t, decodeHead(wire, &decoded))
	require.True(t, proto.Equal(head, &decoded))
	require.Same(t, &wire[len(wire)-len(data)], &decoded.InlineData[0])
	require.Equal(t, len(data), cap(decoded.InlineData))
	for _, bad := range [][]byte{
		{0xff},
		{0x48, 1},
		{0x4a, 0},
		{0x4a, 0x81, 0, 1},
		{0x08, 1, 0x08, 1},
		{0x4a, 1, 0, 0x4a, 1, 0},
		bytes.Repeat([]byte{0x08, 1}, 20<<10), make([]byte, partSize+513),
	} {
		require.ErrorIs(t, decodeHead(bad, &decoded), ErrCorrupt)
	}
}

func FuzzHead(f *testing.F) {
	data := []byte("accepted")
	sum := sha256.Sum256(data)
	wire, err := marshal(&eventv1.IngestPlanHead{
		FormatVersion: formatVersion, SourceEpoch: epochID, SourcePartition: new(int32(0)),
		Phase: "ingress", SourceSeq: 10, AttemptId: epochID, SizeBytes: int64(len(data)), InlineData: data, Digest: sum[:],
	})
	require.NoError(f, err)
	f.Add(wire)
	f.Add([]byte{0x4a, 0})
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, wire []byte) {
		var head eventv1.IngestPlanHead
		if decodeHead(wire, &head) != nil {
			return
		}
		out, err := marshal(&head)
		require.NoError(t, err)
		require.True(t, bytes.Equal(out, wire))
	})
}
