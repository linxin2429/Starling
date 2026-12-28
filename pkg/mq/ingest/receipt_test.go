package ingest

import (
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

func batchConfig() ReceiptConfig {
	return ReceiptConfig{Epoch: epochID, Partitions: 2, ScriptPools: []string{"p0", "p1"}}
}

func testBatch() *eventv1.IngestReceiptBatch {
	return &eventv1.IngestReceiptBatch{
		Mid: "019f0000-0000-7000-8000-000000000003", SourceEpoch: epochID,
		SourceKind:      eventv1.IngestReceiptBatch_SOURCE_KIND_UPLINK,
		Source:          &eventv1.IngestReceiptBatch_SourcePartition{SourcePartition: 0},
		SourceSequences: []int64{1, 3, math.MaxInt64}, MaxRetrySeq: 2, MaxEventSeq: []int64{7, 9},
	}
}

func processorBuilder() *mq.Builder {
	return mq.NewBuilder("processor", clock.NewFake(time.UnixMilli(1751000000123)), nil)
}

func testReceipt(t testing.TB) *mq.Message {
	t.Helper()
	msg, err := batchConfig().Build(t.Context(), processorBuilder(), testBatch())
	require.NoError(t, err)
	return &mq.Message{Subject: msg.Subject, Header: msg.Header, Data: msg.Data}
}

func TestReceiptRoundTrip(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	conf := batchConfig()
	script := testBatch()
	script.Mid = idgen.NewString()
	script.Source = &eventv1.IngestReceiptBatch_ScriptPool{ScriptPool: "p1"}
	script.SourceKind = eventv1.IngestReceiptBatch_SOURCE_KIND_SCRIPT_RETRY
	script.MaxRetrySeq = 0
	for subject, batch := range map[string]*eventv1.IngestReceiptBatch{
		mq.IngestReceiptSubject(0):    testBatch(),
		mq.IngestScriptReceiptSubject: script,
	} {
		msg, err := conf.Build(ctx, processorBuilder(), batch)
		require.NoError(t, err)
		require.Equal(t, subject, msg.Subject)
		require.NotContains(t, msg.Header, mq.HeaderTenant)
		require.Equal(t, batch.GetMid(), msg.Header.Get(mq.HeaderID))
		require.Equal(t, batch.GetMid(), msg.Header.Get(mq.HeaderMsgID))
		require.Equal(t, mq.SourceOf("processor"), msg.Header.Get(mq.HeaderSource))
		ack, err := s.js.PublishMsg(ctx, msg, jetstream.WithExpectStream(mq.StreamIngestReceipts))
		require.NoError(t, err)
		require.False(t, ack.Duplicate)
		st, err := s.js.Stream(ctx, mq.StreamIngestReceipts)
		require.NoError(t, err)
		rec, err := st.GetMsg(ctx, ack.Sequence)
		require.NoError(t, err)
		got, err := conf.Decode(&mq.Message{Subject: rec.Subject, Header: rec.Header, Data: rec.Data})
		require.NoError(t, err)
		require.True(t, proto.Equal(batch, got))
		retry, err := s.js.PublishMsg(ctx, msg)
		require.NoError(t, err)
		require.True(t, retry.Duplicate)
		require.Equal(t, ack.Sequence, retry.Sequence)
	}
}

func TestRejectReceiptSource(t *testing.T) {
	t.Parallel()
	cfg := batchConfig()
	b := processorBuilder()
	ctx := t.Context()
	_, err := cfg.Build(ctx, b, nil)
	require.ErrorIs(t, err, ErrInvalid)
	_, err = cfg.Build(ctx, nil, testBatch())
	require.ErrorIs(t, err, ErrInvalid)
	_, err = cfg.Build(ctx, mq.NewBuilder("", nil, nil), testBatch())
	require.ErrorIs(t, err, mq.ErrInvalidEvent)
	_, err = cfg.Build(ctx, mq.NewBuilder("data", nil, nil), testBatch())
	require.ErrorIs(t, err, ErrInvalid)
	_, err = cfg.Decode(nil)
	require.ErrorIs(t, err, ErrInvalid)
	for _, bad := range []ReceiptConfig{
		{}, {Epoch: epochID, Partitions: 1}, {Epoch: epochID, Partitions: 1025}, {Epoch: idgen.NewString(), Partitions: 2},
	} {
		_, err = bad.Build(ctx, b, testBatch())
		require.ErrorIs(t, err, ErrInvalid)
	}
	for name, mutate := range map[string]func(*eventv1.IngestReceiptBatch){
		"旧代":    func(v *eventv1.IngestReceiptBatch) { v.SourceEpoch = idgen.NewString() },
		"非规范批次": func(v *eventv1.IngestReceiptBatch) { v.Mid = strings.ToUpper(v.Mid) },
		"无来源":   func(v *eventv1.IngestReceiptBatch) { v.Source = nil },
		"空引用":   func(v *eventv1.IngestReceiptBatch) { v.Source = (*eventv1.IngestReceiptBatch_ScriptPool)(nil) },
		"越界": func(v *eventv1.IngestReceiptBatch) {
			v.Source = &eventv1.IngestReceiptBatch_SourcePartition{SourcePartition: 2}
		},
		"混合": func(v *eventv1.IngestReceiptBatch) {
			v.SourceKind = eventv1.IngestReceiptBatch_SOURCE_KIND_SCRIPT_RETRY
		},
		"未知池": func(v *eventv1.IngestReceiptBatch) {
			v.SourceKind = eventv1.IngestReceiptBatch_SOURCE_KIND_SCRIPT_RETRY
			v.Source = &eventv1.IngestReceiptBatch_ScriptPool{ScriptPool: "missing"}
			v.MaxRetrySeq = 0
		},
		"递归转存": func(v *eventv1.IngestReceiptBatch) {
			v.SourceKind = eventv1.IngestReceiptBatch_SOURCE_KIND_SCRIPT_RETRY
			v.Source = &eventv1.IngestReceiptBatch_ScriptPool{ScriptPool: "p1"}
		},
		"无序": func(v *eventv1.IngestReceiptBatch) { v.SourceSequences = []int64{2, 1} },
		"重复": func(v *eventv1.IngestReceiptBatch) { v.SourceSequences = []int64{1, 1} },
		"空位": func(v *eventv1.IngestReceiptBatch) { v.SourceSequences = nil },
		"零位": func(v *eventv1.IngestReceiptBatch) { v.SourceSequences = []int64{0} },
		"超大批次": func(v *eventv1.IngestReceiptBatch) {
			v.SourceSequences = make([]int64, 65)
			for i := range v.SourceSequences {
				v.SourceSequences[i] = int64(i + 1)
			}
		},
		"负上界":  func(v *eventv1.IngestReceiptBatch) { v.MaxRetrySeq = -1 },
		"负向量":  func(v *eventv1.IngestReceiptBatch) { v.MaxEventSeq[1] = -1 },
		"未知字段": func(v *eventv1.IngestReceiptBatch) { v.ProtoReflect().SetUnknown([]byte{0x48, 0x01}) },
	} {
		t.Run(name, func(t *testing.T) {
			v := testBatch()
			mutate(v)
			_, err := cfg.Build(t.Context(), b, v)
			require.ErrorIs(t, err, ErrInvalid)
		})
	}
	cfg.Partitions = maxPartitions
	big := testBatch()
	big.MaxEventSeq = make([]int64, maxPartitions)
	for i := range big.MaxEventSeq {
		big.MaxEventSeq[i] = math.MaxInt64
	}
	_, err = cfg.Build(ctx, b, big)
	require.ErrorIs(t, err, ErrInvalid)
}

func TestRejectReceiptTransport(t *testing.T) {
	t.Parallel()
	cfg := batchConfig()
	for _, bad := range []struct{ key, value string }{
		{mq.HeaderTenant, ""},
		{"CE-Tenant", epochID},
		{"CE-ID", epochID},
		{mq.HeaderReplay, "1"},
		{HeaderSourceEpoch, epochID},
		{mq.HeaderID, epochID},
		{mq.HeaderType, mq.CETypeUplinkReceived},
		{mq.HeaderMsgID, epochID},
		{mq.HeaderSpecVersion, "2.0"},
		{mq.HeaderSource, "/iot/scheduler"},
		{mq.HeaderContentType, "application/json"},
		{mq.HeaderTime, ""},
		{mq.HeaderTime, "2026-01-01T00:00:00.000+00:00"},
		{mq.HeaderTracestate, "state\r\nce-tenant:"},
		{mq.HeaderTracestate, strings.Repeat("x", 4096)},
		{jetstream.ExpectedStreamHeader, "other"},
	} {
		m := testReceipt(t)
		m.Header.Set(bad.key, bad.value)
		_, err := cfg.Decode(m)
		require.ErrorIs(t, err, ErrInvalid, bad.key)
	}
	m := testReceipt(t)
	for k := range m.Header {
		clone := *m
		clone.Header = maps.Clone(m.Header)
		clone.Header.Add(k, m.Header.Get(k))
		_, err := cfg.Decode(&clone)
		require.ErrorIs(t, err, ErrInvalid, k)
		delete(clone.Header, k)
		_, err = cfg.Decode(&clone)
		require.ErrorIs(t, err, ErrInvalid, k)
	}
	m.Subject = mq.IngestReceiptSubject(1)
	_, err := cfg.Decode(m)
	require.ErrorIs(t, err, ErrInvalid)
}

func TestRejectReceiptAmbiguousBody(t *testing.T) {
	t.Parallel()
	cfg := batchConfig()
	original := testReceipt(t)
	// 多个 oneof 值、两份 mid、溢出的 uint32 和额外原文不能因反序列化后的值一致而放行。
	before := func(field []byte) []byte { return append(field, original.Data...) }
	for _, bad := range [][]byte{
		nil,
		{0xff},
		make([]byte, 4097),
		before(protowire.AppendString(protowire.AppendTag(nil, 5, protowire.BytesType), "p0")),
		before(protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), epochID)),
		before(protowire.AppendString(protowire.AppendTag(nil, 9, protowire.BytesType), "body")),
		before(protowire.AppendVarint(protowire.AppendTag(nil, 4, protowire.VarintType), 1<<32)),
	} {
		m := *original
		m.Data = bad
		_, err := cfg.Decode(&m)
		require.ErrorIs(t, err, ErrInvalid)
	}
}

func FuzzReceipt(f *testing.F) {
	m := testReceipt(f)
	f.Add(m.Data, m.Subject)
	f.Add([]byte{0xff}, "")
	f.Fuzz(func(t *testing.T, data []byte, subject string) {
		conf := batchConfig()
		got, err := conf.Decode(&mq.Message{Header: m.Header, Data: data, Subject: subject})
		if err != nil {
			return
		}
		msg, err := conf.Build(t.Context(), processorBuilder(), got)
		require.NoError(t, err)
		require.Equal(t, subject, msg.Subject)
		round, err := conf.Decode(&mq.Message{Header: msg.Header, Data: msg.Data, Subject: msg.Subject})
		require.NoError(t, err)
		require.True(t, proto.Equal(got, round))
	})
}
