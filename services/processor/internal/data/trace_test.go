package data

import (
	"context"
	"hash/crc32"
	"slices"
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// rejectedTraces 保存提交的消息，并在提交前拒绝。
type rejectedTraces struct{ sent []*nats.Msg }

func (r *rejectedTraces) PublishMsgAsync(_ context.Context, m *nats.Msg, _ ...mq.PubOption) (*mq.PubFuture, error) {
	r.sent = append(r.sent, m)
	return nil, mq.ErrInvalidEvent
}

func (*rejectedTraces) PublishCore(context.Context, mq.Event) error { return nil }

func tracePublisher(t *testing.T, partitions int) (*Publisher, *rejectedTraces) {
	t.Helper()
	probe := new(rejectedTraces)
	clk := clock.Real()
	c := breaker(t, clk, "events", CircuitPolicy{Failures: 1})
	streams := NewStreams(nil, c, mq.EventsStreamNames(partitions), time.Second, .05)
	return NewPublisher(probe, nil, clk, streams, streams, c.metrics), probe
}

func sampleTrace(id biz.Identity, size int) biz.MessageTrace {
	return biz.MessageTrace{
		Identity: id, MID: idgen.New(), ReceiveTime: time.Unix(1750000000, 0).UTC(), Topic: "/test", Node: "node-1",
		Code: 200, Protocol: 1, QoS: 1, Payload: make([]byte, size), PayloadSize: size,
	}
}

func traceIDs(t *testing.T, m *nats.Msg) []string {
	t.Helper()
	var batch eventv1.MessageTraceBatch
	require.NoError(t, proto.Unmarshal(m.Data, &batch))
	require.NoError(t, protovalidate.Validate(&batch))
	ids := make([]string, len(batch.Traces))
	for i, tr := range batch.Traces {
		ids[i] = tr.Mid
		require.Equal(t, m.Header.Get(mq.HeaderTenant), tr.TenantId)
	}
	return ids
}

func TestTraceMergesByPartitionAndTenant(t *testing.T) {
	t.Parallel()
	p, probe := tracePublisher(t, 2)
	first := biz.Identity{TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New()}
	moved, other := first, first
	for mq.Partition(moved.DeviceID, 2) == mq.Partition(first.DeviceID, 2) {
		moved.DeviceID = idgen.New()
	}
	other.TenantID = idgen.New()
	link := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
	batch := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{3}, SpanID: trace.SpanID{4}})
	traces := []biz.MessageTrace{
		sampleTrace(first, 0), sampleTrace(moved, 0), sampleTrace(first, 1), sampleTrace(other, 0), sampleTrace(first, 2),
	}
	for i := range traces {
		traces[i].TraceParent = &link
	}
	p.Trace(trace.ContextWithSpanContext(t.Context(), batch), traces)
	require.Len(t, probe.sent, 3)

	merged := probe.sent[0]
	mids := []string{traces[0].MID.String(), traces[2].MID.String(), traces[4].MID.String()}
	require.Equal(t, mids, traceIDs(t, merged))
	require.Equal(t, mq.TraceSubject(mq.Partition(first.DeviceID, 2)), merged.Subject)
	digest := crc32.ChecksumIEEE(slices.Concat(traces[0].MID[:], traces[2].MID[:], traces[4].MID[:]))
	id := idgen.Derive(traces[0].MID, digest).String()
	require.Equal(t, id, merged.Header.Get(mq.HeaderID))
	require.Equal(t, id, merged.Header.Get(nats.MsgIdHdr))
	require.Equal(t, mq.CETypeMessageTraced, merged.Header.Get(mq.HeaderType))
	require.Contains(t, merged.Header.Get(mq.HeaderTraceparent), batch.TraceID().String())

	for i, tr := range map[int]biz.MessageTrace{1: traces[1], 2: traces[3]} {
		m := probe.sent[i]
		require.Equal(t, []string{tr.MID.String()}, traceIDs(t, m))
		require.Equal(t, mq.TraceSubject(mq.Partition(tr.DeviceID, 2)), m.Subject)
		require.Equal(t, tr.MID.String(), m.Header.Get(mq.HeaderID))
		require.Contains(t, m.Header.Get(mq.HeaderTraceparent), link.TraceID().String())
	}
	require.Equal(t, 5.0, testutil.ToFloat64(p.metrics.bestEffort.WithLabelValues("trace")))
	require.Empty(t, p.trace)

	// 组成相同的重复发布得到相同的标识，少一条时标识不同。
	p.Trace(t.Context(), []biz.MessageTrace{traces[0], traces[2], traces[4]})
	p.Trace(t.Context(), []biz.MessageTrace{traces[0], traces[2]})
	require.Equal(t, id, probe.sent[3].Header.Get(mq.HeaderID))
	require.NotEqual(t, id, probe.sent[4].Header.Get(mq.HeaderID))
}

func TestTraceSplitsBySize(t *testing.T) {
	t.Parallel()
	p, probe := tracePublisher(t, 1)
	id := biz.Identity{TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New()}
	traces := make([]biz.MessageTrace, 6)
	for i := range traces {
		traces[i] = sampleTrace(id, 16<<10)
	}
	// 第五条自身超过上限，单独成为一条消息。
	traces[4].Dropped = slices.Repeat([]string{strings.Repeat("x", 97)}, 500)
	p.Trace(t.Context(), traces)
	counts := make([]int, 0, len(probe.sent))
	var mids []string
	for _, m := range probe.sent {
		ids := traceIDs(t, m)
		counts = append(counts, len(ids))
		mids = append(mids, ids...)
		if len(ids) > 1 {
			require.LessOrEqual(t, len(m.Data), traceBatchBytes)
		}
	}
	require.Equal(t, []int{3, 1, 1, 1}, counts)
	for i := range traces {
		require.Equal(t, traces[i].MID.String(), mids[i])
	}
}

func TestTraceWithoutFreeSlot(t *testing.T) {
	t.Parallel()
	p, probe := tracePublisher(t, 1)
	for range traceCapacity {
		p.trace <- struct{}{}
	}
	id := biz.Identity{TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New()}
	p.Trace(t.Context(), []biz.MessageTrace{sampleTrace(id, 0), sampleTrace(id, 0)})
	require.Empty(t, probe.sent)
	require.Equal(t, 2.0, testutil.ToFloat64(p.metrics.bestEffort.WithLabelValues("trace")))
}
