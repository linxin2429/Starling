//go:build integration

package server

import (
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	backfill "github.com/linxin2429/Starling/services/data/internal/biz/latest"
	"github.com/linxin2429/Starling/services/data/internal/data/valkey"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// 仅替换投递入口。真实 Valkey 热键必须在同批冲突时保持原样，独立好消息仍可签发。
func TestLatestBatchConflicts(t *testing.T) {
	ctx := t.Context()
	node, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Terminate()) })
	admin := node.NewClient(t)
	epoch, proof := idgen.New(), idgen.New()
	writer, err := latest.NewProofWriter(&cache.Client{UniversalClient: admin}, proof)
	require.NoError(t, err)
	r := writerRig{tenant: idgen.New(), product: idgen.New(), device: idgen.New(), products: new(sourceModels)}
	r.products.version.Store(1)
	fill := writer.Apply(ctx, []latest.Update{{TenantID: r.tenant, DeviceID: r.device}})[0]
	require.NoError(t, fill.Err)
	require.NoError(t, writer.MarkProofBackfilled(ctx, r.tenant, r.device, nil, latest.BackfillEvidence{
		FillID: fill.FillID, HistoryComplete: true, CheckpointReady: true,
	}))
	metrics, err := newWriterMetrics(prometheus.NewRegistry())
	require.NoError(t, err)
	validator, err := protovalidate.New()
	require.NoError(t, err)
	breaker := circuit.New(circuit.Options{Clock: clock.Real(), Failures: 2})
	c := service.Consumers{
		Decoder: service.Decoder{Validator: validator, SourceEpoch: epoch, Partitions: 1},
		Clock:   clock.Real(), Valkey: breaker, Metrics: metrics,
		Latest: backfill.New(backfill.Config{}, backfill.Dependencies{
			Store: valkey.Store{Writer: writer}, Valkey: breaker,
		}),
	}
	at := clock.Real().Now().UTC().Add(time.Minute).Truncate(time.Millisecond)
	delivery := func(mid string, value int64, replay bool) *mq.Delivery {
		t.Helper()
		ev := r.property(at, rpm(value))
		body, ok := ev.Payload.(*eventv1.DeviceEvent)
		require.True(t, ok)
		body.Mid = mid
		body.ReceiveTime = timestamppb.New(at)
		p := body.GetProperty()
		p.SourceEpoch, p.SourcePartition, p.SourceSeq = epoch.String(), new(uint32), 1
		p.Points[0].RuleEligible = new(true)
		data, err := proto.Marshal(body)
		require.NoError(t, err)
		h := nats.Header{
			mq.HeaderType: {ev.Type}, mq.HeaderTenant: {r.tenant.String()}, mq.HeaderID: {body.Mid},
			mq.HeaderTime: {at.Format(mq.TimeLayout)}, mq.HeaderSource: {mq.SourceOf("processor")},
			mq.HeaderContentType: {mq.ContentTypeProto}, mq.HeaderSpecVersion: {mq.SpecVersion}, mq.HeaderMsgID: {body.Mid},
		}
		if replay {
			h.Set(mq.HeaderReplay, "1")
			h.Set(mq.HeaderMsgID, body.Mid+"-r1")
		}
		return &mq.Delivery{Message: mq.Message{Subject: ev.Subject, Header: h, Data: data}}
	}
	mid := idgen.NewString()
	d1, d2 := delivery(mid, 8, false), delivery(mid, 9, true)
	key, pk := latest.Key(r.tenant, r.device), latest.ProofKey(r.tenant, r.device)
	for _, err := range c.Apply(ctx, []*mq.Delivery{d1, d2}) {
		require.True(t, mq.IsPermanent(err))
	}
	for _, k := range []string{key, pk} {
		has, err := admin.HExists(ctx, k, "rpm").Result()
		require.NoError(t, err)
		require.False(t, has)
	}
	require.NoError(t, c.Apply(ctx, []*mq.Delivery{delivery(idgen.NewString(), 8, false)})[0])
	value, err := admin.HGet(ctx, pk, "rpm").Bytes()
	require.NoError(t, err)
	require.Len(t, value, 97)
}
