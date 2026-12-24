package service

import (
	"bytes"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

type messageCount map[string]int

func (m messageCount) Message(label string) { m[label]++ }

func TestBatchParentsPreserveDeliveryOrder(t *testing.T) {
	t.Parallel()
	delivery := func(parent, owner string) *mq.Delivery {
		return &mq.Delivery{Message: mq.Message{Header: nats.Header{
			mq.HeaderTraceparent: {parent}, "baggage": {"owner=" + owner},
		}}}
	}
	ds := []*mq.Delivery{
		delivery("00-7f55eac7dddb454981f24503d66c3141-fc4efd1cb48876cf-00", "a"),
		delivery("broken", "b"),
		{},
		delivery("00-1555eac7dddb454981f24503d66c3141-bc4efd1cb48876cf-01", "c"),
	}
	batch := delivery("00-9b50637fdd9f4f1ba8222be9ccec1822-9c4efd1cb48876cf-01", "batch")
	ctx := mq.ExtractTrace(t.Context(), batch.Header)
	ctx, span, parents := startBatch(ctx, ds)
	defer span.End()
	require.Equal(t, "batch", baggage.FromContext(ctx).Member("owner").Value())
	require.Len(t, parents, len(ds))
	require.Nil(t, parents[1])
	require.Nil(t, parents[2])
	for _, i := range []int{0, 3} {
		want := trace.SpanContextFromContext(mq.ExtractTrace(t.Context(), ds[i].Header))
		require.NotNil(t, parents[i])
		require.True(t, parents[i].Equal(want))
	}
}

func TestUnknownTypesAndBadMessages(t *testing.T) {
	t.Parallel()
	m := messageCount{}
	c, err := NewConsumers(8, nil, m, nil)
	require.NoError(t, err)
	gate := new(biz.Gate)
	valid := rawUplink()
	skipped := &mq.Delivery{Message: *asMessage(t, valid)}
	skipped.Header.Set(mq.HeaderType, "iot.uplink.next.v2")
	bad := &mq.Delivery{Message: *asMessage(t, valid)}
	bad.Header.Set(mq.HeaderTenant, idgen.NewString())
	for _, pool := range []string{"", "p0"} {
		ds := []*mq.Delivery{bad, skipped}
		result := c.BatchSpec(pool, gate).BatchHandler(t.Context(), ds)
		require.Len(t, result, 2)
		require.True(t, mq.IsPermanent(result[0]))
		require.ErrorIs(t, result[1], mq.ErrSkip)
	}
	require.Equal(t, 2, m["invalid"])
	timer := c.TimerSpec(gate)
	require.ErrorIs(t, timer.Handler(t.Context(), skipped), mq.ErrSkip)
	bad.Header.Set(mq.HeaderType, mq.CETypeTimerFired)
	require.True(t, mq.IsPermanent(timer.Handler(t.Context(), bad)))
}

func TestDisposition(t *testing.T) {
	t.Parallel()
	gate := new(biz.Gate)
	for _, tt := range []struct {
		err   error
		pause bool
		label string
	}{
		{nil, true, "ok"},
		{biz.ErrScriptCorrupted, true, "invalid"},
		{biz.ErrProductCorrupted, false, "invalid"},
		{biz.ErrHandlerPanic, false, "retry"},
		{biz.ErrPoolUnavailable, true, "hold"},
		{biz.ErrEventInvalid, false, "invalid"},
		{biz.ErrProductUnavailable, false, "retry"},
	} {
		gate.Set("events", tt.pause)
		label, err := disposition(biz.Result{Err: tt.err, Label: "ok"}, gate)
		require.Equal(t, tt.label, label)
		require.ErrorIs(t, err, tt.err)
		require.Equal(t, label == "invalid", mq.IsPermanent(err))
	}
}

func TestWarningRateAndRedaction(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(50, 0))
	var out bytes.Buffer
	r := NewReporter(clk, slog.New(slog.NewJSONHandler(&out, nil)))
	e := biz.Envelope{Payload: []byte("private body")}
	e.TenantID, e.ProductID = idgen.New(), idgen.New()
	r.Report(t.Context(), e, "tenant_overload", "p0", time.Millisecond)
	e.ProductID = idgen.New()
	r.Report(t.Context(), e, "tenant_overload", "p0", time.Millisecond)
	require.Equal(t, 1, bytes.Count(out.Bytes(), []byte{10}))
	r.Report(t.Context(), e, "data_corrupted", "", 0)
	require.Contains(t, out.String(), "ERROR")
	require.NotContains(t, out.String(), "private body")
	for len(r.last) < 20000 {
		r.last[logKey{idgen.New(), "platform"}] = clk.Now()
	}
	key := logKey{idgen.New(), "tenant_overload"}
	require.False(t, r.allow(key))
	require.False(t, r.allow(key))
	clk.Advance(time.Minute)
	require.True(t, r.allow(key))
	require.Len(t, r.last, 1)
}
