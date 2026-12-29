//go:build integration

package data

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

func checkPublication(t *testing.T, d *pgFixture) {
	ctx := t.Context()
	cfg := mq.DefaultConfig()
	url, err := deps.NATS.ConnectionString(ctx)
	require.NoError(t, err)
	cfg.Servers = []string{url}
	c, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close(context.Background())) })
	streamCfg := mq.TimerStream(mq.StreamOptions{})
	streamCfg.MaxMsgs = 1
	stream, err := c.JetStream().CreateStream(ctx, streamCfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.JetStream().DeleteStream(context.Background(), mq.StreamTimers)) })
	recorder := tracetest.NewSpanRecorder()
	tp := trace.NewTracerProvider(trace.WithSpanProcessor(recorder))
	t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.Background())) })
	p := NewFirePublisher(mq.NewBuilder("scheduler", d.clk, idgen.V7{}),
		mq.NewPublisher(c, mq.PublisherOptions{Service: "scheduler"}), tp.Tracer("scheduler"))
	require.Empty(t, p.Publish(ctx, nil))
	spec := biz.Spec{
		TenantID: idgen.New(), Key: biz.Key{Kind: "debounce", Name: "n"}, Version: 3, Payload: []byte{0, 1},
		TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", FireAt: d.clk.Now().Add(-time.Minute),
	}
	reg := d.registrar(10)
	got, err := reg.Schedule(ctx, "processor", []biz.Spec{spec})
	require.NoError(t, err)
	shard := spec.Key.Shard("processor", spec.TenantID)
	page, err := d.due.ListDue(ctx, shard, time.Time{}, biz.Cursor{}, 10)
	require.NoError(t, err)
	rows := page.Rows
	require.Len(t, rows, 1)
	r := rows[0]
	// 两个持有者同时发布同一页，PubAck 后都没有标记，接管者能以相同 ID 重发。
	var results [2]biz.FireResult
	var g sync.WaitGroup
	for i := range results {
		g.Go(func() { results[i] = p.Publish(ctx, rows)[0] })
	}
	g.Wait()
	require.NoError(t, results[0].Err)
	require.NoError(t, results[1].Err)
	require.NotEqual(t, results[0].Duplicate, results[1].Duplicate)
	retry := p.Publish(ctx, rows)[0]
	require.NoError(t, retry.Err)
	require.True(t, retry.Duplicate)
	require.Len(t, recorder.Ended()[0].Links(), 1)
	msg, err := stream.GetMsg(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, "timer.processor.debounce", msg.Subject)
	for k, v := range map[string]string{
		mq.HeaderID: got[0].FireID.String(), mq.HeaderMsgID: r.FireID.String(), mq.HeaderTime: spec.FireAt.Format(mq.TimeLayout),
		mq.HeaderTraceparent: spec.TraceParent, mq.HeaderType: mq.CETypeTimerFired, mq.HeaderTenant: spec.TenantID.String(),
		mq.HeaderSource: "/iot/scheduler", mq.HeaderContentType: mq.ContentTypeProto,
	} {
		require.Equal(t, v, msg.Header.Get(k), k)
	}
	event := &eventv1.TimerFired{}
	require.NoError(t, proto.Unmarshal(msg.Data, event))
	require.Equal(t, r.FireID.String(), event.GetFireId())
	require.Equal(t, spec.Key.Name, event.GetKey())
	require.Equal(t, spec.Version, event.GetVersion())
	require.Equal(t, spec.Payload, event.GetPayload())
	require.Equal(t, spec.FireAt, event.GetFireTime().AsTime())
	require.Equal(t, d.clk.Now(), event.GetScheduleTime().AsTime())
	checkSupplement(t, d, r, msg.Header, msg.Data)

	next := *r
	next.FireID = idgen.New()
	full := p.Publish(ctx, []*biz.Timer{&next})[0]
	require.Error(t, full.Err)
	require.True(t, full.Unavailable, full.Err)
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(1), info.State.Msgs)
	require.NoError(t, stream.DeleteMsg(ctx, 1))
	restored := p.Publish(ctx, []*biz.Timer{&next})[0]
	require.NoError(t, restored.Err)
	require.False(t, restored.Duplicate)
	next.Key.Kind = "action.>"
	require.Error(t, p.Publish(ctx, []*biz.Timer{&next})[0].Err)
}

func checkSupplement(t *testing.T, d *pgFixture, r *biz.Timer, header nats.Header, payload []byte) {
	ctx := t.Context()
	_, err := d.registrar(10).Cancel(ctx, r.Owner, []biz.Ref{{TenantID: r.TenantID, Key: r.Key}})
	require.NoError(t, err)
	var columns, body []byte
	require.NoError(t, d.admin.QueryRow(ctx, "SELECT headers,payload FROM mq_outbox WHERE id=$1", r.FireID).
		Scan(&columns, &body))
	var headers nats.Header
	require.NoError(t, json.Unmarshal(columns, &headers))
	require.Equal(t, header, headers)
	require.Equal(t, payload, body)
}
