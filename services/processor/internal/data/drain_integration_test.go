//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// pendingPair 在真实 NATS 上暂扣两条回执，先取消已经提交的批次。
func pendingPair(t *testing.T, p *Publisher, conn *mq.Conn) (traceMsg, eventMsg *nats.Msg) {
	t.Helper()
	sub, err := conn.NATS().SubscribeSync("iot.>")
	require.NoError(t, err)
	defer func() { require.NoError(t, sub.Unsubscribe()) }()
	require.NoError(t, conn.Flush(t.Context()))
	wait, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	ev := sampleEvent()
	p.Trace(wait, []biz.MessageTrace{{
		Identity: ev.Identity, MID: idgen.New(), ReceiveTime: ev.EventTime, Code: 200, Topic: "test", Protocol: 1,
	}})
	traceMsg, err = sub.NextMsgWithContext(wait)
	require.NoError(t, err)
	require.NotEmpty(t, traceMsg.Reply)
	ctx, cancel := context.WithCancel(wait)
	done := make(chan struct{})
	var result []biz.Published
	go func() {
		defer close(done)
		result = p.PublishEvents(ctx, []biz.Event{ev})
	}()
	defer func() { cancel(); <-done }()
	eventMsg, err = sub.NextMsgWithContext(wait)
	require.NoError(t, err)
	require.NotEmpty(t, eventMsg.Reply)
	cancel()
	<-done
	require.ErrorIs(t, result[0].Err, context.Canceled)
	require.Len(t, p.pending, 1)
	require.Len(t, p.trace, 1)
	return traceMsg, eventMsg
}

func TestPublisherDrainNATS(t *testing.T) {
	base, conn := pressurePublisher(t)
	// 只用一条隔离连接。永久关闭放在最后，之前的用例各自耗尽自己的在途名额。
	for _, mode := range []string{"delayed", "no_ack", "disconnected"} {
		t.Run(mode, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			m, err := NewMetrics(reg, nil)
			require.NoError(t, err)
			streams := NewStreams(conn, base.events.circuit, mq.EventsStreamNames(1), 10*time.Second, .05)
			p := NewPublisher(base.pub, rejectReply{}, clock.Real(), streams, streams, m)
			traceMsg, eventMsg := pendingPair(t, p, conn)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			done := make(chan struct{})
			var drained error
			go func() {
				defer close(done)
				drained = p.Drain(ctx)
			}()
			defer func() { cancel(); <-done }()
			require.Eventually(t, p.draining.Load, time.Second, time.Millisecond)
			assertWaiting(t, done)
			switch mode {
			case "delayed":
				require.NoError(t, eventMsg.Respond([]byte(`{"stream":"EVENTS_0","seq":1}`)))
				require.Eventually(t, func() bool { return len(p.pending) == 0 }, time.Second, time.Millisecond)
				assertWaiting(t, done)
				require.NoError(t, traceMsg.Respond([]byte(`{"stream":"TRACE_0","seq":1}`)))
			case "disconnected":
				conn.NATS().Close()
			}
			<-done
			require.NoError(t, drained)
			require.Empty(t, p.pending)
			require.Empty(t, p.trace)
			streams.mu.Lock()
			confirmed := !streams.lastAck[0].IsZero()
			streams.mu.Unlock()
			require.Equal(t, mode == "delayed", confirmed)
			require.Equal(t, mode != "delayed", traceFailed(t, reg))
		})
	}
}

func assertWaiting(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
		t.Fatal("仍有未结束的回调，退出等待已提前返回")
	default:
	}
}

func traceFailed(t *testing.T, reg *prometheus.Registry) bool {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "iot_processor_best_effort_failures_total" {
			continue
		}
		for _, metric := range family.Metric {
			if metric.Label[0].GetValue() == "trace" {
				return metric.GetCounter().GetValue() == 1
			}
		}
	}
	t.Fatal("未找到追踪发布失败计数器")
	return false
}
