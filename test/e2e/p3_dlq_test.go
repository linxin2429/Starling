//go:build e2e

package e2e

import (
	"net/http"
	"strconv"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

const dlqRule = "dlqConsumers/rule.rule-eval"

// 同一个物理序号同时产生两封死信。可重放权限属于原消费者，不能由原 subject 推断。
func (g *gateway) rejectRuleReplay(t *testing.T, admin map[string]string, writer *datav1.DlqMessage) {
	t.Helper()
	rule := g.awaitConsumerDLQ(t, admin, dlqRule, writer.GetMid())
	require.Equal(t, dlqRule, rule.GetConsumer())
	require.Equal(t, writer.GetOrigin(), rule.GetOrigin())
	require.Equal(t, writer.GetSubject(), rule.GetSubject())
	require.Equal(t, writer.GetReplayCount(), rule.GetReplayCount())
	g.rejectReplay(t, admin, rule)
}

func (g *gateway) rejectReplay(t *testing.T, admin map[string]string, letter *datav1.DlqMessage) {
	t.Helper()
	path := "/api/v1/" + letter.GetName()
	require.False(t, letter.GetReplayable(), letter.GetConsumer())
	r := g.call(t, http.MethodPost, path+":replay", &datav1.ReplayDlqMessageRequest{}, admin)
	require.Equal(t, http.StatusBadRequest, r.status, letter.GetConsumer())
	require.Equal(t, "DLQ_MESSAGE_NOT_REPLAYABLE", r.body.Reason)
	var unchanged datav1.DlqMessage
	g.call(t, http.MethodGet, path, nil, admin).decodePrivate(t, &unchanged)
	require.False(t, unchanged.GetReplayable())
	require.Equal(t, letter.GetMid(), unchanged.GetMid())
	require.Equal(t, letter.GetReplayCount(), unchanged.GetReplayCount())
	discard := &datav1.DiscardDlqMessageRequest{Reason: "e2e 核实拒绝越权重放后清理"}
	discarded := g.call(t, http.MethodPost, path+":discard", discard, admin)
	require.Equal(t, 2, discarded.status/100, discarded.body.Reason)
	g.requireDLQGone(t, admin, path)
}

type p3Letter struct {
	service, consumer, stream, subject, eventType string
}

// TestP3DLQReplayBoundary 仅把无业务内容的样本直接写入 DLQ，不向任何真实投递目标或规则输入发消息。
func TestP3DLQReplayBoundary(t *testing.T) {
	g := newGateway(t)
	tenant, _ := g.tenantAdmin(t)
	admin := g.padm(t)
	bus := dataBus(t)
	tid, err := idgen.Parse(tenant.id)
	require.NoError(t, err)
	for _, tc := range []p3Letter{
		{"notify", "notify-send", mq.StreamNotify, mq.NotifySubject(tid, "request"), mq.CETypeNotificationRequested},
		{"rule", "rule-sink-default", "SINK_default", mq.SinkSubject(tid, idgen.New()), mq.CETypeSinkRequested},
		{"rule", "rule-sub-index", mq.StreamSub, mq.SubSubject(tid, idgen.New()), mq.CETypeSubscriptionPublished},
		{"data", "data-rule-exec", mq.StreamRuleExec, mq.RuleExecSubject(tid), mq.CETypeRuleExecutionRecorded},
		{"data", "data-ingest-receipt", mq.StreamIngestReceipts, mq.IngestReceiptSubject(0), mq.CETypeIngestConfirmed},
		{"rule", "rule-alarm", mq.StreamDomain, "dom.alarm.instance.changed", "iot.alarm.instance.changed.v1"},
		{"alarm", "alarm-notify", mq.StreamDomain, "dom.notify.delivery.changed", "iot.notify.delivery.changed.v1"},
		{"data", "data-task-export", mq.StreamTasks, "task.data.export", "iot.data.export.step_scheduled.v1"},
		{"notify", "notify-timer", mq.StreamTimers, "timer.notify.orphan_check", mq.CETypeTimerFired},
		{"data", dlqWriter, "EVENTS_0", mq.EventSubject(0, mq.EventTypeRaw, tid, idgen.New()), mq.CETypeRawReported},
	} {
		t.Run(tc.consumer, func(t *testing.T) {
			mid := idgen.NewString()
			source := "dlqConsumers/" + tc.service + "." + tc.consumer
			t.Cleanup(func() {
				if t.Failed() {
					g.cleanupConsumerDLQ(t, admin, source, mid)
				}
			})
			ack, err := bus.JetStream().PublishMsg(probeCtx(t), tc.message(mid, tenant.id))
			require.NoError(t, err)
			require.Equal(t, mq.StreamDLQ, ack.Stream)
			require.False(t, ack.Duplicate)
			var detail datav1.DlqMessage
			path := "/api/v1/dlqMessages/" + strconv.FormatUint(ack.Sequence, 10)
			g.call(t, http.MethodGet, path, nil, admin).decodePrivate(t, &detail)
			require.Equal(t, source, detail.GetConsumer())
			require.Equal(t, tc.stream+"/1", detail.GetOrigin())
			require.Equal(t, mid, detail.GetMid())
			require.Equal(t, tc.subject, detail.GetSubject())
			require.Equal(t, tenant.name, detail.GetTenant())
			g.rejectReplay(t, admin, &detail)
		})
	}
}

func (l p3Letter) message(mid, tenant string) *nats.Msg {
	h := make(nats.Header)
	stamp := clock.Real().Now().UTC().Format(mq.TimeLayout)
	h.Set(mq.HeaderMsgID, "e2e-dlq-"+mid)
	h.Set(mq.HeaderID, mid)
	h.Set(mq.HeaderType, l.eventType)
	h.Set(mq.HeaderTenant, tenant)
	h.Set(mq.HeaderSource, "/iot/"+l.service)
	h.Set(mq.HeaderSpecVersion, mq.SpecVersion)
	h.Set(mq.HeaderContentType, mq.ContentTypeProto)
	h.Set(mq.HeaderTime, stamp)
	h.Set(mq.HeaderDLQSubject, l.subject)
	h.Set(mq.HeaderDLQStream, l.stream)
	h.Set(mq.HeaderDLQSequence, "1")
	h.Set(mq.HeaderDLQConsumer, l.consumer)
	h.Set(mq.HeaderDLQDelivered, "1")
	h.Set(mq.HeaderDLQReason, mq.DLQReasonPermanent+":E2E_FORBIDDEN")
	h.Set(mq.HeaderDLQTime, stamp)
	return &nats.Msg{Subject: mq.DLQSubject(l.service, l.consumer), Header: h, Data: []byte{0x08, 0x01}}
}
