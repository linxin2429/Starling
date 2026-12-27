package dlq

import (
	"context"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

func rawMessage() *mq.DLQMessage {
	return &mq.DLQMessage{
		Sequence: 1, Time: time.Unix(1500000000, 0).UTC(),
		Message: mq.Message{
			Subject: mq.DLQSubject("processor", "processor-script-p2"),
			Header: nats.Header{
				mq.HeaderID: {idgen.New().String()}, mq.HeaderSource: {"/iot/connector"}, mq.HeaderType: {mq.CETypeUplinkReceived},
				mq.HeaderTenant: {idgen.New().String()}, mq.HeaderReplay: {"2"}, mq.HeaderDLQDelivered: {"8"},
				mq.HeaderDLQConsumer: {"processor-script-p2"}, mq.HeaderDLQSubject: {"iot.scriptretry.p2.sim"},
				mq.HeaderDLQStream: {"SCRIPT_RETRY"}, mq.HeaderDLQSequence: {"42"}, mq.HeaderDLQReason: {"permanent:BAD"},
				"Iot-Custom": {"preserve"}, "Nats-Rollup": {"all"},
			}, Data: []byte("raw"),
		},
	}
}

func TestReadAndReplay(t *testing.T) {
	raw := rawMessage()
	msg, err := read(raw, nil)
	require.NoError(t, err)
	require.True(t, msg.Replayable)
	require.Equal(t, dlq.Consumer("processor.processor-script-p2"), msg.Consumer)
	require.Equal(t, int32(2), msg.ReplayCount)
	require.Equal(t, int64(8), msg.DeliveryCount)
	require.Equal(t, "SCRIPT_RETRY/42", msg.Origin)
	require.Equal(t, raw.Tenant().String(), msg.Tenant)
	pub := replayMsg(msg, 3)
	require.Equal(t, raw.Data, pub.Data)
	require.Equal(t, raw.ID(), pub.Header.Get(mq.HeaderID))
	require.Equal(t, raw.ID()+"-r3", pub.Header.Get(mq.HeaderMsgID))
	require.Equal(t, "3", pub.Header.Get(mq.HeaderReplay))
	require.Equal(t, "preserve", pub.Header.Get("Iot-Custom"))
	require.Empty(t, pub.Header.Get(mq.HeaderDLQSubject))
	require.Empty(t, pub.Header.Get("Nats-Rollup"))
	require.Equal(t, "2", raw.Header.Get(mq.HeaderReplay))
	require.Equal(t, "iot.scriptretry.p2.sim", raw.Header.Get(mq.HeaderDLQSubject))
	first, err := read(nil, mq.ErrDLQMessageNotFound)
	require.Nil(t, first)
	require.ErrorIs(t, err, biz.ErrDLQMessageNotFound)
	_, err = read(nil, context.Canceled)
	require.ErrorIs(t, err, context.Canceled)
}

func TestMalformedHeaders(t *testing.T) {
	for k, values := range map[string][]string{
		mq.HeaderID: nil, mq.HeaderType: {"bad"}, mq.HeaderSource: {"malformed"},
		mq.HeaderDLQSubject: {"iot.scriptretry.p2", "audit.iam"}, mq.HeaderDLQConsumer: {"processor-script-other"},
		mq.HeaderReplay: {"-1"},
	} {
		raw := rawMessage()
		raw.Header[k] = values
		msg, err := read(raw, nil)
		require.NoError(t, err)
		require.False(t, msg.Replayable, k)
		require.Equal(t, "headers_invalid", errorx.From(msg.CheckReplay()).Metadata()["rule"])
	}
	_, ok := parseSubject("fake.iam.iam-audit")
	require.False(t, ok)
}

func TestDLQTenantHeaders(t *testing.T) {
	t.Parallel()
	id := idgen.NewString()
	for _, values := range [][]string{nil, {""}, {"invalid"}, {"00000000-0000-0000-0000-000000000000"}, {id, id}, {id, idgen.NewString()}} {
		raw := rawMessage()
		raw.Header[mq.HeaderTenant] = values
		msg, err := read(raw, nil)
		require.NoError(t, err)
		require.Empty(t, msg.Tenant)
		require.False(t, msg.Replayable)
		require.Equal(t, "headers_invalid", errorx.From(msg.CheckReplay()).Metadata()["rule"])
	}
	raw := rawMessage()
	delete(raw.Header, mq.HeaderTenant)
	msg, err := read(raw, nil)
	require.NoError(t, err)
	require.Empty(t, msg.Tenant)
	require.True(t, msg.Replayable)
}

func TestMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)
	_, err = NewMetrics(reg)
	require.Error(t, err)
	m.Operation(t.Context(), "view", "succeeded")
	m.Published(t.Context(), "processor-script")
	families, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 2)
	require.Len(t, families[1].GetMetric(), len(dlq.MetricConsumers()))
	for _, metric := range families[1].GetMetric() {
		if metric.GetLabel()[0].GetValue() == "processor-script" {
			require.Equal(t, 1.0, metric.GetCounter().GetValue())
		} else {
			require.Zero(t, metric.GetCounter().GetValue())
		}
	}
}

func FuzzDeadLetterHeaders(f *testing.F) {
	f.Add("processor-script-p2", "iot.scriptretry.p2.sim", "1", mq.CETypeUplinkReceived)
	f.Add("unexpected", "task.device.import", "-1", "\xff")
	f.Fuzz(func(t *testing.T, consumer, subject, replay, typ string) {
		raw := rawMessage()
		raw.Header.Set(mq.HeaderDLQConsumer, consumer)
		raw.Header.Set(mq.HeaderDLQSubject, subject)
		raw.Header.Set(mq.HeaderReplay, replay)
		raw.Header.Set(mq.HeaderType, typ)
		m, err := read(raw, nil)
		require.NoError(t, err)
		require.True(t, utf8.ValidString(m.EventType))
		require.True(t, utf8.ValidString(m.Subject))
		if m.Replayable {
			require.Equal(t, "processor-script-p2", consumer)
			require.Contains(t, []string{"iot.scriptretry.p2", "iot.scriptretry.p2.sim"}, subject)
			out := replayMsg(m, m.ReplayCount+1)
			for k := range out.Header {
				require.False(t, strings.HasPrefix(k, "Iot-Dlq-"))
			}
		}
	})
}
