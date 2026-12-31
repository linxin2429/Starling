package service

import (
	"bytes"
	"encoding/json/v2"
	"os"
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

func dlqSample(t testing.TB, typ string) []byte {
	t.Helper()
	body, err := os.ReadFile("../../../../api/testdata/events/" + typ + ".binpb")
	require.NoError(t, err)
	return body
}

func TestDLQPreviewWhitelist(t *testing.T) {
	types := make([]string, 0, 23)
	types = append(types,
		mq.CETypeIngestConfirmed, mq.CETypeRuleExecutionRecorded, mq.CETypeNotificationRequested,
		mq.CETypeSinkRequested, mq.CETypeSubscriptionPublished, mq.CETypeAlarmUpdated, mq.CETypeInboxUpdated,
		"iot.alarm.instance.changed.v1", "iot.notify.delivery.changed.v1", "iot.device.device.updated.v1",
		"iot.iam.security.sampled.v1", "iot.device.security.sampled.v1", "iot.pki.security.sampled.v1",
		"iot.data.security.sampled.v1",
		"iot.device.group.members_changed.v1",
	)
	for _, kind := range []string{"rule.publish", "rule.recompute", "data.export", "alarm.export"} {
		types = append(types, "iot."+kind+".step_scheduled.v1", "iot."+kind+".task_updated.v1")
	}
	require.Len(t, types, 23)
	for _, typ := range types {
		t.Run(typ, func(t *testing.T) {
			// 即使把 P3 载荷放在旧消费者下，仍必须走标识摘要，不能按完整 protobuf 展示。
			m := &dlq.Message{Metadata: dlq.Metadata{Consumer: "iam.iam-audit", EventType: typ}, Body: dlqSample(t, typ)}
			value, raw := dlqContent(m)
			require.Nil(t, raw)
			var fields map[string]any
			require.NoError(t, json.Unmarshal([]byte(value), &fields))
			for _, deny := range []string{
				"business_key", "variables", "payload_cipher", "payload_digest", "group",
				"created_by", "route_id", "actor", "user_id", "device_ids", "target_id", "payload", "params_json",
			} {
				require.NotContains(t, fields, deny)
			}
			for name, v := range fields {
				require.NotContains(t, name, "recipient")
				if id, ok := v.(string); ok {
					parsed, err := uuid.Parse(id)
					require.NoError(t, err)
					require.Equal(t, parsed.String(), id)
				} else {
					require.IsType(t, float64(0), v)
				}
			}
			if typ == mq.CETypeIngestConfirmed {
				require.Equal(t, float64(2), fields["sequence_count"])
			}
			if typ == mq.CETypeRuleExecutionRecorded {
				require.Contains(t, fields, "record_id")
			}
			if typ == mq.CETypeNotificationRequested {
				require.Contains(t, fields, "notification_id")
			}
			m.Body = []byte{0xff}
			value, raw = dlqContent(m)
			require.Empty(t, value)
			require.Nil(t, raw)
		})
	}
}

func TestDLQPreviewNoRawFallback(t *testing.T) {
	for _, tt := range []struct {
		consumer dlq.Consumer
		typ      string
	}{
		{"data.data-writer-tdengine", mq.CETypeRawReported},
		{"rule.rule-eval", mq.CETypeEventReported},
		{"rule.rule-timer", mq.CETypeTimerFired},
		{"data.data-rule-exec", "unexpected"},
		{"unregistered.reader", "other"},
	} {
		m := &dlq.Message{Metadata: dlq.Metadata{Consumer: tt.consumer, EventType: tt.typ}, Body: []byte("private-body")}
		value, raw := dlqContent(m)
		require.Empty(t, value)
		require.Nil(t, raw)
		if !strings.HasPrefix(tt.typ, "iot.") {
			continue
		}
		m.Body = dlqSample(t, tt.typ)
		value, raw = dlqContent(m)
		require.Nil(t, raw)
		require.NotEmpty(t, value)
		require.NotContains(t, value, "temperature")
		require.NotContains(t, value, "payload")
	}
	m := &dlq.Message{Metadata: dlq.Metadata{Consumer: "data.data-writer-tdengine", EventType: mq.CETypeEventReported}}
	m.Body = dlqSample(t, m.EventType)
	value, raw := dlqContent(m)
	require.Contains(t, value, "overheat")
	require.Nil(t, raw)
	m.Body = bytes.Repeat([]byte{0xff}, 70000)
	value, raw = dlqContent(m)
	require.Empty(t, value)
	require.Len(t, raw, 64<<10)
	m.Consumer = "rule.rule-security"
	m.EventType = "iot.iam.security.sampled.v1"
	m.Body = dlqSample(t, "iot.notify.delivery.changed.v1")
	value, raw = dlqContent(m)
	require.Empty(t, value)
	require.Nil(t, raw)
	forged := &eventv1.NotificationRequested{Mid: "private-mid", NotificationId: "private-id", BusinessKey: "private-key"}
	m.EventType = mq.CETypeNotificationRequested
	var err error
	m.Body, err = proto.Marshal(forged)
	require.NoError(t, err)
	value, raw = dlqContent(m)
	require.JSONEq(t, "{}", value)
	require.Nil(t, raw)
}

func TestDLQDeviceSources(t *testing.T) {
	validator, err := protovalidate.New()
	require.NoError(t, err)
	c := Decoder{Partitions: 8, Validator: validator}
	epoch := idgen.New()
	for _, typ := range []string{
		mq.CETypePropertyReported, mq.CETypeEventReported, mq.CETypeStatusChanged, mq.CETypeRawReported,
		mq.CETypeCommandDelivered, mq.CETypeCommandStateChanged, mq.CETypeServiceReplied,
	} {
		t.Run(typ, func(t *testing.T) {
			e := new(eventv1.DeviceEvent)
			require.NoError(t, proto.Unmarshal(dlqSample(t, typ), e))
			token, _ := eventType(e.Type)
			tenant, device, product := uuid.MustParse(e.TenantId), uuid.MustParse(e.DeviceId), uuid.MustParse(e.ProductId)
			source := "processor"
			if token == mq.EventTypeCmd {
				source = "command"
			}
			from := e.ReceiveTime.AsTime().Add(-time.Hour)
			m := &mq.Message{
				Subject: mq.EventSubject(mq.Partition(device, c.Partitions), token, tenant, product),
				Header: nats.Header{
					mq.HeaderSpecVersion: {mq.SpecVersion}, mq.HeaderContentType: {mq.ContentTypeProto},
					mq.HeaderID: {e.Mid}, mq.HeaderMsgID: {e.Mid}, mq.HeaderTenant: {e.TenantId}, mq.HeaderType: {typ},
					mq.HeaderSource: {mq.SourceOf(source)}, mq.HeaderTime: {e.EventTime.AsTime().Format(mq.TimeLayout)},
				},
			}
			if report := e.GetProperty(); report != nil {
				report.SourceEpoch, report.SourcePartition, report.SourceSeq = epoch.String(), new(uint32(0)), 9
				report.Points[0].RuleEligible = new(false)
				e.Simulated, e.Backfill = true, true
			}
			var err error
			m.Data, err = proto.Marshal(e)
			require.NoError(t, err)
			original := bytes.Clone(m.Data)
			require.True(t, c.ValidateDLQEvent(m, epoch, from))
			require.Equal(t, original, m.Data)
			require.False(t, c.ValidateDLQEvent(m, uuid.Nil, from))
			require.False(t, c.ValidateDLQEvent(m, epoch, e.ReceiveTime.AsTime().Add(time.Second)))
			m.Header.Set(mq.HeaderReplay, "2")
			require.False(t, c.ValidateDLQEvent(m, epoch, from))
			m.Header.Set(mq.HeaderMsgID, e.Mid+"-r2")
			require.True(t, c.ValidateDLQEvent(m, epoch, from))
			if report := e.GetProperty(); report != nil {
				require.False(t, c.ValidateDLQEvent(m, idgen.New(), from))
				report.Points[0].RuleEligible = nil
				m.Data, err = proto.Marshal(e)
				require.NoError(t, err)
				require.False(t, c.ValidateDLQEvent(m, epoch, from))
			}
			m.Data = original
			m.Header.Set(mq.HeaderSource, mq.SourceOf("device"))
			require.False(t, c.ValidateDLQEvent(m, epoch, from))
			m.Header.Set(mq.HeaderSource, mq.SourceOf(source))
			m.Subject = mq.EventSubject(8, token, tenant, product)
			require.False(t, c.ValidateDLQEvent(m, epoch, from))
		})
	}
}

func TestActiveDLQCannotRevealPayload(t *testing.T) {
	m := &dlq.Message{
		Metadata: dlq.Metadata{Consumer: "data.data-writer-tdengine", EventType: mq.CETypeEventReported},
		Body:     []byte{0x0a, 0x03, 0xff},
	}
	_, body := dlqContent(m)
	require.Equal(t, m.Body, body)
	m.Private = true
	value, body := dlqContent(m)
	require.Empty(t, value)
	require.Nil(t, body)
}
