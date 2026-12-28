package mq

import (
	"os"
	"path/filepath"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
)

// 使用 API 模块已冻结的二进制样本，确保实际消息头常量与接收方校验规则一致。
// 运行期校验器是 pkg 的依赖，api 模块仅包含协议及生成代码。
func validatedEventSample[T proto.Message](t *testing.T, typ string, msg T) T {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "api", "testdata", "events", typ+".binpb"))
	require.NoError(t, err)
	require.NoError(t, proto.Unmarshal(b, msg))
	require.NoError(t, protovalidate.Validate(msg))
	return msg
}

func TestP3EventSecuritySample(t *testing.T) {
	t.Parallel()
	for _, source := range []string{"iam", "device", "pki"} {
		outer := validatedEventSample(t, "iot."+source+".security.sampled.v1", &eventv1.DomainEvent{})
		var sample eventv1.SecuritySample
		require.NoError(t, outer.GetPayload().UnmarshalTo(&sample))
		require.NoError(t, protovalidate.Validate(&sample))
		if source == "pki" {
			sample.Value = nil
			require.NoError(t, protovalidate.Validate(&sample))
			sample.Resolved = false
		} else {
			sample.Value = new(int64(-1))
		}
		require.Error(t, protovalidate.Validate(&sample))
		sample.Value = new(int64(0))
		sample.WindowStart = sample.WindowEnd
		require.Error(t, protovalidate.Validate(&sample))
	}
}

func TestP3EventDelivery(t *testing.T) {
	t.Parallel()
	sink := validatedEventSample(t, CETypeSinkRequested, &eventv1.SinkDelivery{})
	sink.ObjectId = sink.GetTargetId()
	require.Error(t, protovalidate.Validate(sink))
	sink.ProductId, sink.DeviceId, sink.ObjectType = "", "", "alarm"
	require.NoError(t, protovalidate.Validate(sink))
	for _, group := range []string{"app", "confirmed", "unknown.route", "Bad", "ends-"} {
		sink.Group = group
		require.Error(t, protovalidate.Validate(sink), "group=%q", group)
	}
	sub := validatedEventSample(t, CETypeSubscriptionPublished, &eventv1.SubscriptionMessage{})
	sub.ProductId = ""
	require.Error(t, protovalidate.Validate(sub))
	sub.ObjectId, sub.DeviceId, sub.ObjectType = sub.DeviceId, "", "alarm"
	require.NoError(t, protovalidate.Validate(sub))
	sub.PayloadCipher = make([]byte, (48<<10)+1)
	require.Error(t, protovalidate.Validate(sub))
}

func TestP3EventExecutionAndReceipt(t *testing.T) {
	t.Parallel()
	record := validatedEventSample(t, CETypeRuleExecutionRecorded, &eventv1.RuleExecutionRecorded{})
	record.SourceKind = eventv1.RuleExecutionRecorded_SOURCE_KIND_SECURITY
	require.Error(t, protovalidate.Validate(record))
	record.Restricted = true
	require.NoError(t, protovalidate.Validate(record))
	record.FailedCount = record.GetActionCount() + 1
	require.Error(t, protovalidate.Validate(record))

	receipt := validatedEventSample(t, CETypeIngestConfirmed, &eventv1.IngestReceiptBatch{})
	receipt.Source = &eventv1.IngestReceiptBatch_SourcePartition{SourcePartition: 2}
	require.Error(t, protovalidate.Validate(receipt))
	receipt.SourceKind = eventv1.IngestReceiptBatch_SOURCE_KIND_SCRIPT_RETRY
	receipt.Source = &eventv1.IngestReceiptBatch_ScriptPool{ScriptPool: "p0"}
	require.Error(t, protovalidate.Validate(receipt))
	receipt.MaxRetrySeq = 0
	require.NoError(t, protovalidate.Validate(receipt))
}

func TestP3EventNotifyAndRealtime(t *testing.T) {
	t.Parallel()
	request := validatedEventSample(t, CETypeNotificationRequested, &eventv1.NotificationRequested{})
	request.ExpiresAt = request.OccurredAt
	require.Error(t, protovalidate.Validate(request))
	alarm := validatedEventSample(t, CETypeAlarmUpdated, &eventv1.AlarmUpdate{})
	alarm.Platform = true
	require.Error(t, protovalidate.Validate(alarm))
	alarm.DeviceId = ""
	require.NoError(t, protovalidate.Validate(alarm))
	inbox := validatedEventSample(t, CETypeInboxUpdated, &eventv1.InboxUpdate{})
	inbox.Change = eventv1.InboxUpdate_CHANGE_UNSPECIFIED
	require.Error(t, protovalidate.Validate(inbox))
}
