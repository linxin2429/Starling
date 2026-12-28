package api_test

import (
	"crypto/sha256"
	"fmt"
	"maps"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
)

// 固定可互查的设备、绑定、动作和消息 ID，便于各服务独立校验同一份二进制。
const (
	sampleDeviceID    = "019f0000-0000-7000-8000-000000000001"
	sampleProductID   = "019f0000-0000-7000-8000-000000000002"
	sampleActionID    = "019f0000-0000-7000-8000-000000000003"
	sampleRouteID     = "019f0000-0000-7000-8000-000000000004"
	sampleRootID      = "019f0000-0000-7000-8000-000000000005"
	sampleInputID     = "019f0000-0000-7000-8000-000000000006"
	sampleRuleID      = "019f0000-0000-7000-8000-000000000007"
	sampleBindingID   = "019f0000-0000-7000-8000-000000000008"
	sampleExecutionID = "019f0000-0000-7000-8000-000000000009"
	sampleVersionID   = "019f0000-0000-7000-8000-00000000000a"
	sampleNoticeID    = "019f0000-0000-7000-8000-00000000000b"
	sampleAlarmID     = "019f0000-0000-7000-8000-00000000000c"
	samplePolicyID    = "019f0000-0000-7000-8000-00000000000d"
)

// fixedSample 固定逐字段值及 oneof、optional 的存在性，不能只检查反序列化是否返回错误。
func fixedSample[T proto.Message](want T) eventSample {
	return messageSample(want, func(got T) error {
		if !proto.Equal(got, want) {
			return fmt.Errorf("%T 的字段值或存在性不符合历史样例", want)
		}
		return nil
	})
}

// serviceSample 对照打包的逻辑类型和内容，禁止把来源或外层聚合身份当成任意 Any 的授权。
func serviceSample(typ, aggregate, id string, revision int64, msg proto.Message) eventSample {
	source, _, _ := strings.Cut(typ, ".")
	build := func() (proto.Message, error) {
		body, err := anypb.New(msg)
		if err != nil {
			return nil, fmt.Errorf("打包 %s: %w", typ, err)
		}
		return &eventv1.DomainEvent{
			Id: sampleEventID, Type: typ, Source: source, TenantId: sampleTenantID,
			AggregateType: aggregate, AggregateId: id, AggregateVersion: revision,
			OccurTime: timestamppb.New(sampleTime),
			Actor:     &eventv1.Actor{Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, Id: source},
			Payload:   body,
		}, nil
	}
	return eventSample{build: build, decode: func(data []byte) error {
		var ev eventv1.DomainEvent
		if err := proto.Unmarshal(data, &ev); err != nil {
			return fmt.Errorf("解码 %s: %w", typ, err)
		}
		got := msg.ProtoReflect().New().Interface()
		if err := ev.GetPayload().UnmarshalTo(got); err != nil {
			return fmt.Errorf("解包 %s: %w", typ, err)
		}
		want, err := build()
		if err != nil {
			return err
		}
		// 不比较不同生成器序列化的 Any 内部字段顺序，只比较明确的载荷类型、字段与外层信息。
		payload := want.ProtoReflect().Descriptor().Fields().ByName("payload")
		want.ProtoReflect().Clear(payload)
		ev.Payload = nil
		if !proto.Equal(msg, got) || !proto.Equal(&ev, want) {
			return fmt.Errorf("%s 的信封或载荷已改变", typ)
		}
		return nil
	}}
}

func p3DomainSamples() map[string]eventSample {
	now := timestamppb.New(sampleTime)
	return map[string]eventSample{
		"iot.device.device.updated.v1": serviceSample("device.device.updated", "device_scope", sampleTenantID, 8,
			&devicev1.DeviceUpdatedPayload{ScopeSeq: 8, ChangedAt: now, DeviceIds: []string{sampleDeviceID}, ChangedFields: []string{"department_id"}}),
		"iot.device.group.members_changed.v1": serviceSample("device.group.members_changed", "device_scope", sampleTenantID, 9,
			&devicev1.GroupMembersChangedPayload{
				ScopeSeq: 9, ChangedAt: now, GroupId: samplePolicyID,
				Kind: devicev1.GroupMembersChangedPayload_KIND_MEMBERS, AddedIds: []string{sampleDeviceID},
			}),
		"iot.iam.security.sampled.v1": serviceSample("iam.security.sampled", "security", sampleTenantID, 0,
			&eventv1.SecuritySample{
				Kind: eventv1.SecuritySample_KIND_AUTH_FAILURE, Scope: eventv1.SecuritySample_SCOPE_IAM,
				SubjectId: sampleTenantID, WindowStart: timestamppb.New(sampleTime.Add(-time.Minute)), WindowEnd: now,
				Complete: true, Value: new(int64(51)),
			}),
		"iot.device.security.sampled.v1": serviceSample("device.security.sampled", "security", sampleTenantID, 0,
			&eventv1.SecuritySample{
				Kind: eventv1.SecuritySample_KIND_QUOTA_NEAR_LIMIT, Scope: eventv1.SecuritySample_SCOPE_DEVICE_COUNT,
				SubjectId: sampleTenantID, WindowStart: timestamppb.New(sampleTime.Add(-5 * time.Minute)), WindowEnd: now,
				Complete: true, Value: new(int64(90)), Limit: new(int64(100)),
			}),
		"iot.pki.security.sampled.v1": serviceSample("pki.security.sampled", "security", samplePolicyID, 0,
			&eventv1.SecuritySample{
				Kind: eventv1.SecuritySample_KIND_CERT_EXPIRING, Scope: eventv1.SecuritySample_SCOPE_LEAF,
				SubjectId: samplePolicyID, WindowStart: timestamppb.New(sampleTime.Add(-24 * time.Hour)), WindowEnd: now,
				Complete: true, Value: new(int64(0)), Resolved: true,
			}),
		"iot.alarm.instance.changed.v1": serviceSample("alarm.instance.changed", "instance", sampleAlarmID, 3,
			&alarmv1.InstanceChanged{
				AlarmId: sampleAlarmID, Revision: 3, AlarmChangeSeq: 9, PolicyId: samplePolicyID, PolicyRevision: 2,
				Object: &alarmv1.AlarmObject{Target: &alarmv1.AlarmObject_Device{Device: &alarmv1.AlarmDevice{
					ProductId: sampleProductID, DeviceId: sampleDeviceID,
				}}},
				State: alarmv1.AlarmState_ALARM_STATE_FIRING, Level: 2, Change: "RAISED", Disposition: "SILENCED",
				ActionId: sampleActionID, Mid: sampleInputID, RootMid: sampleRootID, CausationMid: sampleInputID, Hop: 1,
			}),
		"iot.notify.delivery.changed.v1": serviceSample("notify.delivery.changed", "delivery", sampleNoticeID, 2,
			&notifyv1.DeliveryChanged{
				NotificationId: sampleNoticeID, Source: eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM,
				ActionId: sampleActionID, BusinessKey: "storm-42", RouteId: sampleRouteID, RouteRevision: 1, Revision: 2,
				State: notifyv1.NotificationState_NOTIFICATION_STATE_ACCEPTED, Counts: &notifyv1.DeliveryCounts{
					Total: 1, Accepted: 1, EverAccepted: 1,
				},
				UpdatedAt: now, ReceiptPending: 1, ReconcileUntil: timestamppb.New(sampleTime.Add(72 * time.Hour)), DeliveryCapable: true,
			}),
	}
}

func p3WorkSamples() map[string]eventSample {
	now := timestamppb.New(sampleTime)
	end := timestamppb.New(sampleTime.Add(time.Hour))
	cipher := []byte("fixture-ciphertext")
	digest := sha256.Sum256(cipher)
	return map[string]eventSample{
		"iot.processor.ingest.confirmed.v1": fixedSample(&eventv1.IngestReceiptBatch{
			Mid: sampleEventID, SourceEpoch: sampleVersionID, SourceKind: eventv1.IngestReceiptBatch_SOURCE_KIND_UPLINK,
			Source:          &eventv1.IngestReceiptBatch_SourcePartition{SourcePartition: 0},
			SourceSequences: []int64{1, 3}, MaxRetrySeq: 4, MaxEventSeq: []int64{6, 7},
		}),
		"iot.rule.execution.recorded.v1": fixedSample(&eventv1.RuleExecutionRecorded{
			TenantId: sampleTenantID, RuleId: sampleRuleID, RecordId: sampleEventID, RecordTime: now,
			ExecutionId: sampleExecutionID, BindingId: sampleBindingID, VersionId: sampleVersionID, Revision: 2,
			State: eventv1.RuleExecutionRecorded_STATE_PARTIAL, InputMid: sampleInputID, RootMid: sampleRootID,
			CausationMid: sampleInputID, Hop: 1, SourceKind: eventv1.RuleExecutionRecorded_SOURCE_KIND_PROPERTY,
			Duration: durationpb.New(9 * time.Millisecond), ActionCount: 2, FailedCount: 1, DeviceId: sampleDeviceID,
			NodeId: "fan", Reason: "DEVICE_OFFLINE",
		}),
		"iot.notify.notification.requested.v1": fixedSample(&eventv1.NotificationRequested{
			Mid: sampleEventID, TenantId: sampleTenantID, NotificationId: sampleNoticeID,
			Source: eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM, ActionId: sampleActionID, BusinessKey: "storm-42",
			RouteId: sampleRouteID, RouteRevision: 1, OccurredAt: now, ExpiresAt: end,
			Variables: []*eventv1.NotificationVariable{
				{Key: "count", Value: &eventv1.NotificationVariable_IntegerValue{IntegerValue: 3}},
				{Key: "severity", Value: &eventv1.NotificationVariable_IntegerValue{IntegerValue: 2}},
			}, RootMid: sampleRootID, CausationMid: sampleInputID, Hop: 1,
		}),
		"iot.rule.sink.requested.v1": fixedSample(&eventv1.SinkDelivery{
			TenantId: sampleTenantID, TenantEpoch: 1, DispatchId: sampleEventID, ActionId: sampleActionID,
			ExecutionId: sampleExecutionID, BindingId: sampleBindingID, BindingRevision: 3, VersionId: sampleVersionID,
			InputMid: sampleInputID, RootMid: sampleRootID, CausationMid: sampleInputID, Hop: 1, EventTime: now, Deadline: end,
			ProductId: sampleProductID, DeviceId: sampleDeviceID, TargetId: sampleRouteID, TargetRevision: 2,
			Group: "default", RouteRevision: 1, PayloadDigest: digest[:],
		}),
		"iot.rule.subscription.published.v1": fixedSample(&eventv1.SubscriptionMessage{
			TenantId: sampleTenantID, TenantEpoch: 1, DispatchId: sampleEventID, ActionId: sampleActionID,
			ExecutionId: sampleExecutionID, BindingId: sampleBindingID, BindingRevision: 3, VersionId: sampleVersionID,
			InputMid: sampleInputID, RootMid: sampleRootID, CausationMid: sampleInputID, Hop: 1, EventTime: now, Deadline: end,
			ProductId: sampleProductID, DeviceId: sampleDeviceID, SubscriptionId: sampleRouteID,
			SubscriptionRevision: 2, SchemaRevision: 1, ContentType: "application/json", PayloadCipher: cipher, PayloadDigest: digest[:],
			ExpireTime: timestamppb.New(sampleTime.Add(24 * time.Hour)),
		}),
		"iot.alarm.instance.updated.v1": fixedSample(&eventv1.AlarmUpdate{
			TenantId: sampleTenantID, AlarmId: sampleAlarmID, DeviceId: sampleDeviceID, Revision: 4,
			Change: eventv1.AlarmUpdate_CHANGE_COUNT, UpdateTime: now,
		}),
		"iot.notify.inbox.updated.v1": fixedSample(&eventv1.InboxUpdate{
			TenantId: sampleTenantID, InboxId: sampleEventID, UserId: sampleUserID, Revision: 2,
			Change: eventv1.InboxUpdate_CHANGE_READ, UpdateTime: now,
		}),
	}
}

func p3EventSamples() map[string]eventSample {
	samples := p3DomainSamples()
	maps.Copy(samples, p3WorkSamples())
	for _, task := range []struct{ service, kind, collection string }{
		{"rule", "publish", "rulePublishTasks"},
		{"rule", "recompute", "ruleRecomputeTasks"},
		{"alarm", "export", "alarmExportTasks"},
		{"data", "export", "dataExportTasks"},
	} {
		prefix := "iot." + task.service + "." + task.kind
		samples[prefix+".step_scheduled.v1"] = taskStepSample(task.kind)
		samples[prefix+".task_updated.v1"] = taskUpdateSample(task.service, task.kind, task.collection)
	}
	return samples
}
