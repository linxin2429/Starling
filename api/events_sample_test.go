package api_test

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
)

// updateSamples 为 true 时重新生成样例文件。只在新增事件类型时使用：已提交的历史样例不得被改写（TEST-37）。
var updateSamples = flag.Bool("update-event-samples", false, "生成缺失的事件样例（不覆盖已有文件）")

// sampleDir 是事件二进制样例目录（TEST-37）。
const sampleDir = "testdata/events"

// 样例中使用的固定值，保证生成结果确定。
const (
	sampleTenantID   = "0190f3c2-7a4b-7c3d-8e5f-0123456789ab"
	samplePlatformID = "00000000-0000-7000-8000-000000000001"
	sampleUserID     = "0190f3c2-7a4b-7c3d-8e5f-0123456789ac"
	sampleEventID    = "0190f3c2-7a4b-7c3d-8e5f-0123456789ad"
)

var sampleTime = time.Date(2026, 11, 9, 8, 0, 0, 0, time.UTC)

// eventSample 描述一种 ce-type 的样例：如何构造（只在生成时使用）以及如何解码校验。
type eventSample struct {
	// build 构造样例消息。
	build func() (proto.Message, error)
	// decode 解码样例并校验关键字段。
	decode func(data []byte) error
}

// domainSample 构造领域事件样例：DomainEvent 外壳 + 指定载荷；source 取事件类型的第一段（MQ-29）。
func domainSample(eventType, aggregateType string, version int64, payload proto.Message) eventSample {
	source, _, _ := strings.Cut(eventType, ".")
	return eventSample{
		build: func() (proto.Message, error) {
			body, err := anypb.New(payload)
			if err != nil {
				return nil, fmt.Errorf("打包载荷: %w", err)
			}
			return &eventv1.DomainEvent{
				Id:               sampleEventID,
				Type:             eventType,
				Source:           source,
				TenantId:         sampleTenantID,
				AggregateType:    aggregateType,
				AggregateId:      sampleTenantID,
				AggregateVersion: version,
				OccurTime:        timestamppb.New(sampleTime),
				Actor: &eventv1.Actor{
					Type: commonv1.PrincipalType_PRINCIPAL_TYPE_USER, Id: sampleUserID, DisplayName: "admin",
				},
				Payload: body,
			}, nil
		},
		decode: func(data []byte) error {
			var ev eventv1.DomainEvent
			if err := proto.Unmarshal(data, &ev); err != nil {
				return fmt.Errorf("解码 DomainEvent: %w", err)
			}
			if ev.GetType() != eventType {
				return fmt.Errorf("type = %q，期望 %q", ev.GetType(), eventType)
			}
			target := payload.ProtoReflect().New().Interface()
			if err := ev.GetPayload().UnmarshalTo(target); err != nil {
				return fmt.Errorf("解码载荷 %T: %w", payload, err)
			}
			return nil
		},
	}
}

// taskStepSample 构造 TASKS 流上的任务步骤样例（ADR-0036，全平台共用 TaskStep）。
func taskStepSample(kind string) eventSample {
	return eventSample{
		build: func() (proto.Message, error) {
			return &eventv1.TaskStep{TenantId: sampleTenantID, TaskId: sampleEventID, Kind: kind, Step: 1}, nil
		},
		decode: func(data []byte) error {
			var step eventv1.TaskStep
			if err := proto.Unmarshal(data, &step); err != nil {
				return fmt.Errorf("解码 TaskStep: %w", err)
			}
			if step.GetKind() != kind {
				return fmt.Errorf("kind = %q，期望 %q", step.GetKind(), kind)
			}
			if step.GetTenantId() == "" || step.GetTaskId() == "" {
				return errors.New("tenant_id 与 task_id 必须非空")
			}
			return nil
		},
	}
}

// deviceEventSample 构造 EVENTS 流上的标准化设备事件样例（DeviceEvent，type 与 payload 一一对应）。
func deviceEventSample(typ eventv1.DeviceEventType, build func(*eventv1.DeviceEvent)) eventSample {
	return eventSample{
		build: func() (proto.Message, error) {
			ev := &eventv1.DeviceEvent{
				Mid:         sampleEventID,
				Type:        typ,
				TenantId:    sampleTenantID,
				ProductId:   sampleUserID,
				DeviceId:    samplePlatformID,
				EventTime:   timestamppb.New(sampleTime),
				ReceiveTime: timestamppb.New(sampleTime),
			}
			build(ev)
			return ev, nil
		},
		decode: func(data []byte) error {
			var ev eventv1.DeviceEvent
			if err := proto.Unmarshal(data, &ev); err != nil {
				return fmt.Errorf("解码 DeviceEvent: %w", err)
			}
			if ev.GetType() != typ {
				return fmt.Errorf("type = %v，期望 %v", ev.GetType(), typ)
			}
			if ev.GetTenantId() == "" || ev.GetDeviceId() == "" || ev.GetPayload() == nil {
				return errors.New("tenant_id、device_id 与 payload 必须非空")
			}
			return nil
		},
	}
}

// auditSample 构造全平台共用的审计记录样例。
func auditSample() eventSample {
	return eventSample{
		build: func() (proto.Message, error) {
			newValue, err := structpb.NewStruct(map[string]any{"display_name": "张三", "email": "z***@example.com"})
			if err != nil {
				return nil, fmt.Errorf("构造 new_value: %w", err)
			}
			return &eventv1.AuditRecord{
				Id:            sampleEventID,
				Source:        "iam",
				TenantId:      sampleTenantID,
				Actor:         &eventv1.Actor{Type: commonv1.PrincipalType_PRINCIPAL_TYPE_USER, Id: sampleUserID},
				ActorTenantId: samplePlatformID,
				Method:        "/iot.iam.v1.UserService/UpdateUser",
				Permission:    "iam:user:update",
				Action:        "updated",
				ResourceType:  "iam.iot/User",
				ResourceName:  "users/" + sampleUserID,
				NewValue:      newValue,
				ChangedFields: []string{"display_name"},
				Result:        eventv1.AuditRecord_RESULT_SUCCEEDED,
				OccurTime:     timestamppb.New(sampleTime),
			}, nil
		},
		decode: func(data []byte) error {
			var rec eventv1.AuditRecord
			if err := proto.Unmarshal(data, &rec); err != nil {
				return fmt.Errorf("解码 AuditRecord: %w", err)
			}
			if rec.GetTenantId() == "" || rec.GetId() == "" {
				return errors.New("tenant_id 与 id 必须非空")
			}
			return nil
		},
	}
}

// eventSamples 按 ce-type 登记全部事件样例。新增事件类型时在此登记并以 -update-event-samples 生成样例文件。
func eventSamples() map[string]eventSample {
	return map[string]eventSample{
		"iot.audit.record.created.v1": auditSample(),
		"iot.iam.tenant.created.v1": domainSample("iam.tenant.created", "tenant", 1,
			&iamv1.TenantCreatedPayload{Code: "acme", Plan: "standard", StorageTier: iamv1.StorageTier_STORAGE_TIER_D90}),
		"iot.iam.tenant.updated.v1": domainSample("iam.tenant.updated", "tenant", 2,
			&iamv1.TenantUpdatedPayload{Plan: "enterprise", ChangedFields: []string{"plan"}}),
		"iot.iam.tenant.disabled.v1": domainSample("iam.tenant.disabled", "tenant", 3,
			&iamv1.TenantStateChangedPayload{Disabled: true, ChangeTime: timestamppb.New(sampleTime)}),
		"iot.iam.tenant.enabled.v1": domainSample("iam.tenant.enabled", "tenant", 4,
			&iamv1.TenantStateChangedPayload{ChangeTime: timestamppb.New(sampleTime)}),
		"iot.iam.permission.changed.v1": domainSample("iam.permission.changed", "tenant_authz", 0,
			&iamv1.PermissionChangedPayload{
				PermVersion: 7, OrgTreeVersion: 3, RoleCodes: []string{"operator"},
				Reason: iamv1.PermissionChangedPayload_REASON_ROLE_PERMISSIONS_CHANGED,
			}),
		"iot.iam.token.revoked.v1": domainSample("iam.token.revoked", "user", 0,
			&iamv1.TokenRevokedPayload{
				UserId: sampleUserID, SessionIds: []string{sampleEventID},
				Reason: iamv1.TokenRevokedPayload_REASON_FORCE_LOGOUT,
			}),
		"iot.iam.user.created.v1": domainSample("iam.user.created", "user", 1,
			&iamv1.UserCreatedPayload{UserId: sampleUserID, Username: "zhangsan"}),
		"iot.iam.user.deleted.v1": domainSample("iam.user.deleted", "user", 5,
			&iamv1.UserDeletedPayload{UserId: sampleUserID, Username: "zhangsan"}),
		"iot.iam.department.deleted.v1": domainSample("iam.department.deleted", "department", 2,
			&iamv1.DepartmentDeletedPayload{DepartmentId: sampleEventID}),
		"iot.iam.app.changed.v1": domainSample("iam.app.changed", "app", 0,
			&iamv1.AppChangedPayload{
				AppId: sampleEventID, AccessKeyIds: []string{"ak1-0190f3c27a4b7c3d8e5f0123456789ab-abcdefghijklmnopqrstuvwxyz"},
				Change: iamv1.AppChangedPayload_CHANGE_DISABLED,
			}),
		"iot.product.product.changed.v1": domainSample("product.product.changed", "product", 3,
			&productv1.ProductChangedPayload{
				ProductKey: "a1B2c3D4e5F", Revision: 3, ThingModelVersion: 1,
				Change: productv1.ProductChangedPayload_CHANGE_THING_MODEL_PUBLISHED,
			}),
		"iot.product.product.deleted.v1": domainSample("product.product.deleted", "product", 4,
			&productv1.ProductDeletedPayload{ProductKey: "a1B2c3D4e5F", DeleteTime: timestamppb.New(sampleTime)}),
		"iot.product.tsl.published.v1": domainSample("product.tsl.published", "product_tsl", 1,
			&productv1.TslPublishedPayload{
				ProductKey: "a1B2c3D4e5F", Version: 1, PublishTime: timestamppb.New(sampleTime),
				ContentSha256: "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
				StorageSchema: &productv1.StorageSchema{
					Version: 1, RowBytes: 86,
					ExtProperties: []*productv1.ExtProperty{
						{Identifier: "history", Encoding: productv1.ExtProperty_ENCODING_JSON},
					},
					Columns: []*productv1.StorageColumn{
						{ColumnName: "c_label", Type: productv1.StorageColumn_COLUMN_TYPE_VARCHAR, LengthBytes: 64, FirstVersion: 1},
						{ColumnName: "c_pump__speed", Type: productv1.StorageColumn_COLUMN_TYPE_INT, FirstVersion: 1},
						{ColumnName: "c_temperature", Type: productv1.StorageColumn_COLUMN_TYPE_DOUBLE, FirstVersion: 1},
					},
				},
			}),
		"iot.pki.certificate.revoked.v1": domainSample("pki.certificate.revoked", "certificate", 2,
			&pkiv1.CertificateRevokedPayload{
				CertificateId: sampleTenantID, DeviceId: sampleUserID, IssuerId: samplePlatformID,
				FingerprintSha256: strings.Repeat("a1", 32), RevokeTime: timestamppb.New(sampleTime),
			}),
		"iot.device.device.changed.v1": domainSample("device.device.changed", "device", 2,
			&devicev1.DeviceChangedPayload{
				DeviceId: samplePlatformID, ProductId: sampleUserID, ProductKey: "a1B2c3D4e5F", DeviceName: "sensor-001",
				Revision: 2, Change: devicev1.DeviceChangedPayload_CHANGE_SECRET_RESET, CredentialRevision: 2,
			}),
		"iot.device.device.access_revoked.v1": domainSample("device.device.access_revoked", "device", 2,
			&devicev1.DeviceAccessRevokedPayload{
				DeviceId: samplePlatformID, ProductId: sampleUserID, ProductKey: "a1B2c3D4e5F", DeviceName: "sensor-001",
				Reason: devicev1.DeviceAccessRevokedPayload_REASON_CREDENTIAL_RESET, Revision: 2, CredentialRevision: 2,
			}),
		"iot.device.device.deleted.v1": domainSample("device.device.deleted", "device", 3,
			&devicev1.DeviceDeletedPayload{
				DeviceId: samplePlatformID, ProductId: sampleUserID, ProductKey: "a1B2c3D4e5F", DeviceName: "sensor-001",
				DeleteTime: timestamppb.New(sampleTime), Cause: devicev1.DeviceDeletedPayload_CAUSE_USER,
			}),
		"iot.device.import.step_scheduled.v1": taskStepSample("import"),
		"iot.device.export.step_scheduled.v1": taskStepSample("export"),
		"iot.device.status.changed.v1": deviceEventSample(eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS,
			func(ev *eventv1.DeviceEvent) {
				ev.Payload = &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
					State: eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, Epoch: 1, Node: "mqtt-0",
					Reason: "connect", Protocol: eventv1.Protocol_PROTOCOL_MQTT,
				}}
			}),
	}
}

// TestEventSamples 逐个解码 testdata/events 下的历史样例（TEST-37、MQ-68）：
// 每个样例都必须有登记的解码方式，每个登记的 ce-type 都必须有样例。
func TestEventSamples(t *testing.T) {
	samples := eventSamples()
	if *updateSamples {
		writeMissingSamples(t, samples)
	}
	entries, err := os.ReadDir(sampleDir)
	if err != nil {
		t.Fatalf("读取样例目录: %v", err)
	}
	seen := make(map[string]bool, len(entries))
	for _, e := range entries {
		ceType, ok := strings.CutSuffix(e.Name(), ".binpb")
		if e.IsDir() || !ok {
			t.Errorf("样例目录中有无法识别的文件 %s", e.Name())
			continue
		}
		seen[ceType] = true
		s, ok := samples[ceType]
		if !ok {
			t.Errorf("样例 %s 没有登记解码方式", e.Name())
			continue
		}
		data, err := os.ReadFile(filepath.Join(sampleDir, e.Name()))
		if err != nil {
			t.Fatalf("读取样例 %s: %v", e.Name(), err)
		}
		if err := s.decode(data); err != nil {
			t.Errorf("样例 %s 无法解码: %v", e.Name(), err)
		}
	}
	missing := make([]string, 0)
	for ceType := range samples {
		if !seen[ceType] {
			missing = append(missing, ceType)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("以下 ce-type 缺少样例（执行 go test -run TestEventSamples -update-event-samples 生成）：%v", missing)
	}
}

// writeMissingSamples 为尚无样例文件的 ce-type 生成样例；已有文件一律不覆盖。
func writeMissingSamples(t *testing.T, samples map[string]eventSample) {
	t.Helper()
	if err := os.MkdirAll(sampleDir, 0o750); err != nil {
		t.Fatalf("创建样例目录: %v", err)
	}
	for ceType, s := range samples {
		path := filepath.Join(sampleDir, ceType+".binpb")
		if _, err := os.Stat(path); err == nil {
			continue
		}
		msg, err := s.build()
		if err != nil {
			t.Fatalf("构造样例 %s: %v", ceType, err)
		}
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
		if err != nil {
			t.Fatalf("编码样例 %s: %v", ceType, err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatalf("写入样例 %s: %v", ceType, err)
		}
	}
}
