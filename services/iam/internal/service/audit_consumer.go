package service

import (
	"context"
	"errors"
	"fmt"
	"net/netip"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// AuditConsumer 是 iam-audit 消费者的消息处理器（传输层，设计第 6.7 节）：解码 AUDIT 流上的审计记录，连同消息头交给
// biz.AuditIngest 成批落库，并把结果映射为 pkg/mq 的确认语义。追踪由 pkg/mq 为每批消息建立的 process span 承担
// （该 span 以 link 关联各条消息的 traceparent），这里不再另建；日志也由 pkg/mq 在确认时统一记录。
type AuditConsumer struct {
	ingest *biz.AuditIngest
}

// NewAuditConsumer 创建审计消费者处理器。
func NewAuditConsumer(ingest *biz.AuditIngest) *AuditConsumer {
	return &AuditConsumer{ingest: ingest}
}

// HandleBatch 实现 mq.BatchHandler，结果与 ds 等长同序：ce-type 不是审计记录时跳过（MQ-51，Ack 且计 skipped，不进
// DLQ）；解码、转换失败与 biz 拒绝的记录以 mq.Permanent 返回（进 dlq.iam.iam-audit）；其他错误原样返回，由 pkg/mq
// 退避重投。
func (c *AuditConsumer) HandleBatch(ctx context.Context, ds []*mq.Delivery) []error {
	errs := make([]error, len(ds))
	ms := make([]biz.AuditMessage, 0, len(ds))
	indexes := make([]int, 0, len(ds))
	for i, d := range ds {
		rec, err := c.decode(d)
		if err != nil {
			errs[i] = err
			continue
		}
		ms = append(ms, biz.AuditMessage{
			Subject: d.Subject, MessageID: d.ID(), MessageTenant: d.Tenant(), Record: rec,
		})
		indexes = append(indexes, i)
	}
	for j, err := range c.ingest.Ingest(ctx, ms) {
		if errors.Is(err, biz.ErrAuditRejected) {
			err = mq.Permanent(err)
		}
		errs[indexes[j]] = err
	}
	return errs
}

// decode 把一条消息解码为领域记录。
func (c *AuditConsumer) decode(d *mq.Delivery) (*biz.AuditRecord, error) {
	if d.Type() != audit.CEType {
		return nil, mq.ErrSkip
	}
	var pb eventv1.AuditRecord
	if err := d.Unmarshal(&pb); err != nil {
		return nil, mq.Permanent(c.ingest.Reject(err))
	}
	rec, err := auditRecordFromProto(&pb)
	if err != nil {
		return nil, mq.Permanent(c.ingest.Reject(err))
	}
	return rec, nil
}

// auditActorTypes 把操作者的主体类型映射为 audit_log.actor_type。
var auditActorTypes = map[commonv1.PrincipalType]biz.AuditActorType{
	commonv1.PrincipalType_PRINCIPAL_TYPE_UNSPECIFIED: biz.AuditActorUnspecified,
	commonv1.PrincipalType_PRINCIPAL_TYPE_USER:        biz.AuditActorUser,
	commonv1.PrincipalType_PRINCIPAL_TYPE_APP:         biz.AuditActorApp,
	commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE:     biz.AuditActorService,
	commonv1.PrincipalType_PRINCIPAL_TYPE_DEVICE:      biz.AuditActorDevice,
}

// auditResults 把操作结果映射为 audit_log.result（RESULT_UNSPECIFIED 按成功处理）。
var auditResults = map[eventv1.AuditRecord_Result]biz.LogResult{
	eventv1.AuditRecord_RESULT_UNSPECIFIED: biz.LogResultSucceeded,
	eventv1.AuditRecord_RESULT_SUCCEEDED:   biz.LogResultSucceeded,
	eventv1.AuditRecord_RESULT_FAILED:      biz.LogResultFailed,
}

// auditRecordFromProto 把消息体转换为领域记录；ID、租户 ID 或 client_ip 格式非法、枚举取值未知、前后值超过
// audit.MaxValueBytes（与发布侧同样按 protobuf 编码大小计）时报错。其余字段的校验在 biz。
func auditRecordFromProto(pb *eventv1.AuditRecord) (*biz.AuditRecord, error) {
	id, err := uuid.Parse(pb.GetId())
	if err != nil {
		return nil, fmt.Errorf("id %q 非法: %w", pb.GetId(), err)
	}
	tenant, err := optionalUUID("tenant_id", pb.GetTenantId())
	if err != nil {
		return nil, err
	}
	actorTenant, err := optionalUUID("actor_tenant_id", pb.GetActorTenantId())
	if err != nil {
		return nil, err
	}
	if pb.GetActor() == nil {
		return nil, errors.New("缺少 actor")
	}
	actorType, ok := auditActorTypes[pb.GetActor().GetType()]
	if !ok {
		return nil, fmt.Errorf("actor.type %d 未知", pb.GetActor().GetType())
	}
	result, ok := auditResults[pb.GetResult()]
	if !ok {
		return nil, fmt.Errorf("result %d 未知", pb.GetResult())
	}
	if pb.GetOccurTime() == nil {
		return nil, errors.New("缺少 occur_time")
	}
	if err := pb.GetOccurTime().CheckValid(); err != nil {
		return nil, fmt.Errorf("occur_time 非法: %w", err)
	}
	oldValue, err := auditValueJSON("old_value", pb.GetOldValue())
	if err != nil {
		return nil, err
	}
	newValue, err := auditValueJSON("new_value", pb.GetNewValue())
	if err != nil {
		return nil, err
	}
	var ip netip.Addr
	if s := pb.GetClientIp(); s != "" {
		if ip, err = netip.ParseAddr(s); err != nil || ip.Zone() != "" {
			return nil, fmt.Errorf("client_ip %q 不是合法的 IP 地址", s)
		}
	}
	return &biz.AuditRecord{
		ID: id, CreatedAt: pb.GetOccurTime().AsTime(), TenantID: tenant, Source: pb.GetSource(),
		ActorType: actorType, ActorID: pb.GetActor().GetId(), ActorDisplayName: pb.GetActor().GetDisplayName(),
		ActorTenantID: actorTenant, SessionID: pb.GetSessionId(), Method: pb.GetMethod(),
		Permission: pb.GetPermission(), Action: pb.GetAction(), ResourceType: pb.GetResourceType(),
		ResourceName: pb.GetResourceName(), OldValue: oldValue, NewValue: newValue,
		ChangedFields: pb.GetChangedFields(), Truncated: pb.GetTruncated(), Result: result,
		ErrorReason: pb.GetErrorReason(), RequestID: pb.GetRequestId(), TraceID: pb.GetTraceId(), ClientIP: ip,
	}, nil
}

// optionalUUID 解析可为空的 UUID 字段；空串为 uuid.Nil。
func optionalUUID(field, s string) (uuid.UUID, error) {
	if s == "" {
		return uuid.Nil, nil
	}
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%s %q 非法: %w", field, s, err)
	}
	return id, nil
}

// auditValueJSON 把前后值编码为 JSON 对象的字节；nil 为 NULL，超过 audit.MaxValueBytes 时报错。
func auditValueJSON(field string, v *structpb.Struct) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	if n := proto.Size(v); n > audit.MaxValueBytes {
		return nil, fmt.Errorf("%s 大小 %d 字节超过上限 %d", field, n, audit.MaxValueBytes)
	}
	b, err := protojson.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("编码 %s: %w", field, err)
	}
	return b, nil
}
