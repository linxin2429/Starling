package service

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"

	commonv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/common/v1"
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// 审计日志与登录日志的资源名前缀。
const (
	auditLogNamePrefix = "auditLogs/"
	loginLogNamePrefix = "loginLogs/"
)

// auditActorTypesToProto 是审计操作者类型到 API 表示的映射。
var auditActorTypesToProto = map[biz.AuditActorType]commonv1.PrincipalType{
	biz.AuditActorUser:        commonv1.PrincipalType_PRINCIPAL_TYPE_USER,
	biz.AuditActorApp:         commonv1.PrincipalType_PRINCIPAL_TYPE_APP,
	biz.AuditActorService:     commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE,
	biz.AuditActorDevice:      commonv1.PrincipalType_PRINCIPAL_TYPE_DEVICE,
	biz.AuditActorUnspecified: commonv1.PrincipalType_PRINCIPAL_TYPE_UNSPECIFIED,
}

// auditLogResults 是审计日志结果到 API 表示的映射。
var auditLogResults = map[biz.LogResult]iamv1.AuditLog_Result{
	biz.LogResultSucceeded: iamv1.AuditLog_RESULT_SUCCEEDED,
	biz.LogResultFailed:    iamv1.AuditLog_RESULT_FAILED,
}

// loginLogEventValues 是登录日志事件到 API 表示的映射。
var loginLogEventValues = map[biz.LoginEvent]iamv1.LoginLog_Event{
	biz.LoginEventLogin:                 iamv1.LoginLog_EVENT_LOGIN,
	biz.LoginEventLogout:                iamv1.LoginLog_EVENT_LOGOUT,
	biz.LoginEventChangeExpiredPassword: iamv1.LoginLog_EVENT_CHANGE_EXPIRED_PASSWORD,
	biz.LoginEventRefreshTokenReused:    iamv1.LoginLog_EVENT_REFRESH_TOKEN_REUSED,
}

// parseLogName 解析 prefix{id} 形式的日志资源名；格式非法按不存在处理（notFound）。
func parseLogName(name, prefix string, notFound error) (uuid.UUID, error) {
	s, ok := strings.CutPrefix(name, prefix)
	id, err := uuid.Parse(s)
	if !ok || err != nil {
		return uuid.Nil, notFound
	}
	return id, nil
}

// tenantName 返回租户资源名；uuid.Nil 为空串。
func tenantName(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return tenantNamePrefix + id.String()
}

// auditValue 把 JSON 对象字节转换为 Struct；nil 为 nil。不是 JSON 对象时报错（落库值由生产方编码，不应出现）。
func auditValue(id uuid.UUID, field string, b []byte) (*structpb.Struct, error) {
	if b == nil {
		return nil, nil
	}
	s := &structpb.Struct{}
	if err := protojson.Unmarshal(b, s); err != nil {
		return nil, fmt.Errorf("审计日志 %s 的 %s 不是 JSON 对象: %w", id, field, err)
	}
	return s, nil
}

// auditLogToProto 把审计日志转换为 API 表示：tenant 对原记录为本租户、对副本为被操作租户；副本的 source_audit_log
// 指向原记录；actor_tenant、client_ip 为空时输出空串。
func auditLogToProto(r *biz.AuditRecord) (*iamv1.AuditLog, error) {
	oldValue, err := auditValue(r.ID, "old_value", r.OldValue)
	if err != nil {
		return nil, err
	}
	newValue, err := auditValue(r.ID, "new_value", r.NewValue)
	if err != nil {
		return nil, err
	}
	out := &iamv1.AuditLog{
		Name: auditLogNamePrefix + r.ID.String(), Source: r.Source, ActorType: auditActorTypesToProto[r.ActorType],
		ActorId: r.ActorID, ActorDisplayName: r.ActorDisplayName, ActorTenant: tenantName(r.ActorTenantID),
		SessionId: r.SessionID, Method: r.Method, Permission: r.Permission, Action: r.Action,
		ResourceType: r.ResourceType, ResourceName: r.ResourceName, OldValue: oldValue, NewValue: newValue,
		ChangedFields: append([]string(nil), r.ChangedFields...), Truncated: r.Truncated,
		Result: auditLogResults[r.Result], ErrorReason: r.ErrorReason, RequestId: r.RequestID, TraceId: r.TraceID,
		OccurTime: userTimestamp(r.CreatedAt), ReceiveTime: userTimestamp(r.ReceivedAt),
		Tenant: tenantName(r.TenantID),
	}
	if r.ClientIP.IsValid() {
		out.ClientIp = r.ClientIP.String()
	}
	if r.IsMirror() {
		out.Tenant = tenantName(r.OriginTenantID)
		out.SourceAuditLog = auditLogNamePrefix + r.SourceID.String()
	}
	return out, nil
}

// loginLogToProto 把登录日志转换为 API 表示：failure_reason 原样输出落库的小写代码；用户、会话、IP 与尝试的租户编码
// 为空时输出空串。
func loginLogToProto(l *biz.LoginLog) *iamv1.LoginLog {
	out := &iamv1.LoginLog{
		Name: loginLogNamePrefix + l.ID.String(), Username: l.Username, Event: loginLogEventValues[l.Event],
		Result: iamv1.LoginLog_RESULT_FAILED, FailureReason: l.FailureReason, UserAgent: l.UserAgent,
		Session: l.SessionResourceName(), OccurTime: userTimestamp(l.At),
	}
	if l.Succeeded {
		out.Result = iamv1.LoginLog_RESULT_SUCCEEDED
	}
	if l.UserID != uuid.Nil {
		out.User = userNamePrefix + l.UserID.String()
	}
	if l.ClientIP.IsValid() {
		out.ClientIp = l.ClientIP.String()
	}
	if l.AttemptedTenantCode != nil {
		out.AttemptedTenantCode = *l.AttemptedTenantCode
	}
	return out
}
