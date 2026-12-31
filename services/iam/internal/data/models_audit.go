package data

import (
	"fmt"
	"net/netip"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// auditLogModel 对应 audit_log（按月分区、只追加；表结构见迁移 20261111010600_create_log.sql）。iam-audit 消费者写入，
// AuditService 查询读取（T6）。jsonb 以 JSON 字节读写（NULL 为 nil），text[] 用 textArray，inet 以文本读写。
type auditLogModel struct {
	ID               uuid.UUID  `gorm:"column:id;primaryKey"`
	CreatedAt        time.Time  `gorm:"column:created_at;primaryKey;autoCreateTime:false"`
	TenantID         uuid.UUID  `gorm:"column:tenant_id"`
	ReceivedAt       time.Time  `gorm:"column:received_at"`
	Source           string     `gorm:"column:source"`
	ActorType        string     `gorm:"column:actor_type"`
	ActorID          string     `gorm:"column:actor_id"`
	ActorDisplayName string     `gorm:"column:actor_display_name"`
	ActorTenantID    *uuid.UUID `gorm:"column:actor_tenant_id"`
	SessionID        *string    `gorm:"column:session_id"`
	Method           string     `gorm:"column:method"`
	Permission       string     `gorm:"column:permission"`
	Action           string     `gorm:"column:action"`
	ResourceType     string     `gorm:"column:resource_type"`
	ResourceName     string     `gorm:"column:resource_name"`
	OldValue         []byte     `gorm:"column:old_value"`
	NewValue         []byte     `gorm:"column:new_value"`
	ChangedFields    textArray  `gorm:"column:changed_fields"`
	IsTruncated      bool       `gorm:"column:is_truncated"`
	Result           string     `gorm:"column:result"`
	ErrorReason      string     `gorm:"column:error_reason"`
	RequestID        string     `gorm:"column:request_id"`
	TraceID          string     `gorm:"column:trace_id"`
	ClientIP         *string    `gorm:"column:client_ip"`
	SourceID         *uuid.UUID `gorm:"column:source_id"`
	OriginTenantID   *uuid.UUID `gorm:"column:origin_tenant_id"`
	RepeatCount      int32      `gorm:"column:repeat_count"`
	UpdatedAt        time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy        string     `gorm:"column:created_by"`
	UpdatedBy        string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (auditLogModel) TableName() string { return "audit_log" }

// auditLogColumns 是 audit_log 的全部列（写入与读取共用，禁止 SELECT *）。
var auditLogColumns = []string{
	"id", "created_at", "tenant_id", "received_at", "source", "actor_type", "actor_id", "actor_display_name",
	"actor_tenant_id", "session_id", "method", "permission", "action", "resource_type", "resource_name", "old_value",
	"new_value", "changed_fields", "is_truncated", "result", "error_reason", "request_id", "trace_id", "client_ip",
	"source_id", "origin_tenant_id", "updated_at", "created_by", "updated_by", "repeat_count",
}

// auditLogToRow 把领域审计记录转换为模型（时间统一为 UTC；零值的可空字段写 NULL）。
func auditLogToRow(r *biz.AuditRecord) auditLogModel {
	return auditLogModel{
		ID: r.ID, CreatedAt: r.CreatedAt.UTC(), TenantID: r.TenantID, ReceivedAt: r.ReceivedAt.UTC(), Source: r.Source,
		ActorType: string(r.ActorType), ActorID: r.ActorID, ActorDisplayName: r.ActorDisplayName,
		ActorTenantID: nullableID(r.ActorTenantID), SessionID: nullableText(r.SessionID), Method: r.Method,
		Permission: r.Permission, Action: r.Action, ResourceType: r.ResourceType, ResourceName: r.ResourceName,
		OldValue: r.OldValue, NewValue: r.NewValue, ChangedFields: textArray(r.ChangedFields), IsTruncated: r.Truncated,
		Result: string(r.Result), ErrorReason: r.ErrorReason, RequestID: r.RequestID, TraceID: r.TraceID,
		ClientIP: sessionIPColumn(r.ClientIP), SourceID: nullableID(r.SourceID),
		OriginTenantID: nullableID(r.OriginTenantID), UpdatedAt: r.UpdatedAt.UTC(), CreatedBy: r.CreatedBy,
		UpdatedBy: r.UpdatedBy, RepeatCount: 1,
	}
}

// auditLogFromRow 把模型转换为领域审计记录；client_ip 不是合法地址时报错（不返回半成品）。
func auditLogFromRow(row *auditLogModel) (*biz.AuditRecord, error) {
	r := &biz.AuditRecord{
		ID: row.ID, CreatedAt: row.CreatedAt, TenantID: row.TenantID, ReceivedAt: row.ReceivedAt, Source: row.Source,
		ActorType: biz.AuditActorType(row.ActorType), ActorID: row.ActorID, ActorDisplayName: row.ActorDisplayName,
		ActorTenantID: deref(row.ActorTenantID), SessionID: deref(row.SessionID), Method: row.Method,
		Permission: row.Permission, Action: row.Action, ResourceType: row.ResourceType, ResourceName: row.ResourceName,
		OldValue: row.OldValue, NewValue: row.NewValue, ChangedFields: []string(row.ChangedFields),
		Truncated: row.IsTruncated, Result: biz.LogResult(row.Result), ErrorReason: row.ErrorReason,
		RequestID: row.RequestID, TraceID: row.TraceID, SourceID: deref(row.SourceID),
		OriginTenantID: deref(row.OriginTenantID), UpdatedAt: row.UpdatedAt, CreatedBy: row.CreatedBy,
		UpdatedBy: row.UpdatedBy,
	}
	if row.ClientIP != nil {
		ip, err := netip.ParseAddr(*row.ClientIP)
		if err != nil {
			return nil, fmt.Errorf("审计日志 %s 的客户端 IP 非法: %w", row.ID, err)
		}
		r.ClientIP = ip
	}
	return r, nil
}

// loginLogFromRow 把 login_log 模型转换为领域读取表示；client_ip 不是合法地址时报错。
func loginLogFromRow(row *loginLogModel) (*biz.LoginLog, error) {
	l := &biz.LoginLog{
		ID: row.ID,
		LoginLogEntry: biz.LoginLogEntry{
			TenantID: row.TenantID, UserID: deref(row.UserID), Username: row.Username, Event: biz.LoginEvent(row.Event),
			Succeeded: row.Result == loginLogResultSucceed, FailureReason: row.FailureReason, UserAgent: row.UserAgent,
			SessionID: deref(row.SessionID), AttemptedTenantCode: row.AttemptedTenantCode, At: row.CreatedAt,
			By: row.CreatedBy,
		},
		UpdatedAt: row.UpdatedAt, UpdatedBy: row.UpdatedBy,
	}
	if row.ClientIP != nil {
		ip, err := netip.ParseAddr(*row.ClientIP)
		if err != nil {
			return nil, fmt.Errorf("登录日志 %s 的客户端 IP 非法: %w", row.ID, err)
		}
		l.ClientIP = ip
	}
	return l, nil
}

// nullableText 把空串映射为 NULL。
func nullableText(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
