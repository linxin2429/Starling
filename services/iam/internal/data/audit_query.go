package data

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// 本文件实现审计日志与登录日志查询共用的键集条件，以及审计日志查询端口（T6）。两张表按 created_at 月分区：
// 查询总是带 tenant_id 与有界的 created_at 窗口（分区裁剪，PG-40、PG-61），按 (created_at, id) 降序键集分页，
// 走 (tenant_id, created_at DESC, id DESC) 索引。

// errLogLimit 表示列表查询的行数上限非法（编程错误：biz 总是传页大小 + 1）。
var errLogLimit = errors.New("iam: 日志查询的行数上限须大于 0")

// logWindow 给查询加上租户与时间窗口条件 tenant_id = ? AND created_at >= ? AND created_at < ?。
func logWindow(q *gorm.DB, tenantID uuid.UUID, w biz.TimeWindow) *gorm.DB {
	return q.Where("tenant_id = ? AND created_at >= ? AND created_at < ?", tenantID, w.From.UTC(), w.To.UTC())
}

// logKeyset 给查询加上键集游标条件（after 为 nil 表示首页）、降序与行数上限。
func logKeyset(q *gorm.DB, after *biz.LogCursor, limit int) (*gorm.DB, error) {
	if limit <= 0 {
		return nil, errLogLimit
	}
	if after != nil {
		q = q.Where("(created_at, id) < (?, ?)", after.CreatedAt.UTC(), after.ID)
	}
	return q.Order("created_at DESC, id DESC").Limit(limit), nil
}

// AuditLogReader 实现 biz.AuditLogReader：在调用方租户的事务内读取 audit_log。
type AuditLogReader struct{ d *Data }

var _ biz.AuditLogReader = (*AuditLogReader)(nil)

// NewAuditLogReader 创建审计日志查询端口。
func NewAuditLogReader(d *Data) *AuditLogReader { return &AuditLogReader{d: d} }

// GetAuditLog 实现 biz.AuditLogReader。
func (r *AuditLogReader) GetAuditLog(ctx context.Context, tenantID, id uuid.UUID, w biz.TimeWindow,
) (*biz.AuditRecord, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var row auditLogModel
	err = logWindow(tx.Select(auditLogColumns), tenantID, w).Where("id = ?", id).Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrAuditLogNotFound
	}
	if err != nil {
		return nil, wrap("读取审计日志", err)
	}
	return auditLogFromRow(&row)
}

// ListAuditLogs 实现 biz.AuditLogReader：过滤字段为等值条件；Tenant 等于查询租户时只匹配原记录，否则匹配该租户的副本。
func (r *AuditLogReader) ListAuditLogs(ctx context.Context, tenantID uuid.UUID, q biz.AuditLogQuery,
) ([]*biz.AuditRecord, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	db := auditLogFilter(logWindow(tx.Select(auditLogColumns), tenantID, q.Window), tenantID, q.Filter)
	if db, err = logKeyset(db, q.After, q.Limit); err != nil {
		return nil, err
	}
	var rows []auditLogModel
	if err := db.Find(&rows).Error; err != nil {
		return nil, wrap("列出审计日志", err)
	}
	out := make([]*biz.AuditRecord, len(rows))
	for i := range rows {
		if out[i], err = auditLogFromRow(&rows[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// auditLogFilter 追加审计日志的过滤条件（零值字段不过滤）。
func auditLogFilter(q *gorm.DB, tenantID uuid.UUID, f biz.AuditLogFilter) *gorm.DB {
	eq := []struct {
		column, value string
	}{
		{"source", f.Source},
		{"actor_id", f.ActorID},
		{"resource_type", f.ResourceType},
		{"resource_name", f.ResourceName},
		{"action", f.Action},
		{"result", string(f.Result)},
	}
	for _, c := range eq {
		if c.value != "" {
			q = q.Where(c.column+" = ?", c.value)
		}
	}
	switch f.Tenant {
	case uuid.Nil:
	case tenantID:
		q = q.Where("origin_tenant_id IS NULL")
	default:
		q = q.Where("origin_tenant_id = ?", f.Tenant)
	}
	return q
}
