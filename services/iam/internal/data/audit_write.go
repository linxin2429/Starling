package data

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm/clause"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// AuditLogWriter 实现 biz.AuditLogWriter：iam-audit 消费者只追加写入 audit_log（主键即幂等键，ADR-0028）。
type AuditLogWriter struct{ d *Data }

var _ biz.AuditLogWriter = (*AuditLogWriter)(nil)

// NewAuditLogWriter 创建审计日志写入器。
func NewAuditLogWriter(d *Data) *AuditLogWriter { return &AuditLogWriter{d: d} }

// auditLogConflict 是主键 (id, created_at) 的冲突目标：重复投递与跨租户的主键占用都不写入，由调用方回查区分。
var auditLogConflict = clause.OnConflict{
	Columns:   []clause.Column{{Name: "id"}, {Name: "created_at"}},
	DoNothing: true,
}

// InsertAuditLog 实现 biz.AuditLogWriter。
func (w *AuditLogWriter) InsertAuditLog(ctx context.Context, r *biz.AuditRecord) (bool, error) {
	tx, err := w.d.tx(ctx)
	if err != nil {
		return false, err
	}
	row := auditLogToRow(r)
	res := tx.Clauses(auditLogConflict).Select(auditLogColumns).Create(&row)
	if res.Error != nil {
		if auditRejected(res.Error) {
			return false, fmt.Errorf("%w: 写入审计记录 %s: %w", biz.ErrAuditRejected, r.ID, db.MapError(res.Error))
		}
		return false, wrap("写入审计记录", res.Error)
	}
	return res.RowsAffected == 1, nil
}

// InsertAuditLogs 实现 biz.AuditLogWriter。
func (w *AuditLogWriter) InsertAuditLogs(ctx context.Context, rs []*biz.AuditRecord) (int, error) {
	tx, err := w.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	rows := make([]auditLogModel, len(rs))
	for i, r := range rs {
		rows[i] = auditLogToRow(r)
	}
	res := tx.Clauses(auditLogConflict).Select(auditLogColumns).Create(&rows)
	if res.Error != nil {
		if auditRejected(res.Error) {
			return 0, fmt.Errorf("%w: 成批写入 %d 条审计记录: %w", biz.ErrAuditRejected, len(rs), db.MapError(res.Error))
		}
		return 0, wrap("成批写入审计记录", res.Error)
	}
	return int(res.RowsAffected), nil
}

// AuditLogExists 实现 biz.AuditLogWriter。
func (w *AuditLogWriter) AuditLogExists(ctx context.Context, tenantID, id uuid.UUID, createdAt time.Time,
) (bool, error) {
	tx, err := w.d.tx(ctx)
	if err != nil {
		return false, err
	}
	var n int64
	err = tx.Model(&auditLogModel{}).
		Where("tenant_id = ? AND id = ? AND created_at = ?", tenantID, id, createdAt.UTC()).Count(&n).Error
	if err != nil {
		return false, wrap("查询审计记录", err)
	}
	return n > 0, nil
}

// auditRejected 判断写入错误是否为确定性的永久失败：23514（发生时间不在任何已建分区内，或违反 CHECK 约束）与
// 22 类数据异常（如 inet 格式非法 22P02、文本中的 NUL 字节 22021、jsonb 中的 \u0000 22P05）。重试不会成功，进 DLQ。
func auditRejected(err error) bool {
	code := db.SQLState(err)
	return code == db.SQLStateCheckViolation || strings.HasPrefix(code, "22")
}
