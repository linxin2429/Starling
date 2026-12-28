// Package data 实现告警事务仓储、加密、受信内部服务访问、任务与事件适配器。
package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/observe"
)

// Repository 在同一租户事务里提交业务和发件箱。平台池只负责枚举授权索引。
type Repository struct {
	App, Platform *db.DB
	Clock         clock.Clock
	Writer        *outbox.Writer
	Audit         *audit.Recorder
	Metrics       *observe.Metrics
	scans         scanLog
}

const system = "system:alarm"

func (r *Repository) now() time.Time { return r.Clock.Now().UTC().Truncate(time.Microsecond) }
func (r *Repository) id() string     { return idgen.NewV7At(r.now()).String() }

// InTx 始终绑定请求租户。内部消费者在已有事务的上下文中执行时继承同一范围。
func (r *Repository) InTx(ctx context.Context, tenant string, fn func(context.Context) error) error {
	if !biz.IsID(tenant) {
		return db.ErrInvalidTenant
	}
	if _, ok := r.App.Tx(ctx); ok {
		if tenantID(ctx) != tenant {
			return db.ErrInvalidTenant
		}
		return fn(ctx)
	}
	var done commitActions
	ctx = context.WithValue(ctx, commitKey{}, &done)
	err := r.App.InTx(db.WithTenant(ctx, tenant), fn, db.WithMaxRetries(0))
	if err == nil {
		for _, action := range done {
			action(ctx)
		}
	}
	return db.MapError(err)
}

func (r *Repository) tx(ctx context.Context) *gorm.DB {
	tx, ok := r.App.Tx(ctx)
	if !ok {
		tx = r.App.Conn(ctx).Session(&gorm.Session{})
		_ = tx.AddError(db.ErrInvalidTenant) // 使此会话的后续读写立即失败。
	}
	return tx
}

func tenantID(ctx context.Context) string {
	id, _ := db.TenantFrom(ctx)
	return id
}

func stamp(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC()
}

func optional(id string) any {
	if id == "" {
		return nil
	}
	return id
}

func lock(mode biz.Lock) string {
	switch mode {
	case biz.Shared:
		return " FOR SHARE"
	case biz.Exclusive:
		return " FOR UPDATE"
	default:
		return ""
	}
}

func changed(res *gorm.DB) error {
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return biz.ErrConflict
	}
	return nil
}

func missing(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return biz.ErrNotFound
	}
	return err
}

func encode(v any) ([]byte, error) {
	body, err := biz.Snapshot(v)
	if err != nil {
		return nil, fmt.Errorf("alarm: 编码持久快照: %w", err)
	}
	return body, nil
}

func decode(body []byte, v any) error {
	if err := biz.Restore(body, v); err != nil {
		return fmt.Errorf("alarm: 校验持久快照: %w", err)
	}
	return nil
}

type scanner interface{ Scan(...any) error }

func collect[T any](q *gorm.DB, scan func(scanner) (T, error)) (values []T, err error) {
	rows, err := q.Rows()
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return nil, err
		}
		values = append(values, item)
	}
	return values, rows.Err()
}

func snapshot[T any](row scanner) (T, error) {
	var raw []byte
	var v T
	if err := row.Scan(&raw); err != nil {
		return v, missing(err)
	}
	err := decode(raw, &v)
	return v, err
}

// 审计引用沿用北向资源名。内部处理的信号、通知和定时意图各用独立名称，避免误指向告警实例。
func auditResource(entity string) (string, string) {
	switch entity {
	case "alarm":
		return "Alarm", "alarms"
	case "policy":
		return "AlarmPolicy", "alarmPolicies"
	case "template":
		return "AlarmTemplate", "alarmTemplates"
	case "silence":
		return "AlarmSilence", "alarmSilences"
	case "on_call_group":
		return "OnCallGroup", "onCallGroups"
	case "record":
		return "AlarmRecord", "alarmRecords"
	case "note":
		return "AlarmNote", "alarmNotes"
	case "export":
		return "AlarmExportTask", "alarmExportTasks"
	case "signal":
		return "AlarmSignal", "alarmSignals"
	case "notification":
		return "AlarmNotification", "alarmNotifications"
	case "timer":
		return "AlarmTimer", "alarmTimers"
	case "inspection":
		return "AlarmInspection", "alarmInspections"
	case "retention":
		return "AlarmRetention", "alarmRetentions"
	default:
		return "AlarmOperation", "alarmOperations"
	}
}

// RecordAudit 只向审计流写入已脱敏的资源标识与统计。禁止输出加密前的操作内容。
func (r *Repository) RecordAudit(ctx context.Context, a biz.Audit) error {
	if a.TenantID != tenantID(ctx) {
		return biz.ErrDenied
	}
	kind, collection := auditResource(a.Entity)
	entry := audit.Entry{
		TenantID: a.TenantID, Entity: a.Entity, Action: a.Action, Permission: a.Permission, Method: a.Method,
		ResourceType: "alarm.iot/" + kind, ResourceName: collection + "/" + a.ID,
		New: &alarmv1.AlarmAuditSummary{
			ResourceId: a.ID, Revision: a.Revision, State: a.State, Reason: a.Reason, Count: a.Count, Digest: a.Digest,
		},
	}
	if a.Actor == system {
		entry.Actor = new(audit.SystemActor("alarm"))
	}
	return r.Audit.Record(ctx, r.tx(ctx), entry)
}

// AdjustUsage 在计数行锁内更新配额，避免读写间隙超发。
func (r *Repository) AdjustUsage(ctx context.Context, kind string, delta, limit int) error {
	now := r.now()
	tx := r.tx(ctx)
	if delta > 0 {
		if err := tx.Exec(`INSERT INTO alarm_usage
			(id,tenant_id,kind,used,created_at,updated_at,created_by,updated_by)
			VALUES (?,?,?,0,?,?,?,?) ON CONFLICT (tenant_id,kind) DO NOTHING`,
			r.id(), tenantID(ctx), kind, now, now, system, system).Error; err != nil {
			return err
		}
	}
	result := tx.Exec(`UPDATE alarm_usage SET used=used+?,updated_at=? WHERE tenant_id=? AND kind=?
		AND used+? >= 0 AND (? < 0 OR used+? <= ?)`, delta, now, tenantID(ctx), kind, delta, delta, delta, limit)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return biz.ErrQuota
	}
	return nil
}

var _ biz.Store = (*Repository)(nil)
