package pg

import (
	"context"
	"encoding/json/v2"
	"fmt"

	"github.com/google/uuid"
	"gorm.io/gorm"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

const insertTableSQL = `INSERT INTO super_table (id,database_name,stable_name,product_tenant_id,product_id,columns)
 VALUES (?,?,?,?,?,'{}'::jsonb) ON CONFLICT (database_name,stable_name) DO NOTHING`

const lockTableSQL = `SELECT id,product_tenant_id,product_id,columns FROM super_table
 WHERE database_name=? AND stable_name=? FOR UPDATE`

type tableRow struct {
	ID                         uuid.UUID
	ProductTenantID, ProductID uuid.NullUUID
	Columns                    []byte
	StableName                 string
}

func tenant(t schema.Target) string {
	if t.Product.TenantID == uuid.Nil {
		return audit.PlatformTenantID
	}
	return t.Product.TenantID.String()
}

// Begin 锁住单表的登记记录；先并入目标结构，存在 DDL 时在同一事务写入开始审计。
func (s Registry) Begin(ctx context.Context, p schema.Plan) error {
	err := s.DB.InTx(db.WithTenant(ctx, tenant(p.Target)), func(ctx context.Context) error {
		tx := s.DB.Conn(ctx)
		if err := tx.Exec(insertTableSQL, s.IDs.New(), p.Database, p.Stable,
			optional(p.Product.TenantID), optional(p.Product.ProductID)).Error; err != nil {
			return err
		}
		var row tableRow
		if err := tx.Raw(lockTableSQL, p.Database, p.Stable).Scan(&row).Error; err != nil {
			return err
		}
		if row.ProductTenantID.UUID != p.Product.TenantID || row.ProductID.UUID != p.Product.ProductID {
			return schema.ErrConflict
		}
		var columns map[string]string
		if err := json.Unmarshal(row.Columns, &columns); err != nil {
			return fmt.Errorf("解码超级表登记: %w", err)
		}
		if err := schema.MergeRegistration(columns, p.Columns); err != nil {
			return err
		}
		data, err := json.Marshal(columns)
		if err != nil {
			return fmt.Errorf("编码超级表登记: %w", err)
		}
		const update = `UPDATE super_table SET columns=?::jsonb,updated_at=now() WHERE id=? AND columns<>?::jsonb`
		if err := tx.Exec(update, string(data), row.ID, string(data)).Error; err != nil {
			return err
		}
		return s.record(ctx, tx, p, "schema_change_started", nil)
	})
	if err != nil {
		return fmt.Errorf("登记超级表: %w", err)
	}
	return nil
}

// Complete 原子提交 DDL 结果与补偿进度；没有实际 DDL 的请求只写结果。
func (s Registry) Complete(ctx context.Context, p schema.Plan, r *schema.Request, operationErr error) error {
	if r == nil && len(p.Changes) == 0 {
		return nil
	}
	err := s.DB.InTx(db.WithTenant(ctx, tenant(p.Target)), func(ctx context.Context) error {
		tx := s.DB.Conn(ctx)
		if r != nil {
			if err := s.completeRequest(tx, r, operationErr); err != nil {
				return err
			}
		}
		return s.record(ctx, tx, p, "schema_change_finished", operationErr)
	})
	if err != nil {
		return fmt.Errorf("结束超级表变更: %w", err)
	}
	return nil
}

func (s Registry) record(ctx context.Context, tx *gorm.DB, p schema.Plan, action string, operationErr error) error {
	if len(p.Changes) == 0 {
		return nil
	}
	count := len(p.Changes)
	if count > 4096 {
		return schema.ErrBudget
	}
	source := map[string]datav1.SchemaChangeAuditSummary_Trigger{
		schema.Startup:      datav1.SchemaChangeAuditSummary_TRIGGER_STARTUP,
		schema.Compensation: datav1.SchemaChangeAuditSummary_TRIGGER_WRITE_COMPENSATION,
		schema.Published:    datav1.SchemaChangeAuditSummary_TRIGGER_TSL_PUBLISHED,
	}
	entry := audit.Entry{
		Entity: "stable", Action: action, TenantID: tenant(p.Target),
		ResourceType: "data.iot/Stable", ResourceName: "databases/" + p.Database + "/stables/" + p.Stable,
		Actor: new(audit.SystemActor("data")),
		New: &datav1.SchemaChangeAuditSummary{
			Database: p.Database, Stable: p.Stable, Trigger: source[p.Trigger],
			SchemaVersion: p.Version, Created: p.Created,
			ColumnChanges: p.Changes[:min(len(p.Changes), 200)], ColumnChangeCount: int32(count),
		},
	}
	if operationErr != nil {
		entry.Result = eventv1.AuditRecord_RESULT_FAILED
		entry.ErrorReason = schema.FailureCode(operationErr)
		if entry.ErrorReason == "" {
			entry.ErrorReason = "UNAVAILABLE"
		}
	}
	return s.Audit.Record(ctx, tx, entry)
}

// Registered 在核对完实际结构后读取该库的预期列，产品已删除的登记仍保留。
func (s Registry) Registered(ctx context.Context, database string) (map[string]map[string]string, error) {
	var rows []tableRow
	err := s.DB.InTx(ctx, func(ctx context.Context) error {
		const query = "SELECT stable_name, columns FROM super_table WHERE database_name=?"
		return s.DB.Conn(ctx).Raw(query, database).Scan(&rows).Error
	}, db.TenantOptional(), db.ReadOnly())
	if err != nil {
		return nil, fmt.Errorf("读取超级表登记: %w", err)
	}
	all := make(map[string]map[string]string, len(rows))
	for _, row := range rows {
		var columns map[string]string
		if err := json.Unmarshal(row.Columns, &columns); err != nil {
			return nil, fmt.Errorf("解析超级表登记: %w", err)
		}
		all[row.StableName] = columns
	}
	return all, nil
}
