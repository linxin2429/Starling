package data

import (
	"context"
	"database/sql"
	"errors"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Circuit 返回最近一次人工干预。尚未干预时 revision、action 等均为零值。
func (r *Repository) Circuit(ctx context.Context, k biz.Key) (biz.Circuit, error) {
	c := biz.Circuit{Key: k}
	err := r.tenant(ctx, k.TenantID, func(_ context.Context, tx *gorm.DB) error {
		err := tx.Raw(`SELECT script_version,action,revision,updated_at,updated_by
            FROM script_circuit_override WHERE tenant_id=? AND product_id=?`, k.TenantID, k.ID).
			Row().Scan(&c.Version, &c.Action, &c.Revision, &c.UpdatedAt, &c.Updater)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}, db.ReadOnly())
	return c, err
}

// Override 以租户、产品串行覆盖，revision 同事务单调递增。
func (r *Repository) Override(ctx context.Context, c biz.Circuit) (biz.Circuit, error) {
	err := r.tenant(ctx, c.TenantID, func(ctx context.Context, tx *gorm.DB) error {
		err := tx.Raw(`INSERT INTO script_circuit_override
            (id,tenant_id,product_id,script_version,action,revision,created_at,updated_at,created_by,updated_by)
            VALUES (?,?,?,?,?,1,?,?,?,?)
            ON CONFLICT (tenant_id,product_id) DO UPDATE SET script_version=EXCLUDED.script_version,
            action=EXCLUDED.action,revision=script_circuit_override.revision+1,updated_by=EXCLUDED.updated_by,
            updated_at=EXCLUDED.updated_at RETURNING revision`,
			r.ids.New(), c.TenantID, c.ID, c.Version, c.Action, c.UpdatedAt, c.UpdatedAt, c.Updater, c.Updater).
			Row().Scan(&c.Revision)
		if err != nil {
			return err
		}
		return r.events.circuitAudit(ctx, tx, c)
	})
	return c, err
}
