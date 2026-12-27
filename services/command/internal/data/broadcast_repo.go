package data

import (
	"context"
	"database/sql"
	"errors"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

const broadcastCols = `id,tenant_id,product_id,product_key,path,topic,qos,content_json,payload_size,
    node_count,responded_node_count,recipient_count,finished_at,audited_at,created_at,created_by`

func scanBroadcast(row scanner, b *biz.Broadcast) error {
	var finished, audited sql.NullTime
	err := row.Scan(&b.ID, &b.TenantID, &b.ProductID, &b.ProductKey, &b.Path, &b.Topic, &b.QoS, &b.ContentJSON,
		&b.PayloadSize, &b.Nodes, &b.Responded, &b.Recipients, &finished, &audited, &b.CreatedAt, &b.Creator)
	b.FinishedAt, b.AuditedAt = finished.Time, audited.Time
	return err
}

// CreateBroadcast 必须先登记节点数与幂等键才能发起扇出。
func (r *Repository) CreateBroadcast(ctx context.Context, b biz.Broadcast, req biz.Request) error {
	return r.create(ctx, b.Key, req, "broadcast", b.Name(), func(_ context.Context, tx *gorm.DB) error {
		return tx.Exec(`INSERT INTO broadcast
            (id,tenant_id,product_id,product_key,path,topic,qos,content_json,payload_size,
            node_count,responded_node_count,recipient_count,created_at,updated_at,created_by,updated_by)
            VALUES(?,?,?,?,?,?,?,?,?,?,0,0,?,?,?,?)`,
			b.ID, b.TenantID, b.ProductID, b.ProductKey, b.Path, b.Topic, b.QoS, b.ContentJSON, b.PayloadSize,
			b.Nodes, b.CreatedAt, b.CreatedAt, b.Creator, b.Creator).Error
	})
}

func loadBroadcast(tx *gorm.DB, key biz.Key, lock bool) (biz.Broadcast, error) {
	b := biz.Broadcast{Key: key}
	missing := biz.ErrBroadcastNotFound.WithMetadata("broadcast", b.Name())
	at, ok := idgen.Timestamp(key.ID)
	if !ok {
		return b, missing
	}
	query := "SELECT " + broadcastCols + " FROM broadcast WHERE tenant_id=? AND id=? AND created_at=?"
	if lock {
		query += " FOR UPDATE"
	}
	err := scanBroadcast(tx.Raw(query, key.TenantID, key.ID, at).Row(), &b)
	if errors.Is(err, sql.ErrNoRows) {
		return b, missing
	}
	return b, err
}

// GetBroadcast 由广播的 ID 推出创建时间，裁剪分区。
func (r *Repository) GetBroadcast(ctx context.Context, key biz.Key) (biz.Broadcast, error) {
	var b biz.Broadcast
	err := r.tenant(ctx, key.TenantID, func(_ context.Context, tx *gorm.DB) error {
		var err error
		b, err = loadBroadcast(tx, key, false)
		return err
	}, db.ReadOnly())
	return b, err
}

// FinishBroadcast 按 audited_at 防止重复审计。收尾任务不写 finished_at，也绝不重发广播。
func (r *Repository) FinishBroadcast(ctx context.Context, b biz.Broadcast) (biz.Broadcast, error) {
	var out biz.Broadcast
	err := r.tenant(ctx, b.TenantID, func(ctx context.Context, tx *gorm.DB) error {
		current, err := loadBroadcast(tx, b.Key, true)
		if err != nil {
			return err
		}
		out = current
		if !out.AuditedAt.IsZero() {
			return nil
		}
		out.AuditedAt = r.clock.Now()
		if !b.FinishedAt.IsZero() {
			out.Responded, out.Recipients, out.FinishedAt = b.Responded, b.Recipients, b.FinishedAt
		}
		res := tx.Exec(`UPDATE broadcast SET responded_node_count=?,recipient_count=?,finished_at=?,
            audited_at=?,updated_at=?,updated_by=?
            WHERE tenant_id=? AND id=? AND created_at=? AND audited_at IS NULL`,
			out.Responded, out.Recipients, nullableTime(out.FinishedAt), out.AuditedAt, out.AuditedAt, actor(ctx),
			out.TenantID, out.ID, out.CreatedAt)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return biz.ErrConflict
		}
		return r.events.broadcastAudit(ctx, tx, &out)
	})
	return out, err
}
