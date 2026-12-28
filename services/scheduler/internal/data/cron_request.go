package data

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

const claimSQL = `INSERT INTO cron_request AS r
  (id, tenant_id, owner, shard, method, request_id, digest, response, expires_at,
   created_at, updated_at, created_by, updated_by)
  VALUES (?, ?, ?, ?, ?, ?, ?, ''::bytea, ?, ?, ?, ?, ?)
  ON CONFLICT (tenant_id, method, request_id) DO UPDATE SET
    id = EXCLUDED.id, owner = EXCLUDED.owner, shard = EXCLUDED.shard,
    digest = EXCLUDED.digest, response = ''::bytea, expires_at = EXCLUDED.expires_at,
    created_at = EXCLUDED.created_at, updated_at = EXCLUDED.updated_at,
    created_by = EXCLUDED.created_by, updated_by = EXCLUDED.updated_by
  WHERE r.expires_at <= EXCLUDED.created_at`

// ClaimRequest 先以唯一键保留事务内占位。锁等待超时独立报告冲突，失败事务不留下占位。
func (s *Store) ClaimRequest(ctx context.Context, k biz.RequestKey, now time.Time) (*biz.CronResult, error) {
	tx, err := s.tenantTx(ctx, k.TenantID)
	if err != nil {
		return nil, err
	}
	if err := tx.Exec("SET LOCAL lock_timeout = '100ms'").Error; err != nil {
		return nil, db.MapError(err)
	}
	actor := "system:" + k.Owner
	r := tx.Exec(claimSQL, idgen.NewV7At(now), k.TenantID, k.Owner, k.Shard(), k.Method, k.RequestID, k.Digest[:],
		now.Add(biz.Retention), now, now, actor, actor)
	if r.Error != nil {
		if db.SQLState(r.Error) == db.SQLStateLockNotAvailable {
			return nil, errorx.Aborted(errorx.ReasonConflict, "同一请求仍在处理")
		}
		return nil, db.MapError(r.Error)
	}
	if err := tx.Exec("SET LOCAL lock_timeout = DEFAULT").Error; err != nil {
		return nil, db.MapError(err)
	}
	if r.RowsAffected == 1 {
		return nil, nil
	}
	return replay(tx, k)
}

func replay(tx *gorm.DB, k biz.RequestKey) (*biz.CronResult, error) {
	var row struct {
		Owner            string
		Digest, Response []byte
	}
	r := tx.Raw(`SELECT owner, digest, response FROM cron_request
		WHERE tenant_id = ? AND method = ? AND request_id = ?`, k.TenantID, k.Method, k.RequestID).Scan(&row)
	if r.Error != nil {
		return nil, db.MapError(r.Error)
	}
	if r.RowsAffected != 1 || len(row.Response) == 0 {
		return nil, errorx.Aborted(errorx.ReasonConflict, "未取得首次已提交响应")
	}
	if row.Owner != k.Owner || !bytes.Equal(row.Digest, k.Digest[:]) {
		return nil, errorx.InvalidField("request_id", "请求身份或内容不一致")
	}
	var result biz.CronResult
	if err := json.Unmarshal(row.Response, &result); err != nil {
		return nil, fmt.Errorf("scheduler: 解析幂等结果: %w", err)
	}
	return &result, nil
}

// FinishRequest 同步保存首次响应。更新不匹配时撤销业务变更，不能只提交部分事实。
func (s *Store) FinishRequest(ctx context.Context, k biz.RequestKey, result biz.CronResult, now time.Time) error {
	tx, err := s.tenantTx(ctx, k.TenantID)
	if err != nil {
		return err
	}
	response, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("scheduler: 编码幂等响应: %w", err)
	}
	r := tx.Exec(`UPDATE cron_request SET response = ?, updated_at = ?, updated_by = ?, expires_at = ?
		WHERE tenant_id = ? AND method = ? AND request_id = ? AND owner = ? AND digest = ? AND response = ''::bytea`,
		response, now, "system:"+k.Owner, now.Add(biz.Retention), k.TenantID,
		k.Method, k.RequestID, k.Owner, k.Digest[:])
	return affected(r, 1)
}
