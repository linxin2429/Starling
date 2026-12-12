package data

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// constraintAccessKeyID 是 AK 的全平台唯一约束。
const constraintAccessKeyID = "uk_app_access_key_access_key_id"

// accessKeySecretColumns 是含密文的列（写入与 GetAccessKeyByAKID）。
var accessKeySecretColumns = append(slices.Clone(accessKeyColumns), "secret_cipher")

// deleteExpiredAccessKeysSQL 删除过期时间早于 before 的至多 limit 个密钥：子查询以 FOR UPDATE SKIP LOCKED 选取，
// 跳过其他事务正锁定的行（不等待，避免与强制 DeleteApp 按另一种顺序锁同一批行而死锁），外层只删除本事务已锁定的行。
const deleteExpiredAccessKeysSQL = `DELETE FROM app_access_key WHERE id IN (
SELECT id FROM app_access_key WHERE tenant_id = ? AND expire_at < ?
ORDER BY expire_at, id LIMIT ? FOR UPDATE SKIP LOCKED)`

// AccessKeyRepo 实现 biz.AccessKeyRepo。全部方法只在 Transactor 的事务内工作。
type AccessKeyRepo struct{ d *Data }

var _ biz.AccessKeyRepo = (*AccessKeyRepo)(nil)

// NewAccessKeyRepo 创建访问密钥仓储。
func NewAccessKeyRepo(d *Data) *AccessKeyRepo { return &AccessKeyRepo{d: d} }

// GetAccessKey 实现 biz.AccessKeyRepo。
func (r *AccessKeyRepo) GetAccessKey(ctx context.Context, tenantID, appID, id uuid.UUID, lock biz.LockMode,
) (*biz.AccessKey, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	q, err := withLock(tx.Select(accessKeyColumns).
		Where("tenant_id = ? AND app_id = ? AND id = ?", tenantID, appID, id), lock)
	if err != nil {
		return nil, err
	}
	var row accessKeyModel
	err = q.Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrAccessKeyNotFound
	}
	if err != nil {
		return nil, wrap("读取访问密钥", err)
	}
	return accessKeyFromModel(&row), nil
}

// GetAccessKeyByAKID 实现 biz.AccessKeyRepo。
func (r *AccessKeyRepo) GetAccessKeyByAKID(ctx context.Context, tenantID uuid.UUID, accessKeyID string,
) (*biz.AccessKey, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var row accessKeyModel
	err = tx.Select(accessKeySecretColumns).Where("tenant_id = ? AND access_key_id = ?", tenantID, accessKeyID).
		Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrAccessKeyNotFound
	}
	if err != nil {
		return nil, wrap("按 AK 读取访问密钥", err)
	}
	return accessKeyFromModel(&row), nil
}

// ListAccessKeys 实现 biz.AccessKeyRepo。
func (r *AccessKeyRepo) ListAccessKeys(ctx context.Context, tenantID, appID uuid.UUID, page listing.Page,
) ([]*biz.AccessKey, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []accessKeyModel
	q := tx.Select(accessKeyColumns).Where("tenant_id = ? AND app_id = ?", tenantID, appID).
		Order("created_at DESC").Order("id DESC")
	if err := db.ApplyPage(q, page).Find(&rows).Error; err != nil {
		return nil, wrap("列出访问密钥", err)
	}
	return accessKeysFromModels(rows), nil
}

// AccessKeyIDsOfApp 实现 biz.AccessKeyRepo。
func (r *AccessKeyRepo) AccessKeyIDsOfApp(ctx context.Context, tenantID, appID uuid.UUID) ([]string, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var out []string
	err = tx.Model(&accessKeyModel{}).Where("tenant_id = ? AND app_id = ?", tenantID, appID).
		Order("access_key_id").Pluck("access_key_id", &out).Error
	if err != nil {
		return nil, wrap("读取应用的 AK", err)
	}
	if out == nil {
		out = []string{}
	}
	return out, nil
}

// CountValidAccessKeys 实现 biz.AccessKeyRepo。
func (r *AccessKeyRepo) CountValidAccessKeys(ctx context.Context, tenantID, appID uuid.UUID, now time.Time,
) (int, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	var n int64
	err = tx.Model(&accessKeyModel{}).
		Where("tenant_id = ? AND app_id = ? AND (expire_at IS NULL OR expire_at > ?)", tenantID, appID, now).
		Count(&n).Error
	if err != nil {
		return 0, wrap("统计有效访问密钥", err)
	}
	return int(n), nil
}

// InsertAccessKey 实现 biz.AccessKeyRepo。AK 全平台唯一冲突（128 位随机数，概率可忽略）按内部错误返回，不重试。
func (r *AccessKeyRepo) InsertAccessKey(ctx context.Context, k *biz.AccessKey) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	row := accessKeyModel{
		ID: k.ID, TenantID: k.TenantID, AppID: k.AppID, AccessKeyID: k.AccessKeyID, SecretCipher: k.SecretCipher,
		KeyVersion: toInt32(int(k.KeyVersion)), ExpireAt: k.ExpireAt, CreatedAt: k.CreatedAt, UpdatedAt: k.UpdatedAt,
		CreatedBy: k.CreatedBy, UpdatedBy: k.UpdatedBy,
	}
	err = tx.Select(accessKeySecretColumns).Create(&row).Error
	if db.IsUniqueViolation(err, constraintAccessKeyID) {
		return fmt.Errorf("创建访问密钥: %w", errorx.Internal(errorx.ReasonInternal, "访问密钥 AK 冲突").WithCause(err))
	}
	return wrap("创建访问密钥", err)
}

// SetAccessKeyExpiry 实现 biz.AccessKeyRepo。
func (r *AccessKeyRepo) SetAccessKeyExpiry(ctx context.Context, tenantID, id uuid.UUID, at time.Time,
) (*biz.AccessKey, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var row accessKeyModel
	res := tx.Model(&row).Clauses(returning(accessKeyColumns...)).Where("tenant_id = ? AND id = ?", tenantID, id).
		Updates(map[string]any{"expire_at": at.UTC(), "updated_at": r.d.now(), "updated_by": biz.CreatedBy(ctx)})
	if res.Error != nil {
		return nil, wrap("设置访问密钥过期时间", res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, biz.ErrAccessKeyNotFound
	}
	return accessKeyFromModel(&row), nil
}

// DeleteAccessKey 实现 biz.AccessKeyRepo。
func (r *AccessKeyRepo) DeleteAccessKey(ctx context.Context, tenantID, appID, id uuid.UUID,
) (*biz.AccessKey, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []accessKeyModel
	err = tx.Clauses(returning(accessKeyColumns...)).
		Where("tenant_id = ? AND app_id = ? AND id = ?", tenantID, appID, id).Delete(&rows).Error
	if err != nil {
		return nil, wrap("删除访问密钥", err)
	}
	if len(rows) == 0 {
		return nil, biz.ErrAccessKeyNotFound
	}
	return accessKeyFromModel(&rows[0]), nil
}

// DeleteAppAccessKeys 实现 biz.AccessKeyRepo。
func (r *AccessKeyRepo) DeleteAppAccessKeys(ctx context.Context, tenantID, appID uuid.UUID,
) ([]*biz.AccessKey, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []accessKeyModel
	err = tx.Clauses(returning(accessKeyColumns...)).Where("tenant_id = ? AND app_id = ?", tenantID, appID).
		Delete(&rows).Error
	if err != nil {
		return nil, wrap("删除应用的访问密钥", err)
	}
	// RETURNING 的顺序不确定，按 ID 升序返回。
	slices.SortFunc(rows, func(a, b accessKeyModel) int { return bytes.Compare(a.ID[:], b.ID[:]) })
	return accessKeysFromModels(rows), nil
}

// DeleteExpiredAccessKeys 实现 biz.AccessKeyRepo。
func (r *AccessKeyRepo) DeleteExpiredAccessKeys(ctx context.Context, tenantID uuid.UUID, before time.Time,
	limit int,
) (int, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	res := tx.Exec(deleteExpiredAccessKeysSQL, tenantID, before.UTC(), limit)
	if res.Error != nil {
		return 0, wrap("清理过期访问密钥", res.Error)
	}
	return int(res.RowsAffected), nil
}

// accessKeyFromModel 把模型转换为领域密钥（未读取密文时 SecretCipher 为 nil）。
func accessKeyFromModel(row *accessKeyModel) *biz.AccessKey {
	return &biz.AccessKey{
		ID: row.ID, TenantID: row.TenantID, AppID: row.AppID, AccessKeyID: row.AccessKeyID,
		SecretCipher: row.SecretCipher, KeyVersion: toUint32(row.KeyVersion), ExpireAt: row.ExpireAt,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt, CreatedBy: row.CreatedBy, UpdatedBy: row.UpdatedBy,
	}
}

func accessKeysFromModels(rows []accessKeyModel) []*biz.AccessKey {
	out := make([]*biz.AccessKey, len(rows))
	for i := range rows {
		out[i] = accessKeyFromModel(&rows[i])
	}
	return out
}
