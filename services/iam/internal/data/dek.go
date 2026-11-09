package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// constraintDEKVersion 是 tenant_data_key 的版本唯一约束。
const constraintDEKVersion = "uk_tenant_data_key_tenant_id_version"

// dekColumns 是读取 DEK 时的列。
var dekColumns = []string{"tenant_id", "version", "wrapped", "kek_version", "created_at"}

// dekActor 是 DEK 写入的操作者（系统行为）。
const dekActor = "system:iam"

// DEKStore 实现 crypto.DEKStore（L-13，设计第 8.3 节）：使用独立的 db_dek 连接池，每个方法自开 WithTenant 短事务，
// 绝不加入业务事务（pkg/db 只加入同一个 *db.DB 的外层事务）。业务事务回滚不会让 Envelope 缓存一个已被回滚的 DEK。
// ListStale 是唯一的平台任务（iam dek rewrap），只在配置了平台连接池时可用。
type DEKStore struct {
	pool     *db.DB
	platform *db.DB // 可为 nil
	clock    clock.Clock
	ids      biz.IDGenerator
}

var _ crypto.DEKStore = (*DEKStore)(nil)

// NewDEKStore 创建 DEKStore；platform 为 iam_platform 的连接池（AllowPlatform），未配置时为 nil。
func NewDEKStore(pool, platform *db.DB, clk clock.Clock, ids biz.IDGenerator) *DEKStore {
	return &DEKStore{pool: pool, platform: platform, clock: clk, ids: ids}
}

// inTenant 在 db_dek 池上开启租户短事务。
func (s *DEKStore) inTenant(ctx context.Context, tenantID string, fn func(ctx context.Context) error) error {
	return s.pool.InTx(db.WithTenant(ctx, tenantID), fn)
}

// Current 实现 crypto.DEKStore。
func (s *DEKStore) Current(ctx context.Context, tenantID string) (*crypto.WrappedDEK, error) {
	tid, err := uuid.Parse(tenantID)
	if err != nil {
		return nil, fmt.Errorf("DEK 租户 ID: %w", err)
	}
	var out *crypto.WrappedDEK
	err = s.inTenant(ctx, tenantID, func(ctx context.Context) error {
		var row tenantDataKeyModel
		err := s.pool.Conn(ctx).Select(dekColumns).Where("tenant_id = ?", tid).Order("version DESC").Take(&row).Error
		if isNotFound(err) {
			return crypto.ErrDEKNotFound
		}
		if err != nil {
			return wrap("读取当前 DEK", err)
		}
		out = wrappedDEK(&row)
		return nil
	})
	return out, err
}

// Get 实现 crypto.DEKStore。
func (s *DEKStore) Get(ctx context.Context, tenantID string, version uint32) (*crypto.WrappedDEK, error) {
	tid, err := uuid.Parse(tenantID)
	if err != nil {
		return nil, fmt.Errorf("DEK 租户 ID: %w", err)
	}
	var out *crypto.WrappedDEK
	err = s.inTenant(ctx, tenantID, func(ctx context.Context) error {
		var row tenantDataKeyModel
		err := s.pool.Conn(ctx).Select(dekColumns).Where("tenant_id = ? AND version = ?", tid, toInt32(int(version))).
			Take(&row).Error
		if isNotFound(err) {
			return crypto.ErrDEKNotFound
		}
		if err != nil {
			return wrap("读取 DEK", err)
		}
		out = wrappedDEK(&row)
		return nil
	})
	return out, err
}

// Create 实现 crypto.DEKStore。
func (s *DEKStore) Create(ctx context.Context, dek *crypto.WrappedDEK) error {
	tid, err := uuid.Parse(dek.TenantID)
	if err != nil {
		return fmt.Errorf("DEK 租户 ID: %w", err)
	}
	return s.inTenant(ctx, dek.TenantID, func(ctx context.Context) error {
		now := s.clock.Now().UTC()
		err := s.pool.Conn(ctx).Select("id", "tenant_id", "version", "wrapped", "kek_version", "created_at",
			"updated_at", "created_by", "updated_by").
			Create(&tenantDataKeyModel{
				ID: s.ids.New(), TenantID: tid, Version: toInt32(int(dek.Version)), Wrapped: dek.Wrapped,
				KEKVersion: toInt32(int(dek.KEKVersion)), CreatedAt: now, UpdatedAt: now,
				CreatedBy: dekActor, UpdatedBy: dekActor,
			}).Error
		if db.IsUniqueViolation(err, constraintDEKVersion) {
			return crypto.ErrDEKExists
		}
		return wrap("创建 DEK", err)
	})
}

// UpdateWrapped 实现 crypto.DEKStore。
func (s *DEKStore) UpdateWrapped(ctx context.Context, tenantID string, version uint32, wrapped []byte,
	kekVersion uint32,
) error {
	tid, err := uuid.Parse(tenantID)
	if err != nil {
		return fmt.Errorf("DEK 租户 ID: %w", err)
	}
	return s.inTenant(ctx, tenantID, func(ctx context.Context) error {
		res := s.pool.Conn(ctx).Model(&tenantDataKeyModel{}).
			Where("tenant_id = ? AND version = ?", tid, toInt32(int(version))).
			Updates(map[string]any{
				"wrapped": wrapped, "kek_version": toInt32(int(kekVersion)), "updated_at": s.clock.Now().UTC(),
				"updated_by": dekActor,
			})
		if res.Error != nil {
			return wrap("更新 DEK", res.Error)
		}
		if res.RowsAffected == 0 {
			return crypto.ErrDEKNotFound
		}
		return nil
	})
}

// errNoPlatformPool 表示未配置平台连接池却调用了平台任务。
var errNoPlatformPool = errors.New("iam: 未配置 db_platform，不能执行跨租户的 DEK 维护")

// ListStale 实现 crypto.DEKStore（平台任务：iam_platform + AsPlatform）。
func (s *DEKStore) ListStale(ctx context.Context, kekVersion uint32, limit int) ([]*crypto.WrappedDEK, error) {
	if s.platform == nil {
		return nil, errNoPlatformPool
	}
	var out []*crypto.WrappedDEK
	err := s.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		var rows []tenantDataKeyModel
		err := s.platform.Conn(ctx).Select(dekColumns).Where("kek_version < ?", toInt32(int(kekVersion))).
			Order("tenant_id, version").Limit(min(limit, maxListLimit)).Find(&rows).Error
		if err != nil {
			return wrap("列出待重新包装的 DEK", err)
		}
		for i := range rows {
			out = append(out, wrappedDEK(&rows[i]))
		}
		return nil
	}, db.ReadOnly())
	return out, err
}

func wrappedDEK(row *tenantDataKeyModel) *crypto.WrappedDEK {
	return &crypto.WrappedDEK{
		TenantID: row.TenantID.String(), Version: toUint32(row.Version), Wrapped: row.Wrapped,
		KEKVersion: toUint32(row.KEKVersion), CreatedAt: row.CreatedAt,
	}
}
