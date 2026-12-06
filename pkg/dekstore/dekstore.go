// Package dekstore 是 crypto.DEKStore 的 PostgreSQL 实现（L-13）与 tenant_data_key 表的 goose Go 迁移，
// 供需要信封加密的服务（iam、product 等）在自己的库中保存被 KEK 包装的租户数据密钥（SEC-21）。
//
// Store 必须使用独立的连接池（不与业务共用 *db.DB）：每个方法自开 WithTenant 短事务，pkg/db 只会让它加入同一个
// *db.DB 的外层事务，独立连接池保证它绝不加入业务事务，业务事务回滚不会让 Envelope 缓存一个已被回滚的 DEK。
// ListStale（KEK 轮换后的重新包装）是唯一的平台任务，使用以 <svc>_platform 账号连接、AllowPlatform 的连接池。
package dekstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// Table 是保存 wrapped DEK 的表名。
const Table = "tenant_data_key"

// constraintVersion 是 (tenant_id, version) 的唯一约束。
const constraintVersion = "uk_tenant_data_key_tenant_id_version"

// MaxListLimit 是 ListStale 单次返回的上限；limit ≤ 0 或超过它时取该值。
const MaxListLimit = 10000

// ErrNoPlatformPool 表示未配置平台连接池却调用了跨租户的平台任务（ListStale）。
var ErrNoPlatformPool = errors.New("dekstore: 未配置平台连接池，不能执行跨租户的 DEK 维护")

// columns 是读取 DEK 时的列（PG-31：不使用 SELECT *）。
var columns = []string{"tenant_id", "version", "wrapped", "kek_version", "created_at"}

// model 是 tenant_data_key 的 GORM 模型。
type model struct {
	ID         uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID   uuid.UUID `gorm:"column:tenant_id"`
	Version    int32     `gorm:"column:version"`
	Wrapped    []byte    `gorm:"column:wrapped"`
	KEKVersion int32     `gorm:"column:kek_version"`
	CreatedAt  time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt  time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy  string    `gorm:"column:created_by"`
	UpdatedBy  string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (model) TableName() string { return Table }

// Store 实现 crypto.DEKStore，可并发使用。
type Store struct {
	pool     *db.DB
	platform *db.DB // 可为 nil
	clock    clock.Clock
	ids      idgen.Generator
	actor    string
}

var _ crypto.DEKStore = (*Store)(nil)

// New 创建 Store：service 为服务名（写入者记为 system:<service>）；pool 为独立的租户连接池（<svc>_app 账号）；
// platform 为 <svc>_platform 账号且 AllowPlatform 的连接池，只用于 ListStale，未配置时传 nil。
func New(service string, pool, platform *db.DB, clk clock.Clock, ids idgen.Generator) (*Store, error) {
	if service == "" || pool == nil || clk == nil || ids == nil {
		return nil, errors.New("dekstore: 服务名、连接池、时钟与 ID 生成器不能为空")
	}
	return &Store{pool: pool, platform: platform, clock: clk, ids: ids, actor: "system:" + service}, nil
}

// inTenant 在独立连接池上开启租户短事务。
func (s *Store) inTenant(ctx context.Context, tenantID string, fn func(ctx context.Context) error) error {
	return s.pool.InTx(db.WithTenant(ctx, tenantID), fn)
}

// Current 实现 crypto.DEKStore。
func (s *Store) Current(ctx context.Context, tenantID string) (*crypto.WrappedDEK, error) {
	tid, err := parseTenant(tenantID)
	if err != nil {
		return nil, err
	}
	var out *crypto.WrappedDEK
	err = s.inTenant(ctx, tenantID, func(ctx context.Context) error {
		var row model
		err := s.pool.Conn(ctx).Select(columns).Where("tenant_id = ?", tid).Order("version DESC").Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return crypto.ErrDEKNotFound
		}
		if err != nil {
			return wrap("读取当前 DEK", err)
		}
		out = wrapped(&row)
		return nil
	})
	return out, err
}

// Get 实现 crypto.DEKStore。
func (s *Store) Get(ctx context.Context, tenantID string, version uint32) (*crypto.WrappedDEK, error) {
	tid, err := parseTenant(tenantID)
	if err != nil {
		return nil, err
	}
	ver, err := toInt32("version", version)
	if err != nil {
		return nil, err
	}
	var out *crypto.WrappedDEK
	err = s.inTenant(ctx, tenantID, func(ctx context.Context) error {
		var row model
		err := s.pool.Conn(ctx).Select(columns).Where("tenant_id = ? AND version = ?", tid, ver).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return crypto.ErrDEKNotFound
		}
		if err != nil {
			return wrap("读取 DEK", err)
		}
		out = wrapped(&row)
		return nil
	})
	return out, err
}

// Create 实现 crypto.DEKStore。
func (s *Store) Create(ctx context.Context, dek *crypto.WrappedDEK) error {
	tid, err := parseTenant(dek.TenantID)
	if err != nil {
		return err
	}
	ver, err := toInt32("version", dek.Version)
	if err != nil {
		return err
	}
	kek, err := toInt32("kek_version", dek.KEKVersion)
	if err != nil {
		return err
	}
	return s.inTenant(ctx, dek.TenantID, func(ctx context.Context) error {
		now := s.clock.Now().UTC()
		err := s.pool.Conn(ctx).Select("id", "tenant_id", "version", "wrapped", "kek_version", "created_at",
			"updated_at", "created_by", "updated_by").
			Create(&model{
				ID: s.ids.New(), TenantID: tid, Version: ver, Wrapped: dek.Wrapped,
				KEKVersion: kek, CreatedAt: now, UpdatedAt: now,
				CreatedBy: s.actor, UpdatedBy: s.actor,
			}).Error
		if db.IsUniqueViolation(err, constraintVersion) {
			return crypto.ErrDEKExists
		}
		return wrap("创建 DEK", err)
	})
}

// UpdateWrapped 实现 crypto.DEKStore（KEK 轮换后在租户短事务内逐条更新）。
func (s *Store) UpdateWrapped(ctx context.Context, tenantID string, version uint32, wrappedDEK []byte,
	kekVersion uint32,
) error {
	tid, err := parseTenant(tenantID)
	if err != nil {
		return err
	}
	ver, err := toInt32("version", version)
	if err != nil {
		return err
	}
	kek, err := toInt32("kek_version", kekVersion)
	if err != nil {
		return err
	}
	return s.inTenant(ctx, tenantID, func(ctx context.Context) error {
		res := s.pool.Conn(ctx).Model(&model{}).
			Where("tenant_id = ? AND version = ?", tid, ver).
			Updates(map[string]any{
				"wrapped": wrappedDEK, "kek_version": kek, "updated_at": s.clock.Now().UTC(),
				"updated_by": s.actor,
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

// ListStale 实现 crypto.DEKStore（平台任务：平台连接池 + AsPlatform 只读事务），按租户与版本排序；
// limit ≤ 0 或超过 MaxListLimit 时取 MaxListLimit。未配置平台连接池时返回 ErrNoPlatformPool。
func (s *Store) ListStale(ctx context.Context, kekVersion uint32, limit int) ([]*crypto.WrappedDEK, error) {
	if s.platform == nil {
		return nil, ErrNoPlatformPool
	}
	kek, err := toInt32("kek_version", kekVersion)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > MaxListLimit {
		limit = MaxListLimit
	}
	var out []*crypto.WrappedDEK
	err = s.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		var rows []model
		err := s.platform.Conn(ctx).Select(columns).Where("kek_version < ?", kek).
			Order("tenant_id, version").Limit(limit).Find(&rows).Error
		if err != nil {
			return wrap("列出待重新包装的 DEK", err)
		}
		out = make([]*crypto.WrappedDEK, 0, len(rows))
		for i := range rows {
			out = append(out, wrapped(&rows[i]))
		}
		return nil
	}, db.ReadOnly())
	return out, err
}

func parseTenant(tenantID string) (uuid.UUID, error) {
	tid, err := uuid.Parse(tenantID)
	if err != nil {
		return uuid.Nil, fmt.Errorf("dekstore: 租户 ID: %w", err)
	}
	return tid, nil
}

// wrap 包装驱动错误：映射为 errorx 后加上操作说明。
func wrap(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("dekstore: %s: %w", op, db.MapError(err))
}

func wrapped(row *model) *crypto.WrappedDEK {
	return &crypto.WrappedDEK{
		TenantID: row.TenantID.String(), Version: toUint32(row.Version), Wrapped: row.Wrapped,
		KEKVersion: toUint32(row.KEKVersion), CreatedAt: row.CreatedAt.UTC(),
	}
}

// toInt32 把版本号转换为列类型 integer；超出范围时返回错误（不截断，避免读写到别的版本）。
func toInt32(field string, v uint32) (int32, error) {
	if v > math.MaxInt32 {
		return 0, fmt.Errorf("dekstore: %s %d 超出 integer 范围", field, v)
	}
	return int32(v), nil
}

// toUint32 把库中的非负 integer 转换为 uint32，负数取 0（CHECK 约束保证不会出现）。
func toUint32(v int32) uint32 {
	if v < 0 {
		return 0
	}
	return uint32(v)
}
