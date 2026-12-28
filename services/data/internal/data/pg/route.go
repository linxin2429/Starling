// Package pg 实现 data 的事务、路由与结构管理端口。
package pg

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

// Routes 在平台级表维护档位记录，业务账号没有跨租户 RLS 豁免。
type Routes struct {
	DB    *db.DB
	Audit *audit.Recorder
}

type tenantRow struct {
	ID                                    uuid.UUID
	StorageTier                           string
	Periods                               []byte
	AggregateVersion                      int64
	RouteRevision                         int64
	RawPrunedThrough, MirrorPrunedThrough time.Time
}

func (row tenantRow) storage() (route.Storage, error) {
	var periods []route.Period
	if err := json.Unmarshal(row.Periods, &periods); err != nil {
		return route.Storage{}, fmt.Errorf("解析历史档位: %w", err)
	}
	return route.Storage{
		State:   route.State{TenantID: row.ID, Tier: row.StorageTier, Version: row.AggregateVersion},
		Periods: periods, Revision: row.RouteRevision,
		RawPrunedThrough: row.RawPrunedThrough, MirrorPrunedThrough: row.MirrorPrunedThrough,
	}, nil
}

const listRoutes = `SELECT id, storage_tier, periods, aggregate_version,
 route_revision,raw_pruned_through,mirror_pruned_through FROM tenant_storage`

// List 仅列出平台路由数据，无需平台账号。
func (s Routes) List(ctx context.Context) ([]route.Storage, error) {
	var rows []tenantRow
	err := s.DB.InTx(ctx, func(ctx context.Context) error {
		return s.DB.Conn(ctx).Raw(listRoutes).Scan(&rows).Error
	}, db.TenantOptional(), db.ReadOnly())
	if err != nil {
		return nil, fmt.Errorf("读取 tenant_storage: %w", err)
	}
	result := make([]route.Storage, 0, len(rows))
	for i := range rows {
		r, err := rows[i].storage()
		if err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, nil
}

const insertRoute = `INSERT INTO tenant_storage(id,storage_tier,periods,aggregate_version)
 VALUES (?, ?, ?::jsonb, ?) ON CONFLICT (id) DO NOTHING`

// Apply 先竞争首次写入；若记录已存在，在行锁下重新计算换档，保证版本与审计只推进一次。
func (s Routes) Apply(ctx context.Context, state route.State, catalog route.Catalog,
	now time.Time, delay time.Duration,
) (route.Storage, error) {
	initial, _ := (route.Storage{}).Next(state, catalog, now, delay)
	if err := initial.Validate(catalog); err != nil {
		return route.Storage{}, err
	}
	raw, err := json.Marshal(initial.Periods)
	if err != nil {
		return route.Storage{}, fmt.Errorf("编码初始档位: %w", err)
	}
	var result route.Storage
	err = s.DB.InTx(db.WithTenant(ctx, state.TenantID.String()), func(ctx context.Context) error {
		tx := s.DB.Conn(ctx)
		insert := tx.Exec(insertRoute, state.TenantID, state.Tier, string(raw), state.Version)
		if insert.Error != nil {
			return insert.Error
		}
		if insert.RowsAffected == 1 {
			result = initial
			return nil
		}
		var row tenantRow
		if err := tx.Raw(listRoutes+" WHERE id = ? FOR UPDATE", state.TenantID).Scan(&row).Error; err != nil {
			return err
		}
		old, err := row.storage()
		if err != nil {
			return err
		}
		if err := old.Validate(catalog); err != nil {
			return err
		}
		next, changed := old.Next(state, catalog, now, delay)
		result = next
		if !changed {
			return nil
		}
		if err := s.update(ctx, tx, old, next); err != nil {
			return err
		}
		return retainBounds(tx, &next, catalog, now)
	})
	if err != nil {
		return route.Storage{}, fmt.Errorf("更新 tenant_storage: %w", err)
	}
	return result, nil
}

func (s Routes) update(ctx context.Context, tx *gorm.DB, old, next route.Storage) error {
	raw, err := json.Marshal(next.Periods)
	if err != nil {
		return fmt.Errorf("编码历史档位: %w", err)
	}
	const stmt = `UPDATE tenant_storage SET storage_tier=?, periods=?::jsonb, aggregate_version=?,
 route_revision=?,raw_pruned_through=?,mirror_pruned_through=?, updated_at=now()
 WHERE id=? AND aggregate_version=? AND route_revision=?`
	result := tx.Exec(stmt, next.Tier, string(raw), next.Version, next.Revision,
		next.RawPrunedThrough, next.MirrorPrunedThrough, next.TenantID, old.Version, old.Revision)
	if result.Error != nil || old.Tier == next.Tier {
		return result.Error
	}
	return s.Audit.Record(ctx, tx, audit.Entry{
		Entity: "tenant_storage", Action: "changed", TenantID: next.TenantID.String(),
		ResourceType: "data.iot/TenantStorage", ResourceName: "tenantStorage/" + next.TenantID.String(),
		Old: summary(old), New: summary(next), Actor: new(audit.SystemActor("data")),
	})
}

func summary(r route.Storage) *datav1.TenantStorageAuditSummary {
	last := r.Periods[len(r.Periods)-1]
	out := &datav1.TenantStorageAuditSummary{Database: last.Database, AggregateVersion: r.Version}
	if last.StartTime != nil {
		out.EffectiveTime = timestamppb.New(*last.StartTime)
	}
	return out
}
