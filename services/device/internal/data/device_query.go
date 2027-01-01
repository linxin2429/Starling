package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 设备的范围查询（设计 D15、第 5.5.5、8.6 节）：条件 = 租户 AND 未删除 AND 数据范围 AND DSL（DSL 不能放宽范围），默认按
// (created_at, id) 降序键集分页；计数以子查询 LIMIT 截断。语句经 pgx 的 describe-exec 模式执行：每次以实际取值规划（不使用
// 缓存语句的通用计划），使范围比较（device_name 前缀的 ~>=~ / ~<~）、半连接与分组子查询按实际取值规划，与 EXPLAIN 一致；
// 片段中的 jsonb 运算符 ? 不经 GORM 占位符改写。tags 条件不走索引，在租户内过滤（ADR-0038）。

// DeviceQueryRepo 实现 biz.DeviceQueryRepo。
type DeviceQueryRepo struct{ d *Data }

var _ biz.DeviceQueryRepo = (*DeviceQueryRepo)(nil)

// NewDeviceQueryRepo 创建范围查询仓储；d 须与调用方所用 Transactor 绑定同一个连接池（北向列表为查询池）。
func NewDeviceQueryRepo(d *Data) *DeviceQueryRepo { return &DeviceQueryRepo{d: d} }

// deviceWhere 返回范围查询的 WHERE 条件（不含 WHERE 关键字）与参数。
func deviceWhere(tenantID uuid.UUID, filter *biz.DeviceFilter, scope authz.ScopeFilter) (string, []any, error) {
	sc, err := scopeCondition(scope)
	if err != nil {
		return "", nil, err
	}
	fc, err := compileFilter(filter)
	if err != nil {
		return "", nil, err
	}
	where := "d.tenant_id = ? AND d.deleted_at IS NULL AND (" + sc.SQL + ") AND (" + fc.SQL + ")"
	return where, append(append([]any{tenantID}, sc.Args...), fc.Args...), nil
}

// listSQL 返回列表查询的 SQL（? 占位符）与参数。
func listSQL(tenantID uuid.UUID, q biz.DeviceQuery) (string, []any, error) {
	where, args, err := deviceWhere(tenantID, q.Filter, q.Scope)
	if err != nil {
		return "", nil, err
	}
	cmp, dir := "<", "DESC"
	if q.Ascending {
		cmp, dir = ">", "ASC"
	}
	if q.After != nil {
		where += " AND (d.created_at, d.id) " + cmp + " (?, ?)"
		args = append(args, q.After.CreatedAt.UTC(), q.After.ID)
	}
	query := "SELECT " + deviceSelectColumns + deviceFrom + " WHERE " + where +
		" ORDER BY d.created_at " + dir + ", d.id " + dir + " OFFSET ? LIMIT ?"
	return query, append(args, q.Offset, q.Limit), nil
}

// countSQL 返回截断计数的 SQL 与参数：最多数到 limit + 1。
func countSQL(tenantID uuid.UUID, filter *biz.DeviceFilter, scope authz.ScopeFilter, limit int,
) (string, []any, error) {
	where, args, err := deviceWhere(tenantID, filter, scope)
	if err != nil {
		return "", nil, err
	}
	return "SELECT count(*) FROM (SELECT 1 FROM device d WHERE " + where + " LIMIT ?) t", append(args, limit+1), nil
}

// ListDevices 实现 biz.DeviceQueryRepo。
func (r *DeviceQueryRepo) ListDevices(ctx context.Context, tenantID uuid.UUID, q biz.DeviceQuery,
) ([]*biz.Device, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	query, args, err := listSQL(tenantID, q)
	if err != nil {
		return nil, err
	}
	return queryDevicePage(ctx, tx, query, args, q.Limit, "列出设备", true)
}

// queryDevicePage 供北向列表与任务导出共用。按 deviceSelectColumns 的固定顺序扫描，避免大批量导出时
// 对每一行重复执行 GORM 列名匹配与反射映射。设备读取仍在调用方的租户事务内完成。
func queryDevicePage(ctx context.Context, tx *gorm.DB, query string, args []any, limit int32, operation string,
	withGateway bool,
) ([]*biz.Device, error) {
	rows, err := nativeQuery(ctx, tx, query, args)
	if err != nil {
		return nil, wrap(operation, err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]*biz.Device, 0, limit)
	for rows.Next() {
		var row deviceRow
		m := &row.Device
		values := [...]any{
			&m.ID, &m.TenantID, &m.ProductID, &m.ProductKey, &m.Name, &m.DisplayName, &m.Enabled, &m.ActivateTime,
			&m.CredentialRevision, &m.Tags, &m.OrgID, &m.Longitude, &m.Latitude, &m.Altitude, &m.CoordinateSystem,
			&m.Revision, &m.CreatedAt, &m.UpdatedAt, &m.CreatedBy, &m.UpdatedBy,
			&row.ConnState, &row.ConnChangeTime, &row.ConnReason, &row.ConnProtocol, &row.ConnEpoch,
			&m.GatewayID, &m.GatewayChangedAt, &row.GatewayOrg, &row.GatewayCreator,
		}
		targets := values[:]
		if !withGateway {
			targets = targets[:len(targets)-4]
		}
		if err := rows.Scan(targets...); err != nil {
			return nil, wrap(operation, err)
		}
		dv, err := deviceFromRow(&row)
		if err != nil {
			return nil, err
		}
		out = append(out, dv)
	}
	if err := rows.Err(); err != nil {
		return nil, wrap(operation, err)
	}
	return out, nil
}

// CountDevices 实现 biz.DeviceQueryRepo。
func (r *DeviceQueryRepo) CountDevices(ctx context.Context, tenantID uuid.UUID, filter *biz.DeviceFilter,
	scope authz.ScopeFilter, limit int,
) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	query, args, err := countSQL(tenantID, filter, scope, limit)
	if err != nil {
		return 0, err
	}
	rows, err := nativeQuery(ctx, tx, query, args)
	if err != nil {
		return 0, wrap("统计设备", err)
	}
	defer func() { _ = rows.Close() }()
	var n int64
	if !rows.Next() {
		return 0, wrap("统计设备", errors.Join(errors.New("计数没有返回行"), rows.Err()))
	}
	if err := rows.Scan(&n); err != nil {
		return 0, wrap("统计设备", err)
	}
	return n, wrap("统计设备", rows.Err())
}

// nativeQuery 在事务 tx 的连接上以 describe-exec 模式执行 query（? 占位符先经 rebind 改写为 $n）。
func nativeQuery(ctx context.Context, tx *gorm.DB, query string, args []any) (*sql.Rows, error) {
	stmt, n := rebind(query)
	if n != len(args) {
		return nil, fmt.Errorf("device: SQL 占位符 %d 个，参数 %d 个", n, len(args))
	}
	params := append([]any{pgx.QueryExecModeDescribeExec}, args...)
	rows, err := tx.Statement.ConnPool.QueryContext(ctx, stmt, params...)
	if err != nil {
		return nil, err
	}
	return rows, nil
}
