package biz

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
)

// 本文件定义导出任务（T5，第 6.9 节）专用的端口：带上界时间的键集读取与截断计数。导入导出共用的端口见 import_task_ports.go。

//go:generate mockgen -source=export_task_ports.go -destination=mock/mock_export_task.go -package=mock

// ExportQuery 是导出的范围查询：条件 AND 已展开的数据范围 AND created_at ≤ Upper（首步开始时间，第 5.7 节），按
// (created_at, id) 升序键集分页。
type ExportQuery struct {
	Filter *DeviceFilter
	Scope  authz.ScopeFilter
	Upper  time.Time
	// After 为键集游标；nil 表示从头开始。
	After *DeviceCursor
	// Limit 为读取的条数（ListExport）。
	Limit int32
}

// ExportQueryRepo 是导出的读取（业务池，使用 device-task-export 的连接预算，不占查询池与按租户的查询名额，第 6.9 节）。
// 在业务池 Transactor 的只读事务内调用，biz 每页使用一个短事务（PG-43）。
type ExportQueryRepo interface {
	// CountExport 统计满足条件的设备，最多数到 limit + 1。
	CountExport(ctx context.Context, tenantID uuid.UUID, q ExportQuery, limit int) (int64, error)
	// ListExport 按键集读取设备（含连接状态）。
	ListExport(ctx context.Context, tenantID uuid.UUID, q ExportQuery) ([]*Device, error)
}
