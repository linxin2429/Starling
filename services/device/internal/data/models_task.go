package data

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/device/internal/data/migrations"
)

// 导入导出任务的模型：表结构由 pkg/lro.SchemaUp 定义（迁移 20261207010600）。任务的写入经 lro.Store；服务的列表与可见性过滤
// 按 DDL 固定的列用本模型查询（ADR-0036）。params / checkpoint / result / error 是 jsonb，以 string 读写。

// taskColumns 是 device_task 的全部列。
var taskColumns = []string{
	"id", "tenant_id", "kind", "state", "pending_state", "progress_percent", "step", "attempt", "cancel_requested",
	"params", "checkpoint", "result", "error", "start_time", "end_time", "progress_time", "created_at", "updated_at",
	"created_by", "updated_by",
}

// taskModel 对应 device_task。
type taskModel struct {
	ID              uuid.UUID  `gorm:"column:id;primaryKey"`
	TenantID        uuid.UUID  `gorm:"column:tenant_id"`
	Kind            string     `gorm:"column:kind"`
	State           string     `gorm:"column:state"`
	PendingState    *string    `gorm:"column:pending_state"`
	ProgressPercent int16      `gorm:"column:progress_percent"`
	Step            int64      `gorm:"column:step"`
	Attempt         int32      `gorm:"column:attempt"`
	CancelRequested bool       `gorm:"column:cancel_requested"`
	Params          string     `gorm:"column:params"`
	Checkpoint      string     `gorm:"column:checkpoint"`
	Result          string     `gorm:"column:result"`
	Error           *string    `gorm:"column:error"`
	StartTime       *time.Time `gorm:"column:start_time"`
	EndTime         *time.Time `gorm:"column:end_time"`
	ProgressTime    time.Time  `gorm:"column:progress_time"`
	CreatedAt       time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt       time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy       string     `gorm:"column:created_by"`
	UpdatedBy       string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (taskModel) TableName() string { return migrations.TaskTable }
