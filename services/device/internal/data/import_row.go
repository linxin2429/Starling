package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 导入暂存行（设计第 6.8、8.2 节，device_import_row）：首步批量写入，之后按 (tenant_id, task_id, status, row_number) 读取
// pending 行并按行推进状态，任务进入终态时由终态钩子删除。另提供导入步骤配额判定使用的保存点。

// importRowInsertBatch 是一条多行 INSERT 的行数（20 列，2 万个参数，低于 PostgreSQL 的 65535 上限）。
const importRowInsertBatch = 1000

// importRowCreator 是暂存行的 created_by / updated_by（由任务执行者写入）。
const importRowCreator = "system:" + biz.ServiceName

// ImportRowRepo 实现 biz.ImportRowRepo（业务池）。
type ImportRowRepo struct{ d *Data }

var _ biz.ImportRowRepo = (*ImportRowRepo)(nil)

// NewImportRowRepo 创建暂存行仓储。
func NewImportRowRepo(d *Data) *ImportRowRepo { return &ImportRowRepo{d: d} }

// InsertRows 实现 biz.ImportRowRepo。
func (r *ImportRowRepo) InsertRows(ctx context.Context, tenantID, taskID uuid.UUID, rows []biz.ImportRow) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	now := storedNow(r.d)
	models := make([]importRowModel, len(rows))
	for i := range rows {
		m, err := importRowToModel(tenantID, taskID, &rows[i])
		if err != nil {
			return err
		}
		m.ID, m.CreatedAt, m.UpdatedAt = r.d.ids.New(), now, now
		models[i] = m
	}
	if err := tx.CreateInBatches(models, importRowInsertBatch).Error; err != nil {
		return wrap("写入导入暂存行", err)
	}
	return nil
}

// importRowToModel 把暂存行转换为模型（不含 ID 与时间）。
func importRowToModel(tenantID, taskID uuid.UUID, row *biz.ImportRow) (importRowModel, error) {
	tags, err := encodeTags(row.Settings.Tags)
	if err != nil {
		return importRowModel{}, err
	}
	m := importRowModel{
		TenantID: tenantID, TaskID: taskID, RowNumber: int32(row.RowNumber), //nolint:gosec // 行数不超过 import.max_rows
		RowNumberV2: new(int64(row.RowNumber)),
		DeviceName:  row.DeviceName, DisplayName: row.Settings.DisplayName, Tags: tags, Status: string(row.Status),
		Reason: optional(row.Reason), Detail: optional(row.Detail), DeviceID: uuidPtr(row.DeviceID),
		CreatedBy: importRowCreator, UpdatedBy: importRowCreator,
	}
	if loc := row.Settings.Location; loc != nil {
		cs := string(loc.CoordinateSystem)
		m.Longitude, m.Latitude, m.Altitude, m.CoordinateSystem = &loc.Longitude, &loc.Latitude, &loc.Altitude, &cs
	}
	return m, nil
}

// importRowFromModel 把模型转换为暂存行。
func importRowFromModel(m *importRowModel) (biz.ImportRow, error) {
	row := biz.ImportRow{
		ID: m.ID, RowNumber: int(m.RowNumber), DeviceName: m.DeviceName, Status: biz.ImportRowStatus(m.Status),
		Reason: deref(m.Reason), Detail: deref(m.Detail), DeviceID: derefUUID(m.DeviceID),
	}
	if m.Tags != "" {
		tags, err := decodeTags(m.Tags)
		if err != nil {
			return biz.ImportRow{}, fmt.Errorf("导入暂存行 %s 的标签: %w", m.ID, err)
		}
		row.Settings.Tags = tags
	}
	row.Settings.DisplayName = m.DisplayName
	if m.Longitude != nil && m.Latitude != nil && m.CoordinateSystem != nil {
		row.Settings.Location = &biz.Location{
			Longitude: *m.Longitude, Latitude: *m.Latitude, CoordinateSystem: biz.CoordinateSystem(*m.CoordinateSystem),
		}
		if m.Altitude != nil {
			row.Settings.Location.Altitude = *m.Altitude
		}
	}
	return row, nil
}

// optional 把空串转换为 NULL。
func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// PendingRows 实现 biz.ImportRowRepo（idx_device_import_row_tenant_id_task_id_status 范围扫描）。
func (r *ImportRowRepo) PendingRows(ctx context.Context, tenantID, taskID uuid.UUID, limit int,
) ([]biz.ImportRow, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var models []importRowModel
	err = tx.Select(importRowColumns).Where("tenant_id = ? AND task_id = ? AND status = ?", tenantID, taskID,
		string(biz.ImportRowPending)).Order("row_number").Limit(limit).Find(&models).Error
	if err != nil {
		return nil, wrap("读取待处理的导入行", err)
	}
	return importRowsFromModels(models)
}

func importRowsFromModels(models []importRowModel) ([]biz.ImportRow, error) {
	out := make([]biz.ImportRow, len(models))
	for i := range models {
		row, err := importRowFromModel(&models[i])
		if err != nil {
			return nil, err
		}
		out[i] = row
	}
	return out, nil
}

// MarkCreated 实现 biz.ImportRowRepo。
func (r *ImportRowRepo) MarkCreated(ctx context.Context, tenantID uuid.UUID, created map[uuid.UUID]uuid.UUID) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	rowIDs := make([]uuid.UUID, 0, len(created))
	deviceIDs := make([]uuid.UUID, 0, len(created))
	for rowID, deviceID := range created {
		rowIDs, deviceIDs = append(rowIDs, rowID), append(deviceIDs, deviceID)
	}
	res := tx.Exec(`UPDATE device_import_row r SET row_number_v2 = r.row_number, status = 'created',
device_id = v.device_id, updated_at = ?, updated_by = ? FROM unnest(?::uuid[], ?::uuid[]) AS v(id, device_id)
WHERE r.tenant_id = ? AND r.id = v.id`,
		storedNow(r.d), importRowCreator, db.Array(rowIDs), db.Array(deviceIDs), tenantID)
	return checkRows("回填导入行", res, len(created))
}

// MarkFailed 实现 biz.ImportRowRepo。
func (r *ImportRowRepo) MarkFailed(ctx context.Context, tenantID uuid.UUID, rowIDs []uuid.UUID, reason, detail string,
) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	res := tx.Exec(`UPDATE device_import_row SET row_number_v2 = row_number, status = 'failed', reason = ?, detail = ?,
updated_at = ?, updated_by = ? WHERE tenant_id = ? AND id = ANY(?)`,
		reason, optional(detail), storedNow(r.d), importRowCreator, tenantID, db.Array(rowIDs))
	return checkRows("标记导入行失败", res, len(rowIDs))
}

// checkRows 校验更新的行数与预期一致（不一致说明暂存行与步骤读取的不同，返回错误使事务回滚）。
func checkRows(op string, res *gorm.DB, want int) error {
	if res.Error != nil {
		return wrap(op, res.Error)
	}
	if res.RowsAffected != int64(want) {
		return fmt.Errorf("device: %s：预期 %d 行，实际 %d 行", op, want, res.RowsAffected)
	}
	return nil
}

// FailPending 实现 biz.ImportRowRepo。
func (r *ImportRowRepo) FailPending(ctx context.Context, tenantID, taskID uuid.UUID, reason, detail string,
) (int, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	res := tx.Exec(`UPDATE device_import_row SET row_number_v2 = row_number, status = 'failed', reason = ?, detail = ?,
updated_at = ?, updated_by = ? WHERE tenant_id = ? AND task_id = ? AND status = 'pending'`,
		reason, optional(detail), storedNow(r.d), importRowCreator, tenantID, taskID)
	if res.Error != nil {
		return 0, wrap("标记未处理的导入行", res.Error)
	}
	return int(res.RowsAffected), nil
}

// importRowSummaryColumns 是收尾步骤读取的列（写明细文件不需要昵称、标签与位置）。
var importRowSummaryColumns = []string{"id", "row_number", "device_name", "status", "reason", "detail", "device_id"}

// Rows 实现 biz.ImportRowRepo。
func (r *ImportRowRepo) Rows(ctx context.Context, tenantID, taskID uuid.UUID) ([]biz.ImportRow, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var models []importRowModel
	err = tx.Select(importRowSummaryColumns).Where("tenant_id = ? AND task_id = ?", tenantID, taskID).
		Order("row_number").Find(&models).Error
	if err != nil {
		return nil, wrap("读取导入行", err)
	}
	return importRowsFromModels(models)
}

// deleteImportRows 删除任务的全部暂存行（终态钩子，在终态事务 tx 内）。
func deleteImportRows(ctx context.Context, tx *gorm.DB, tenantID, taskID uuid.UUID) error {
	res := tx.WithContext(ctx).Exec(`DELETE FROM device_import_row WHERE tenant_id = ? AND task_id = ?`,
		tenantID, taskID)
	return wrap("删除导入暂存行", res.Error)
}

// savepointName 是导入步骤的保存点名（固定标识符）。
const savepointName = "device_import_batch"

// Savepoints 实现 biz.Savepointer（业务池事务内的保存点）。
type Savepoints struct{ d *Data }

var _ biz.Savepointer = (*Savepoints)(nil)

// NewSavepoints 创建保存点入口；d 须与调用方事务所在的连接池相同。
func NewSavepoints(d *Data) *Savepoints { return &Savepoints{d: d} }

// InSavepoint 实现 biz.Savepointer。
func (s *Savepoints) InSavepoint(ctx context.Context, fn func(ctx context.Context) error) error {
	tx, err := s.d.tx(ctx)
	if err != nil {
		return err
	}
	if err := tx.Exec("SAVEPOINT " + savepointName).Error; err != nil {
		return wrap("设置保存点", err)
	}
	if ferr := fn(ctx); ferr != nil {
		if err := tx.Exec("ROLLBACK TO SAVEPOINT " + savepointName).Error; err != nil {
			return errors.Join(ferr, wrap("回滚到保存点", err))
		}
		return ferr
	}
	return wrap("释放保存点", tx.Exec("RELEASE SAVEPOINT "+savepointName).Error)
}
