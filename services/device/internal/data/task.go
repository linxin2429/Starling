package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 导入导出任务的存储（设计第 6.8～6.10 节，ADR-0036）：TaskStore 以 pkg/lro.Store 实现 biz.TaskStore（创建、读取、取消），
// 列表按 pkg/lro 固定的任务表列直接查询；TaskHooks 是 lro.Store 的两个终态钩子。全部操作在业务池的事务内执行
// （lro.NewTransactor 与仓储绑定同一个池，钩子与步骤的 ctx 中带有该事务）。

// TaskStore 实现 biz.TaskStore。
type TaskStore struct {
	d     *Data
	store *lro.Store
}

var _ biz.TaskStore = (*TaskStore)(nil)

// NewTaskStore 创建任务存储；store 为绑定 device_task 与 outbox 的 lro.Store（server 装配，钩子为 TaskHooks）。
func NewTaskStore(d *Data, store *lro.Store) *TaskStore { return &TaskStore{d: d, store: store} }

// Create 实现 biz.TaskStore。
func (s *TaskStore) Create(ctx context.Context, t *biz.Task) error {
	tx, err := s.d.tx(ctx)
	if err != nil {
		return err
	}
	lt := &lro.Task{TenantID: t.TenantID, ID: t.ID, Kind: string(t.Kind), Params: t.Params, CreatedBy: t.CreatedBy}
	if err := s.store.Create(ctx, tx, lt); err != nil {
		return fmt.Errorf("创建任务: %w", err)
	}
	created, err := TaskFromLRO(lt)
	if err != nil {
		return err
	}
	*t = *created
	return nil
}

// Get 实现 biz.TaskStore。
func (s *TaskStore) Get(ctx context.Context, kind biz.TaskKind, tenantID, id uuid.UUID) (*biz.Task, error) {
	tx, err := s.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	lt, err := s.load(ctx, tx, kind, tenantID, id)
	if err != nil {
		return nil, err
	}
	return TaskFromLRO(lt)
}

// load 读取任务并核对种类；不存在或种类不符返回 *_TASK_NOT_FOUND。
func (s *TaskStore) load(ctx context.Context, tx *gorm.DB, kind biz.TaskKind, tenantID, id uuid.UUID,
) (*lro.Task, error) {
	lt, err := s.store.Get(ctx, tx, tenantID, id)
	if errors.Is(err, lro.ErrNotFound) || err == nil && lt.Kind != string(kind) {
		return nil, biz.TaskNotFound(kind, id)
	}
	if err != nil {
		return nil, fmt.Errorf("读取任务: %w", err)
	}
	return lt, nil
}

// RequestCancel 实现 biz.TaskStore。
func (s *TaskStore) RequestCancel(ctx context.Context, kind biz.TaskKind, tenantID, id uuid.UUID, by string,
) (*biz.Task, bool, func(context.Context), error) {
	tx, err := s.d.tx(ctx)
	if err != nil {
		return nil, false, nil, err
	}
	if _, err := s.load(ctx, tx, kind, tenantID, id); err != nil {
		return nil, false, nil, err
	}
	lt, changed, err := s.store.RequestCancel(ctx, tx, tenantID, id, by)
	switch {
	case errors.Is(err, lro.ErrFinished):
		state := lt.State
		if lt.PendingState != "" {
			state = lt.PendingState
		}
		return nil, false, nil, biz.TaskFinished(biz.TaskState(state))
	case errors.Is(err, lro.ErrNotFound):
		return nil, false, nil, biz.TaskNotFound(kind, id)
	case err != nil:
		return nil, false, nil, fmt.Errorf("取消任务: %w", err)
	}
	t, err := TaskFromLRO(lt)
	if err != nil {
		return nil, false, nil, err
	}
	return t, changed, func(ctx context.Context) { s.store.Committed(ctx, lt) }, nil
}

// taskFilterColumns 是任务列表的过滤列（AIP-160 子集：state、create_time、creator）。
var taskFilterColumns = map[string]db.FilterColumn{
	"state":       {Name: "state", Kind: db.ColText, Values: taskStateValues()},
	"create_time": {Name: "created_at", Kind: db.ColTime},
	"creator":     {Name: "created_by", Kind: db.ColText},
}

// taskStateValues 返回状态的 API 枚举名 → 存储值。
func taskStateValues() map[string]string {
	out := make(map[string]string, len(biz.TaskStates))
	for _, s := range biz.TaskStates {
		out[s.APIName()] = string(s)
	}
	return out
}

// listQuery 返回任务列表的基础查询（租户、种类、创建者限定与过滤条件）。
func (s *TaskStore) listQuery(ctx context.Context, kind biz.TaskKind, tenantID uuid.UUID, q biz.TaskListQuery,
) (*gorm.DB, error) {
	tx, err := s.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	base := tx.Model(&taskModel{}).Where("tenant_id = ? AND kind = ?", tenantID, string(kind))
	if q.Creator != "" {
		base = base.Where("created_by = ?", q.Creator)
	}
	return db.ApplyFilter(base, q.Filter, taskFilterColumns)
}

// List 实现 biz.TaskStore：按 created_at、id 倒序（复用 idx_device_task_tenant_id_kind_created_at，非全部范围的调用方
// 复用 idx_device_task_tenant_id_created_by_created_at）。
func (s *TaskStore) List(ctx context.Context, kind biz.TaskKind, tenantID uuid.UUID, q biz.TaskListQuery,
) ([]*biz.Task, error) {
	base, err := s.listQuery(ctx, kind, tenantID, q)
	if err != nil {
		return nil, err
	}
	var rows []taskModel
	err = db.ApplyPage(base.Select(taskColumns).Order("created_at DESC, id DESC"), q.Page).Find(&rows).Error
	if err != nil {
		return nil, wrap("列出任务", err)
	}
	out := make([]*biz.Task, 0, len(rows))
	for i := range rows {
		out = append(out, taskFromModel(&rows[i]))
	}
	return out, nil
}

// Count 实现 biz.TaskStore。
func (s *TaskStore) Count(ctx context.Context, kind biz.TaskKind, tenantID uuid.UUID, q biz.TaskListQuery,
) (int64, error) {
	base, err := s.listQuery(ctx, kind, tenantID, q)
	if err != nil {
		return 0, err
	}
	var n int64
	if err := base.Count(&n).Error; err != nil {
		return 0, wrap("统计任务", err)
	}
	return n, nil
}

// TaskFromLRO 把 pkg/lro 的任务转换为 biz 的任务（error 编码为 protojson）。
func TaskFromLRO(lt *lro.Task) (*biz.Task, error) {
	t := &biz.Task{
		ID: lt.ID, TenantID: lt.TenantID, Kind: biz.TaskKind(lt.Kind), State: biz.TaskState(lt.State),
		PendingState: biz.TaskState(lt.PendingState), ProgressPercent: lt.ProgressPercent, Step: lt.Step,
		CancelRequested: lt.CancelRequested, Params: lt.Params, Checkpoint: lt.Checkpoint, Result: lt.Result,
		CreatedBy: lt.CreatedBy, CreatedAt: lt.CreatedAt, StartTime: lt.StartTime, EndTime: lt.EndTime,
	}
	if lt.Error != nil {
		raw, err := protojson.Marshal(lt.Error)
		if err != nil {
			return nil, fmt.Errorf("device: 编码任务 %s 的错误: %w", lt.ID, err)
		}
		t.ErrorStatus = raw
	}
	return t, nil
}

// taskFromModel 把任务表的行转换为 biz 的任务。
func taskFromModel(m *taskModel) *biz.Task {
	t := &biz.Task{
		ID: m.ID, TenantID: m.TenantID, Kind: biz.TaskKind(m.Kind), State: biz.TaskState(m.State),
		PendingState: biz.TaskState(deref(m.PendingState)), ProgressPercent: int(m.ProgressPercent), Step: m.Step,
		CancelRequested: m.CancelRequested, Params: []byte(m.Params), Checkpoint: []byte(m.Checkpoint),
		Result: []byte(m.Result), CreatedBy: m.CreatedBy, CreatedAt: m.CreatedAt.UTC(),
		StartTime: utcPtr(m.StartTime), EndTime: utcPtr(m.EndTime),
	}
	if m.Error != nil {
		t.ErrorStatus = []byte(*m.Error)
	}
	return t
}

// TaskHooks 是 lro.Store 的终态钩子（第 7.2 节）：OnTerminal 在终态事务内删除导入的暂存行、扣减活动任务数；AfterTerminal 在
// 提交后中止失败或取消的导出未完成的分片上传（已记入检查点的），并记录任务指标与导入创建的设备数。
type TaskHooks struct {
	d       *Data
	usage   *UsageRepo
	objects *TaskObjects
	metrics *TaskMetrics
	devices *DeviceMetrics
}

// NewTaskHooks 创建终态钩子；usage 绑定业务池，devices 为 T2 的设备指标（导入按 source=import 计数）。
func NewTaskHooks(d *Data, usage *UsageRepo, objects *TaskObjects, metrics *TaskMetrics, devices *DeviceMetrics,
) *TaskHooks {
	return &TaskHooks{d: d, usage: usage, objects: objects, metrics: metrics, devices: devices}
}

// OnTerminal 实现 lro.OnTerminal。
func (h *TaskHooks) OnTerminal(ctx context.Context, tx *gorm.DB, t *lro.Task, _ lro.State) error {
	if t.Kind == string(biz.TaskKindImport) {
		if err := deleteImportRows(ctx, tx, t.TenantID, t.ID); err != nil {
			return err
		}
	}
	return h.usage.removeActiveTask(ctx, tx, t.TenantID)
}

// AfterTerminal 实现 lro.AfterTerminal：返回的错误只由框架计数与记录，不重试。
func (h *TaskHooks) AfterTerminal(ctx context.Context, t *lro.Task, to lro.State) error {
	h.metrics.Finished(t.Kind, string(to), t.StartTime, t.EndTime)
	bt, err := TaskFromLRO(t)
	if err != nil {
		return err
	}
	switch bt.Kind {
	case biz.TaskKindImport:
		res, err := biz.ImportResultOf(bt)
		if err != nil {
			return err
		}
		h.devices.DevicesCreated(biz.CreateSourceImport, res.CreatedCount)
		for file, f := range map[biz.TaskFileName]*biz.TaskFile{
			biz.TaskFileFailures: res.FailureFile, biz.TaskFileResult: res.ResultFile,
		} {
			if f != nil {
				h.metrics.FileBytes(t.Kind, string(file), f.SizeBytes)
			}
		}
	case biz.TaskKindExport:
		if to == lro.StateSucceeded {
			res, err := biz.ExportResultOf(bt)
			if err != nil || res.File == nil {
				return err
			}
			h.metrics.FileBytes(t.Kind, string(biz.TaskFileDevices), res.File.SizeBytes)
			return nil
		}
		cp, err := biz.ExportCheckpointOf(bt)
		if err != nil || cp.UploadID == "" || h.objects == nil {
			return err
		}
		return h.objects.AbortExport(ctx, t.TenantID, t.ID, cp.UploadID)
	}
	return nil
}
