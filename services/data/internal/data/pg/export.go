package pg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/export"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
)

// Exports 共享 data_task 表及清理器。配额、审计和终态钩子与导出任务在同一短事务内。
type Exports struct {
	*Control
	Tasks               *lro.Store
	Service             *export.Service
	MaxActive, MaxDaily int
	Observe             func(context.Context, string, string, time.Duration)
}

type exportParams struct {
	Format, Digest string
	Count          int64
}

type input struct {
	Query     export.Selection
	Directory [32]byte
}

func exportJSON(spec export.Spec) ([]byte, []byte, exportParams, error) {
	selection, err := json.Marshal(input{Query: spec.Selection, Directory: spec.Directory},
		json.Deterministic(true))
	if err != nil {
		return nil, nil, exportParams{}, export.ErrCheckpoint
	}
	permission, err := json.Marshal(spec.Grant, json.Deterministic(true))
	if err != nil {
		return nil, nil, exportParams{}, export.ErrCheckpoint
	}
	if len(selection) > 32768 || len(permission) > 32768 {
		return nil, nil, exportParams{}, biz.ErrExportLimitExceeded.WithMetadata("dimension", "spec_bytes",
			"limit", "32768")
	}
	digest := sha256.New()
	digest.Write(selection)
	digest.Write(permission)
	return selection, permission, exportParams{
		Format: spec.Format, Count: int64(len(spec.Devices)), Digest: hex.EncodeToString(digest.Sum(nil)),
	}, nil
}

// CreateExport 固定业务快照并按 UTC 配额日扣减活动与每日名额。重复请求不重复占用。
func (e *Exports) CreateExport(ctx context.Context, r grant.Request, spec export.Spec) (export.Task, error) {
	return e.mutate(ctx, r, func(ctx context.Context, tx *gorm.DB, now time.Time) (export.Task, error) {
		if !e.Service.Admitted(r.TenantID) || r.TenantID != spec.Grant.TenantID ||
			r.Creator != spec.Grant.Creator() {
			return export.Task{}, biz.ErrPermissionDenied
		}
		if spec.Grant.CanDispatch == nil || !spec.Grant.CanDispatch() {
			return export.Task{}, biz.ErrUnavailable
		}
		if err := e.takeSlot(tx, r, now); err != nil {
			return export.Task{}, err
		}
		selection, permission, params, err := exportJSON(spec)
		if err != nil {
			return export.Task{}, err
		}
		raw, err := json.Marshal(params)
		if err != nil {
			return export.Task{}, err
		}
		task := &lro.Task{TenantID: r.TenantID, Kind: export.Kind, CreatedBy: r.Creator, Params: raw}
		if err := e.Tasks.Create(ctx, tx, task); err != nil {
			return export.Task{}, err
		}
		const insert = `INSERT INTO data_export_spec(id,tenant_id,task_id,version,selection,permission,
   created_at,updated_at,created_by,updated_by)
   SELECT ?,?,?,1,body,subject,?,?,?,? FROM (SELECT ?::jsonb AS body,?::jsonb AS subject) s
   WHERE octet_length(body::text)<=32768 AND octet_length(subject::text)<=32768`
		res := tx.Exec(insert, idgen.New(), r.TenantID, task.ID, now, now, r.Creator, r.Creator,
			string(selection), string(permission))
		if res.Error != nil {
			return export.Task{}, res.Error
		}
		if res.RowsAffected != 1 {
			return export.Task{}, biz.ErrExportLimitExceeded.WithMetadata("dimension", "spec_bytes", "limit",
				"32768")
		}
		if err := e.auditTask(ctx, tx, task, "created", ""); err != nil {
			return export.Task{}, err
		}
		return publicTask(task)
	})
}

func (e *Exports) takeSlot(tx *gorm.DB, r grant.Request, now time.Time) error {
	if err := usage(tx, r.TenantID, r.Creator, now); err != nil {
		return err
	}
	const sql = `UPDATE data_tenant_usage SET active_export_count=active_export_count+1,
  export_count=CASE WHEN export_period=? THEN export_count+1 ELSE 1 END,
  export_period=?,updated_by=?,updated_at=? WHERE tenant_id=? AND active_export_count<?
  AND (export_period IS NULL OR export_period<? OR export_period=? AND export_count<?)`
	day := now.UTC().Format(time.DateOnly)
	res := tx.Exec(sql, day, day, r.Creator, now, r.TenantID, e.MaxActive, day, day, e.MaxDaily)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return biz.ErrQuotaExceeded
	}
	return nil
}

// LoadSpec 按租户和不可变任务 ID 重取授权，复核与任务头同时固化的范围摘要。
func (e *Exports) LoadSpec(ctx context.Context, tenant, id uuid.UUID) (export.Spec, error) {
	var spec export.Spec
	err := e.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		var row struct {
			Selection, Permission, Params []byte
			CreatedBy                     string
		}
		const sql = `SELECT s.selection,s.permission,t.params,t.created_by FROM data_export_spec s
   JOIN data_task t ON t.tenant_id=s.tenant_id AND s.task_id=t.id
   WHERE s.tenant_id=? AND s.task_id=? AND t.kind='export' AND s.version=1`
		if err := tx.Raw(sql, tenant, id).Scan(&row).Error; err != nil {
			return err
		}
		if row.CreatedBy == "" {
			return biz.ErrExportTaskNotFound
		}
		var q input
		var meta exportParams
		if json.Unmarshal(row.Selection, &q) != nil || json.Unmarshal(row.Permission, &spec.Grant) != nil ||
			json.Unmarshal(row.Params, &meta) != nil {
			return biz.ErrCoverageIncomplete
		}
		spec.Selection, spec.Directory = q.Query, q.Directory
		_, _, expected, err := exportJSON(spec)
		if err != nil || expected != meta || spec.Grant.TenantID != tenant ||
			spec.Grant.Creator() != row.CreatedBy {
			return biz.ErrCoverageIncomplete
		}
		return nil
	})
	return spec, err
}

func (e *Exports) visible(ctx context.Context, tx *gorm.DB, g grant.Snapshot, id uuid.UUID) (*lro.Task, error) {
	task, err := e.Tasks.Get(ctx, tx, g.TenantID, id)
	if errors.Is(err, lro.ErrNotFound) {
		return nil, biz.ErrExportTaskNotFound
	}
	if err != nil {
		return nil, err
	}
	if task.Kind != export.Kind || !g.All() && task.CreatedBy != g.Creator() {
		return nil, biz.ErrExportTaskNotFound
	}
	return task, nil
}

// GetExport 隐藏非本人且不具备全量范围的任务。
func (e *Exports) GetExport(ctx context.Context, g grant.Snapshot, id uuid.UUID) (export.Task, error) {
	var result export.Task
	err := e.withTenant(ctx, g.TenantID, func(tx *gorm.DB) error {
		task, err := e.visible(ctx, tx, g, id)
		if err != nil {
			return err
		}
		result, err = publicTask(task)
		return err
	})
	return result, err
}

// CancelExport 复核可见性，正好一次提交后通知。取消排队任务时同步执行终态扣减。
func (e *Exports) CancelExport(ctx context.Context, g grant.Snapshot, r grant.Request,
	id uuid.UUID,
) (export.Task, error) {
	if r.TenantID != g.TenantID || r.Creator != g.Creator() {
		return export.Task{}, biz.ErrPermissionDenied
	}
	var terminal *lro.Task
	out, err := e.mutate(ctx, r, func(ctx context.Context, tx *gorm.DB, _ time.Time) (export.Task, error) {
		before, err := e.visible(ctx, tx, g, id)
		if err != nil {
			return export.Task{}, err
		}
		task, changed, err := e.Tasks.RequestCancel(ctx, tx, g.TenantID, id, r.Creator)
		if errors.Is(err, lro.ErrFinished) {
			return export.Task{}, biz.ErrExportTaskFinished
		}
		if err != nil {
			return export.Task{}, err
		}
		if changed {
			if err := e.auditTask(ctx, tx, task, "cancel_requested", string(before.State)); err != nil {
				return export.Task{}, err
			}
			terminal = task
		}
		return publicTask(task)
	})
	if err == nil && terminal != nil {
		e.Tasks.Committed(ctx, terminal)
	}
	return out, err
}

// RecordIssue 核对任务的不可变成功结果后，提交签发审计与不可重放标记。签发地址从不进入事务。
func (e *Exports) RecordIssue(ctx context.Context, r grant.Request, t export.Task) error {
	_, err := e.mutate(ctx, r, func(ctx context.Context, tx *gorm.DB, now time.Time) (bool, error) {
		task, err := e.Tasks.Get(ctx, tx, r.TenantID, t.ID)
		if err != nil {
			return false, err
		}
		check, err := publicTask(task)
		if err != nil {
			return false, err
		}
		if task.Kind != export.Kind || task.State != lro.StateSucceeded || check.Result == nil || t.Result == nil ||
			!check.Result.Expires.After(now) || *check.Result != *t.Result || !e.Service.Admitted(r.TenantID) {
			return false, biz.ErrExportFileUnavailable
		}
		return true, e.auditTask(ctx, tx, task, "download_issued", "")
	})
	return err
}
