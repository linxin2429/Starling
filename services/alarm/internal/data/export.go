package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// ExportBucket 将下载地址和上传操作限制在经过租户校验的对象键内。
type ExportBucket interface {
	CreateMultipartUpload(context.Context, oss.Key, string) (string, error)
	UploadPart(context.Context, oss.Key, string, int32, []byte) (oss.Part, error)
	CompleteMultipartUpload(context.Context, oss.Key, string, []oss.Part) error
	AbortMultipartUpload(context.Context, oss.Key, string) error
	Head(context.Context, oss.Key) (oss.ObjectInfo, error)
	Digest(context.Context, oss.Key, int64) ([sha256.Size]byte, error)
	PresignGet(context.Context, oss.Key, time.Duration) (oss.PresignedRequest, error)
}

// Exports 将通用步骤表与告警专有的参数、分片快照和下载复验关联。
type Exports struct {
	Repo   *Repository
	Store  *lro.Store
	Bucket ExportBucket
	Verify func(context.Context, string, biz.ExportSpec) error
}

var (
	_ biz.Exports  = (*Exports)(nil)
	_ lro.Step     = (*Exports)(nil)
	_ ExportBucket = (*oss.Bucket)(nil)
)

type specRef struct {
	TaskID string
	Digest []byte
}

// CreateTask 将仅含标识和摘要的小型参数交给长任务框架。
func (e *Exports) CreateTask(ctx context.Context, t biz.Task) (biz.Task, func(context.Context), error) {
	var zero biz.Task
	body, err := encode(t.Spec)
	if err != nil {
		return zero, nil, err
	}
	if len(body) > 64<<10 {
		return zero, nil, biz.ErrExportLimit
	}
	digest := sha256.Sum256(body)
	params, err := encode(specRef{TaskID: t.ID, Digest: digest[:]})
	if err != nil {
		return zero, nil, err
	}
	if t.TenantID != tenantID(ctx) || !biz.IsID(t.ID) {
		return zero, nil, biz.ErrDenied
	}
	row := e.Repo.fields(ctx, t.Creator)
	row["task_id"], row["digest"], row["spec"] = t.ID, digest[:], body
	tx := e.Repo.tx(ctx)
	if err := tx.Table("alarm_export_spec").Create(row).Error; err != nil {
		return zero, nil, err
	}
	msg := &lro.Task{
		ID: uuid.MustParse(t.ID), TenantID: uuid.MustParse(t.TenantID),
		Kind: "export", CreatedBy: t.Creator, Params: params,
	}
	if err := e.Store.Create(ctx, tx, msg); err != nil {
		return zero, nil, err
	}
	t.CreatedAt, t.State = msg.CreatedAt, string(msg.State)
	return t, func(ctx context.Context) { e.Store.Committed(ctx, msg) }, nil
}

const taskCols = `a.id,a.tenant_id,a.created_by,a.state,a.progress_percent,a.cancel_requested,
 a.created_at,a.start_time,a.end_time,a.params,a.result,a.error IS NOT NULL,s.spec,s.digest`

func scanTask(row scanner) (biz.Task, error) {
	var t biz.Task
	var start, end sql.NullTime
	var params, result, spec, digest []byte
	var failed bool
	err := row.Scan(&t.ID, &t.TenantID, &t.Creator, &t.State, &t.Progress, &t.CancelRequested, &t.CreatedAt,
		&start, &end, &params, &result, &failed, &spec, &digest)
	if errors.Is(err, sql.ErrNoRows) {
		return t, biz.ErrTaskNotFound
	}
	if err != nil {
		return t, err
	}
	t.StartedAt, t.EndedAt = start.Time, end.Time
	if failed {
		t.Reason = "ALARM_EXPORT_FAILED"
	}
	if err := decode(spec, &t.Spec); err != nil {
		return t, err
	}
	if err := checkSpec(t, params, digest); err != nil {
		return t, err
	}
	if t.State == "succeeded" {
		t.Result = &biz.File{}
		if err := decode(result, t.Result); err != nil {
			return t, err
		}
	}
	return t, nil
}

func checkSpec(t biz.Task, params, digest []byte) error {
	var ref specRef
	if err := decode(params, &ref); err != nil {
		return err
	}
	sum, err := biz.Digest(t.Spec)
	if err != nil {
		return err
	}
	if ref.TaskID != t.ID || !bytes.Equal(ref.Digest, sum) || !bytes.Equal(digest, sum) {
		return biz.ErrFile
	}
	return nil
}

func (e *Exports) tasks(ctx context.Context) *gorm.DB {
	return e.Repo.tx(ctx).Table("alarm_task a").
		Joins("JOIN alarm_export_spec s ON s.tenant_id=a.tenant_id AND s.task_id=a.id").
		Where("a.tenant_id=? AND a.kind='export'", tenantID(ctx))
}

// Task 读取一个任务及对应的不可变查询。
func (e *Exports) Task(ctx context.Context, id string) (biz.Task, error) {
	return scanTask(e.tasks(ctx).Where("a.id=?", id).Select(taskCols).Row())
}

// Tasks 先按访问主体过滤再计数。
func (e *Exports) Tasks(ctx context.Context, q listing.Query, owner string) (biz.Page[biz.Task], error) {
	tx := e.tasks(ctx)
	if owner != "" {
		tx = tx.Where("a.created_by=?", owner)
	}
	cols := map[string]db.FilterColumn{
		"state":       {Name: "a.state", Kind: db.ColText},
		"create_time": {Name: "a.created_at", Kind: db.ColTime},
	}
	return page(tx, q, cols, "create_time", taskCols, scanTask)
}

// CancelTask 仅在取消真正提交后调用终态回调。
func (e *Exports) CancelTask(ctx context.Context, id, actor string) (biz.Task, func(context.Context), error) {
	var zero biz.Task
	if !biz.IsID(id) || !biz.IsID(tenantID(ctx)) {
		return zero, nil, biz.ErrTaskNotFound
	}
	tenant := uuid.MustParse(tenantID(ctx))
	msg, updated, err := e.Store.RequestCancel(ctx, e.Repo.tx(ctx), tenant, uuid.MustParse(id), actor)
	switch {
	case errors.Is(err, lro.ErrNotFound):
		return zero, nil, biz.ErrTaskNotFound
	case errors.Is(err, lro.ErrFinished):
		return zero, nil, biz.ErrState
	case err != nil:
		return zero, nil, err
	}
	t, err := e.Task(ctx, id)
	if !updated {
		return t, nil, err
	}
	return t, func(ctx context.Context) { e.Store.Committed(ctx, msg) }, err
}

// OnTerminal 在事务内原子释放配额与写入终态审计。
func (e *Exports) OnTerminal(ctx context.Context, _ *gorm.DB, t *lro.Task, state lro.State) error {
	if t.TenantID.String() != tenantID(ctx) || t.Kind != "export" {
		return biz.ErrDenied
	}
	if err := e.Repo.AdjustUsage(ctx, "exports", -1, 0); err != nil {
		return err
	}
	return e.Repo.RecordAudit(ctx, biz.Audit{
		Command: biz.Command{
			TenantID: t.TenantID.String(), Actor: system, Entity: "export",
			Action: "finished", ID: t.ID.String(),
		},
		State: string(state),
	})
}

// AfterTerminal 取消、执行失败时中止未完成上传，已完成的竞态对象由生命周期清理。
func (e *Exports) AfterTerminal(ctx context.Context, t *lro.Task, state lro.State) error {
	if state == lro.StateSucceeded || len(t.Checkpoint) == 0 {
		return nil
	}
	var c progress
	if err := decode(t.Checkpoint, &c); err != nil {
		return err
	}
	if c.Upload == "" {
		return nil
	}
	key, err := exportKey(t.TenantID, t.ID.String())
	if err != nil {
		return err
	}
	err = e.Bucket.AbortMultipartUpload(ctx, key, c.Upload)
	if errors.Is(err, oss.ErrNotFound) {
		return nil
	}
	return err
}

// OnDeleteExpired 只删除本轮确已删除的任务的附表，确保中断可重试。
func (e *Exports) OnDeleteExpired(ctx context.Context, tx *gorm.DB, tenant uuid.UUID, tasks []lro.ExpiredTask) error {
	if tenant.String() != tenantID(ctx) {
		return biz.ErrDenied
	}
	ids := make([]uuid.UUID, 0, len(tasks))
	for _, task := range tasks {
		if task.Kind == "export" {
			ids = append(ids, task.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	return tx.Exec(`DELETE FROM alarm_export_spec WHERE tenant_id=? AND task_id IN ?`, tenant, ids).Error
}

// AuditCleanup 审计本次清理合计，不记录任何用户输入。
func (e *Exports) AuditCleanup(ctx context.Context, deleted, failed int) error {
	return e.Repo.InTx(ctx, audit.PlatformTenantID, func(ctx context.Context) error {
		return e.Repo.RecordAudit(ctx, biz.Audit{
			Command: biz.Command{
				TenantID: audit.PlatformTenantID, Actor: system, Entity: "export",
				Action: "cleaned", ID: e.Repo.id(),
			},
			Count: int64(deleted), Revision: int64(failed),
		})
	})
}

func exportKey(tenant uuid.UUID, task string) (oss.Key, error) {
	if !biz.IsID(task) {
		return oss.Key{}, biz.ErrFile
	}
	return oss.TenantKey(tenant, "alarm", "exports", task, "alarms.csv")
}

const csvType = "text/csv"

func (e *Exports) checkFile(ctx context.Context, key oss.Key, file *biz.File) error {
	if file == nil || file.Key != key.String() || file.Size <= 0 || len(file.SHA256) != sha256.Size {
		return biz.ErrFile
	}
	head, err := e.Bucket.Head(ctx, key)
	if err != nil {
		return err
	}
	if head.Size != file.Size || head.ContentType != csvType {
		return biz.ErrFile
	}
	sum, err := e.Bucket.Digest(ctx, key, file.Size)
	if err != nil {
		return err
	}
	if !bytes.Equal(sum[:], file.SHA256) {
		return biz.ErrFile
	}
	return nil
}

// Sign 验证任务专属对象、完整文件摘要和剩余生命周期，不在事务内访问存储。
func (e *Exports) Sign(ctx context.Context, t biz.Task, d time.Duration, verify func(context.Context) error,
) (biz.Link, error) {
	tenant, err := uuid.Parse(t.TenantID)
	if err != nil || t.State != "succeeded" || t.Result == nil {
		return biz.Link{}, biz.ErrFile
	}
	key, err := exportKey(tenant, t.ID)
	if err != nil {
		return biz.Link{}, err
	}
	if err := e.checkFile(ctx, key, t.Result); err != nil {
		return biz.Link{}, err
	}
	if err := verify(ctx); err != nil {
		return biz.Link{}, err
	}
	remaining := t.Result.Expires.Sub(e.Repo.now())
	ttl := min(15*time.Minute, d, remaining).Truncate(time.Second)
	if ttl < time.Second {
		return biz.Link{}, biz.ErrFile
	}
	link, err := e.Bucket.PresignGet(ctx, key, ttl)
	if err != nil {
		return biz.Link{}, err
	}
	if link.URL == "" || !link.Expires.After(e.Repo.now()) || link.Expires.After(t.Result.Expires) {
		return biz.Link{}, biz.ErrFile
	}
	return biz.Link{URL: link.URL, Expires: link.Expires}, nil
}
