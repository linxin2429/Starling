package dlq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"gorm.io/gorm"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
	"github.com/linxin2429/Starling/services/data/internal/data/migrations"
)

// Repository 将配额、任务、步骤消息和审计放在同一租户事务中。
type Repository struct {
	tx       lro.Transactor
	store    *lro.Store
	quota    *Quota
	recorder *audit.Recorder
	resource func(*dlq.Task) (*datav1.DlqReplayTask, error)
	tenant   uuid.UUID
}

// NewRepository 设置任务存储、业务审计与事务。所有任务归平台租户。
func NewRepository(tx lro.Transactor, store *lro.Store, quota *Quota, recorder *audit.Recorder,
	resource func(*dlq.Task) (*datav1.DlqReplayTask, error),
) *Repository {
	return &Repository{
		tx: tx, store: store, quota: quota, recorder: recorder, resource: resource,
		tenant: uuid.MustParse(audit.PlatformTenantID),
	}
}

func (r *Repository) transaction(ctx context.Context, fn func(context.Context, *gorm.DB) error) error {
	err := r.tx.InTx(ctx, r.tenant, fn)
	switch {
	case err == nil, errors.Is(err, biz.ErrQuotaExceeded), errors.Is(err, biz.ErrDLQReplayTaskNotFound),
		errors.Is(err, biz.ErrDLQReplayTaskFinished), errorx.IsCode(err, errorx.CodeInvalidArgument):
		return err
	default:
		return biz.ErrUnavailable.WithCause(err)
	}
}

// Create 在创建事务内先占一个名额，配额不足时不产生待发布记录。
func (r *Repository) Create(ctx context.Context, params dlq.Params, by string) (*dlq.Task, error) {
	raw, err := json.Marshal(params)
	if err != nil {
		return nil, fmt.Errorf("data: 编码任务参数: %w", err)
	}
	t := &lro.Task{Kind: dlq.TaskKind, TenantID: r.tenant, CreatedBy: by, Params: raw}
	var out *dlq.Task
	err = r.transaction(ctx, func(ctx context.Context, tx *gorm.DB) error {
		if err := r.quota.reserve(ctx, tx, t); err != nil {
			return err
		}
		if err := r.store.Create(ctx, tx, t); err != nil {
			return err
		}
		created, err := task(t)
		if err != nil {
			return err
		}
		out = created
		return r.recordTask(ctx, tx, "created", nil, out)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func notFound(id uuid.UUID) *errorx.Error {
	return biz.ErrDLQReplayTaskNotFound.WithMetadata("dlq_replay_task", dlq.TaskName(id))
}

func (r *Repository) load(ctx context.Context, tx *gorm.DB, id uuid.UUID, owner string) (*dlq.Task, error) {
	t, err := r.store.Get(ctx, tx, r.tenant, id)
	if errors.Is(err, lro.ErrNotFound) {
		return nil, notFound(id)
	}
	if err != nil {
		return nil, err
	}
	if t.Kind != dlq.TaskKind || owner != "" && t.CreatedBy != owner {
		return nil, notFound(id)
	}
	return task(t)
}

// GetTask 不向其他创建者泄漏任务存在性。
func (r *Repository) GetTask(ctx context.Context, id uuid.UUID, owner string) (*dlq.Task, error) {
	var out *dlq.Task
	err := r.transaction(ctx, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		out, err = r.load(ctx, tx, id, owner)
		return err
	})
	return out, err
}

// Cancel 在同一事务中复核可见性与状态，仅在取消首次生效时写入审计。
func (r *Repository) Cancel(ctx context.Context, id uuid.UUID, owner, by string) (*dlq.Task, error) {
	var (
		out       *dlq.Task
		committed *lro.Task
	)
	err := r.transaction(ctx, func(ctx context.Context, tx *gorm.DB) error {
		before, err := r.load(ctx, tx, id, owner)
		if err != nil {
			return err
		}
		t, changed, err := r.store.RequestCancel(ctx, tx, r.tenant, id, by)
		switch {
		case errors.Is(err, lro.ErrNotFound):
			return notFound(id)
		case errors.Is(err, lro.ErrFinished):
			state := t.State
			if t.PendingState != "" {
				state = t.PendingState
			}
			return biz.ErrDLQReplayTaskFinished.WithMetadata("state", "STATE_"+strings.ToUpper(string(state)))
		case err != nil:
			return err
		}
		out, err = task(t)
		if err != nil {
			return err
		}
		if !changed {
			return nil
		}
		committed = t
		return r.recordTask(ctx, tx, "canceled", before, out)
	})
	if err != nil {
		return nil, err
	}
	r.store.Committed(ctx, committed)
	return out, nil
}

func task(t *lro.Task) (*dlq.Task, error) {
	v := &dlq.Task{
		ID: t.ID, CreatedBy: t.CreatedBy, State: string(t.State), CreatedAt: t.CreatedAt,
		StartTime: t.StartTime, EndTime: t.EndTime,
		Progress: int32(min(max(t.ProgressPercent, 0), 100)), CancelRequested: t.CancelRequested,
	}
	if err := decode(v, t.Params, t.Checkpoint, t.Result); err != nil {
		return nil, err
	}
	if t.Error != nil {
		value, err := protojson.Marshal(t.Error)
		if err != nil {
			return nil, fmt.Errorf("data: 编码任务错误: %w", err)
		}
		v.ErrorStatus = value
	}
	return v, nil
}

func decode(v *dlq.Task, params, cp, result []byte) error {
	err := errors.Join(
		json.Unmarshal(params, &v.Params), json.Unmarshal(cp, &v.Checkpoint), json.Unmarshal(result, &v.Result),
	)
	if err != nil {
		return fmt.Errorf("data: 解码重放任务: %w", err)
	}
	if v.Params.Total <= 0 || v.Params.LastSequence == 0 {
		return errors.New("data: 重放任务缺少创建时的范围")
	}
	return nil
}

type taskRow struct {
	ID                         uuid.UUID
	State, CreatedBy           string
	CreatedAt                  time.Time
	StartTime, EndTime         *time.Time
	ProgressPercent            int32
	CancelRequested            bool
	Params, Checkpoint, Result string
	Error                      *string
}

const taskColumns = `id,state,created_by,created_at,start_time,end_time,progress_percent,cancel_requested,
	params,checkpoint,result,error`

// List 按创建时间及 ID 倒序分页，一次读取本页需要的全部列。
func (r *Repository) List(ctx context.Context, q listing.Query, owner string) ([]*dlq.Task, int64, error) {
	var rows []taskRow
	var count int64
	err := r.transaction(ctx, func(ctx context.Context, tx *gorm.DB) error {
		base := tx.WithContext(ctx).Table(migrations.TaskTable).
			Where("tenant_id = ? AND kind = ?", r.tenant, dlq.TaskKind)
		if owner != "" {
			base = base.Where("created_by = ?", owner)
		}
		query, err := db.ApplyFilter(base, q.Filter, map[string]db.FilterColumn{
			"state": {Name: "state", Kind: db.ColText}, "create_time": {Name: "created_at", Kind: db.ColTime},
			"consumer": {Name: "(params ->> 'consumer')", Kind: db.ColText},
		})
		if err != nil {
			return err
		}
		if err := query.Session(&gorm.Session{}).Count(&count).Error; err != nil {
			return fmt.Errorf("data: 统计重放任务: %w", db.MapError(err))
		}
		return db.ApplyPage(query.Select(taskColumns).Order("created_at DESC, id DESC"), q.Page).Find(&rows).Error
	})
	if err != nil {
		return nil, 0, err
	}
	out := make([]*dlq.Task, 0, len(rows))
	for i := range rows {
		t := &rows[i]
		v := &dlq.Task{
			ID: t.ID, CreatedBy: t.CreatedBy, State: t.State, CreatedAt: t.CreatedAt,
			StartTime: t.StartTime, EndTime: t.EndTime,
			Progress: t.ProgressPercent, CancelRequested: t.CancelRequested,
		}
		if err := decode(v, []byte(t.Params), []byte(t.Checkpoint), []byte(t.Result)); err != nil {
			return nil, 0, err
		}
		if t.Error != nil {
			v.ErrorStatus = json.RawMessage(*t.Error)
		}
		out = append(out, v)
	}
	return out, count, nil
}
