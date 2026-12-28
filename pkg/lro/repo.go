package lro

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
)

// taskRef 定位一个任务（清理任务跨租户列出的结果）。
type taskRef struct {
	tenantID, id uuid.UUID
}

// repo 抽象任务表的读写，便于单元测试替换；SQL 由集成测试在 PostgreSQL 上验证。
// tx 为调用方事务（租户事务或平台只读事务）。
type repo interface {
	// insert 写入新任务。
	insert(ctx context.Context, tx *gorm.DB, t *Task, at time.Time) error
	// load 读取任务；lock 为 true 时 SELECT … FOR UPDATE。不存在时返回 ErrNotFound。
	load(ctx context.Context, tx *gorm.DB, tenantID, id uuid.UUID, lock bool) (*Task, error)
	// update 写回任务的可变列。
	update(ctx context.Context, tx *gorm.DB, t *Task, at time.Time, by string) error
	// listExpired 列出结束时间早于 before 的任务，至多 limit 个。
	listExpired(ctx context.Context, tx *gorm.DB, before time.Time, limit int) ([]taskRef, error)
	// listStuck 列出 progress_time 早于 before 的排队中、运行中任务，至多 limit 个。
	listStuck(ctx context.Context, tx *gorm.DB, before time.Time, limit int) ([]taskRef, error)
	// deleteExpired 删除租户内 ids 中仍满足过期条件的任务，返回实际删除的任务标识供同一事务内的清理钩子使用。
	deleteExpired(ctx context.Context, tx *gorm.DB, tenantID uuid.UUID, ids []uuid.UUID,
		before time.Time) ([]ExpiredTask, error)
}

// taskColumns 是读取任务时的列（PG-38：不使用 SELECT *）。
const taskColumns = `id, tenant_id, kind, state, pending_state, progress_percent, step, attempt, cancel_requested,
	params, checkpoint, result, error, start_time, end_time, progress_time, created_at, created_by`

// 终态与未结束状态的 SQL 列表，与部分索引的谓词一致。
const (
	terminalStates = `('succeeded', 'failed', 'canceled')`
	activeStates   = `('queued', 'running')`
)

// pgRepo 是基于 SQL 的 repo 实现；table 已在 NewStore 中校验为合法标识符。
type pgRepo struct{ table string }

func (r pgRepo) insert(ctx context.Context, tx *gorm.DB, t *Task, at time.Time) error {
	err := tx.WithContext(ctx).Exec(`INSERT INTO `+r.table+` (id, tenant_id, kind, state, progress_percent, step,
		attempt, cancel_requested, params, checkpoint, result, progress_time, created_at, updated_at,
		created_by, updated_by)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		t.ID, t.TenantID, t.Kind, string(t.State), t.ProgressPercent, t.Step, t.Attempt, t.CancelRequested,
		string(t.Params), string(t.Checkpoint), string(t.Result), t.ProgressTime, t.CreatedAt, at,
		t.CreatedBy, t.CreatedBy).Error
	if err != nil {
		return fmt.Errorf("lro: 写入任务 %s: %w", t.ID, db.MapError(err))
	}
	return nil
}

func (r pgRepo) load(ctx context.Context, tx *gorm.DB, tenantID, id uuid.UUID, lock bool) (*Task, error) {
	q := `SELECT ` + taskColumns + ` FROM ` + r.table + ` WHERE tenant_id = ? AND id = ?`
	if lock {
		q += ` FOR UPDATE`
	}
	rows, err := tx.WithContext(ctx).Raw(q, tenantID, id).Rows()
	if err != nil {
		return nil, fmt.Errorf("lro: 读取任务 %s: %w", id, db.MapError(err))
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("lro: 读取任务 %s: %w", id, db.MapError(err))
		}
		return nil, ErrNotFound
	}
	t, err := scanTask(rows)
	if err != nil {
		return nil, fmt.Errorf("lro: 读取任务 %s: %w", id, err)
	}
	return t, nil
}

// scanTask 读取一行任务。
func scanTask(rows *sql.Rows) (*Task, error) {
	var (
		t                 Task
		state             string
		pending           sql.NullString
		progress          int16
		attempt           int32
		params, cp, res   []byte
		errJSON           []byte
		start, end        sql.NullTime
		progressAt, built time.Time
	)
	if err := rows.Scan(&t.ID, &t.TenantID, &t.Kind, &state, &pending, &progress, &t.Step, &attempt,
		&t.CancelRequested, &params, &cp, &res, &errJSON, &start, &end, &progressAt, &built, &t.CreatedBy); err != nil {
		return nil, db.MapError(err)
	}
	t.State, t.PendingState = State(state), State(pending.String)
	t.ProgressPercent, t.Attempt = int(progress), int(attempt)
	t.Params, t.Checkpoint, t.Result = params, cp, res
	t.ProgressTime, t.CreatedAt = progressAt.UTC(), built.UTC()
	if start.Valid {
		v := start.Time.UTC()
		t.StartTime = &v
	}
	if end.Valid {
		v := end.Time.UTC()
		t.EndTime = &v
	}
	if errJSON != nil {
		st := &statuspb.Status{}
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(errJSON, st); err != nil {
			return nil, fmt.Errorf("解析 error 列: %w", err)
		}
		t.Error = st
	}
	return &t, nil
}

func (r pgRepo) update(ctx context.Context, tx *gorm.DB, t *Task, at time.Time, by string) error {
	var errJSON, pending any
	if t.Error != nil {
		b, err := protojson.Marshal(t.Error)
		if err != nil {
			return fmt.Errorf("lro: 序列化任务 %s 的错误: %w", t.ID, err)
		}
		errJSON = string(b)
	}
	if t.PendingState != "" {
		pending = string(t.PendingState)
	}
	res := tx.WithContext(ctx).Exec(`UPDATE `+r.table+` SET state = ?, pending_state = ?, progress_percent = ?,
		step = ?, attempt = ?, cancel_requested = ?, checkpoint = ?, result = ?, error = ?, start_time = ?,
		end_time = ?, progress_time = ?, updated_at = ?, updated_by = ? WHERE tenant_id = ? AND id = ?`,
		string(t.State), pending, t.ProgressPercent, t.Step, t.Attempt, t.CancelRequested, string(t.Checkpoint),
		string(t.Result), errJSON, t.StartTime, t.EndTime, t.ProgressTime, at, by, t.TenantID, t.ID)
	if res.Error != nil {
		return fmt.Errorf("lro: 更新任务 %s: %w", t.ID, db.MapError(res.Error))
	}
	if res.RowsAffected != 1 {
		return fmt.Errorf("lro: 更新任务 %s: %w", t.ID, ErrNotFound)
	}
	return nil
}

func (r pgRepo) listExpired(ctx context.Context, tx *gorm.DB, before time.Time, limit int) ([]taskRef, error) {
	return listRefs(ctx, tx, `SELECT tenant_id, id FROM `+r.table+` WHERE state IN `+terminalStates+
		` AND end_time < ? ORDER BY end_time LIMIT ?`, before, limit)
}

func (r pgRepo) listStuck(ctx context.Context, tx *gorm.DB, before time.Time, limit int) ([]taskRef, error) {
	return listRefs(ctx, tx, `SELECT tenant_id, id FROM `+r.table+` WHERE state IN `+activeStates+
		` AND progress_time < ? ORDER BY progress_time LIMIT ?`, before, limit)
}

func listRefs(ctx context.Context, tx *gorm.DB, q string, before time.Time, limit int) ([]taskRef, error) {
	rows, err := tx.WithContext(ctx).Raw(q, before, limit).Rows()
	if err != nil {
		return nil, fmt.Errorf("lro: 列出待清理的任务: %w", db.MapError(err))
	}
	defer rows.Close()
	var out []taskRef
	for rows.Next() {
		var ref taskRef
		if err := rows.Scan(&ref.tenantID, &ref.id); err != nil {
			return nil, fmt.Errorf("lro: 读取待清理的任务: %w", db.MapError(err))
		}
		out = append(out, ref)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lro: 列出待清理的任务: %w", db.MapError(err))
	}
	return out, nil
}

func (r pgRepo) deleteExpired(ctx context.Context, tx *gorm.DB, tenantID uuid.UUID, ids []uuid.UUID,
	before time.Time,
) ([]ExpiredTask, error) {
	var tasks []ExpiredTask
	err := tx.WithContext(ctx).Raw(`DELETE FROM `+r.table+` WHERE tenant_id = ? AND id = ANY(?) AND state IN `+
		terminalStates+` AND end_time < ? RETURNING id,kind`, tenantID, db.Array(ids), before).Scan(&tasks).Error
	if err != nil {
		return nil, fmt.Errorf("lro: 删除过期任务: %w", db.MapError(err))
	}
	return tasks, nil
}

// isNotFound 判断错误是否为 ErrNotFound。
func isNotFound(err error) bool { return errors.Is(err, ErrNotFound) }
