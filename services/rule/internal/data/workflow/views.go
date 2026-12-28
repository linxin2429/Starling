package workflow

import (
	"context"
	"encoding/json/v2"
	"time"

	"gorm.io/gorm"

	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type executionRow struct {
	InputID                                               string
	FrameCipher                                           []byte
	ID, TenantID, RuleID, BindingID, VersionID, ReleaseID string
	InputMid, RootMid, CausationMid, SourceKind           string
	ObjectType, ObjectID, Status, Reason, ArchiveStatus   string
	Hop                                                   int32
	Revision, BindingRevision                             int64
	CreatedAt, UpdatedAt, Deadline, CompletedAt           time.Time
	ActionCount, FailedCount                              int
	Restricted                                            bool
	Trace, CursorCipher                                   []byte
}

const executionColumns = `e.id,e.tenant_id,e.rule_id,e.binding_id,e.version_id,e.release_id,e.input_mid,e.root_mid,
    e.causation_mid,e.source_kind,e.object_type,e.object_id,e.status,e.reason,e.hop,e.revision,e.binding_revision,
    e.created_at,e.updated_at,e.deadline_at AS deadline,e.completed_at,e.action_count,e.failed_count,e.restricted,
        e.trace`

func (r executionRow) view() (wf.ExecutionView, error) {
	v := wf.ExecutionView{
		ID: r.ID, TenantID: r.TenantID, RuleID: r.RuleID, BindingID: r.BindingID, VersionID: r.VersionID,
		ReleaseID: r.ReleaseID,
		InputMID:  r.InputMid, RootMID: r.RootMid, CausationMID: r.CausationMid, SourceKind: r.SourceKind,
		ObjectType: r.ObjectType,
		ObjectID:   r.ObjectID, Status: r.Status, Reason: r.Reason, ArchiveStatus: r.ArchiveStatus, Hop: r.Hop,
		Revision: r.Revision, BindingRevision: r.BindingRevision, CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
		Deadline: r.Deadline, CompletedAt: r.CompletedAt, ActionCount: r.ActionCount, FailedCount: r.FailedCount,
		Restricted: r.Restricted,
	}
	if err := json.Unmarshal(r.Trace, &v.Trace); err != nil {
		return wf.ExecutionView{}, corrupt()
	}
	return v, nil
}

func scopeFilter(stmt *gorm.DB, q wf.Query) *gorm.DB {
	stmt = stmt.Where("e.tenant_id=?", q.TenantID)
	if !q.All {
		stmt = stmt.Where("NOT e.restricted AND e.object_type='DEVICE' AND e.object_id IN ?", q.DeviceIDs)
	}
	for _, filter := range []struct{ expr, value string }{
		{"e.id=?", q.ExecutionID},
		{"e.rule_id=?", q.RuleID},
		{"e.binding_id=?", q.BindingID},
		{"e.version_id=?", q.VersionID},
		{"e.input_mid=?", q.InputMID},
		{"e.root_mid=?", q.RootMID},
		{"e.object_id=?", q.ObjectID},
	} {
		if filter.value != "" {
			stmt = stmt.Where(filter.expr, filter.value)
		}
	}
	return stmt
}

func filters(stmt *gorm.DB, q wf.Query, alias string) *gorm.DB {
	if q.Status != "" {
		stmt = stmt.Where(alias+".status=?", q.Status)
	}
	if q.AfterID != "" {
		stmt = stmt.Where(alias+".id>?", q.AfterID)
	}
	if !q.Start.IsZero() {
		stmt = stmt.Where(alias+".created_at>=?", q.Start)
	}
	if !q.End.IsZero() {
		stmt = stmt.Where(alias+".created_at<?", q.End)
	}
	return stmt.Order(alias + ".id ASC").Limit(q.Limit)
}

func executions(tx *gorm.DB, q wf.Query, input string) ([]wf.ExecutionView, error) {
	stmt := tx.Table("rule_execution e").Select(executionColumns + ", ar.status AS archive_status").
		Joins(
			`LEFT JOIN rule_archive_pending ar ON ar.tenant_id=e.tenant_id AND ar.execution_id=e.id AND
        ar.execution_revision=e.revision`,
		)
	if input != "" {
		stmt = stmt.Where("e.input_id=?", input)
	}
	var rows []executionRow
	if err := filters(scopeFilter(stmt, q), q, "e").Scan(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]wf.ExecutionView, len(rows))
	for i := range rows {
		r := rows[i]
		v, err := r.view()
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// ListExecutions 在执行记录与对应归档修订之间做只读关联。
func (s *Store) ListExecutions(ctx context.Context, q wf.Query) ([]wf.ExecutionView, error) {
	var rows []wf.ExecutionView
	err := s.transaction(ctx, q.TenantID, func(_ context.Context, tx *gorm.DB) error {
		var err error
		rows, err = executions(tx, q, "")
		return err
	})
	return rows, err
}

const actionColumns = `a.id,a.execution_id,a.node_id,a.kind,a.step_path,a.status,a.reason,a.revision,a.downstream_id,
    a.downstream_revision,a.attempts,a.created_at,a.updated_at,a.deadline_at AS deadline,a.accepted_at,a.completed_at,
    a.gate_satisfied_at,a.retryable`

// ListActions 强制通过所属执行的对象范围过滤。
func (s *Store) ListActions(ctx context.Context, q wf.Query) ([]wf.ActionView, error) {
	var rows []wf.ActionView
	err := s.transaction(ctx, q.TenantID, func(_ context.Context, tx *gorm.DB) error {
		stmt := tx.Table("rule_action a").Select(actionColumns).
			Joins(
				"JOIN rule_execution e ON a.tenant_id=e.tenant_id AND a.execution_id=e.id").Where("a.tenant_id=?",
			q.TenantID,
		)
		if q.ActionID != "" {
			stmt = stmt.Where("a.id=?", q.ActionID)
		}
		return filters(scopeFilter(stmt, q), q, "a").Scan(&rows).Error
	})
	return rows, err
}

const waitColumns = `w.id,w.binding_id,w.object_type,w.object_id,w.state_epoch,w.node_id,w.action_id,w.kind,
    w.status,w.fire_id,w.generation,w.fire_at,w.created_at,w.updated_at`

// ListWaits 仅返回当前版本证据和已授权对象的定位。
func (s *Store) ListWaits(ctx context.Context, q wf.Query) ([]wf.WaitView, error) {
	var rows []wf.WaitView
	err := s.transaction(ctx, q.TenantID, func(_ context.Context, tx *gorm.DB) error {
		stmt := tx.Table("rule_wait w").Select(waitColumns).
			Where("w.tenant_id=? AND w.rule_id=? AND w.binding_id=?", q.TenantID, q.RuleID, q.BindingID)
		if q.ObjectID != "" {
			stmt = stmt.Where("w.object_id=?", q.ObjectID)
		}
		if !q.All {
			stmt = stmt.Where("w.object_type='DEVICE' AND w.object_id IN ?", q.DeviceIDs).
				Where(`NOT EXISTS(SELECT 1 FROM rule_action a JOIN rule_execution e ON e.tenant_id=a.tenant_id AND
        e.id=a.execution_id
                    WHERE a.tenant_id=w.tenant_id AND a.id=w.action_id AND e.restricted)`)
		}
		return filters(stmt, q, "w").Scan(&rows).Error
	})
	return rows, err
}
