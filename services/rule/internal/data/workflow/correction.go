package workflow

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// RecomputeTarget 仅开放已完整结算的原聚合，不能直接指定新的范围和查询条件。
func (s *Store) RecomputeTarget(ctx context.Context, r wf.RecomputeRequest) (wf.Occurrence, error) {
	var current occurrenceRow
	err := s.transaction(ctx, r.TenantID, func(_ context.Context, tx *gorm.DB) error {
		q := tx.Raw(occurrenceSelect+`WHERE o.tenant_id=? AND o.id=? AND o.rule_id=? AND o.binding_id=?
            AND o.read_id IS NOT NULL AND o.status='SUCCEEDED' AND o.revision>0`,
			r.TenantID, r.OccurrenceID, r.RuleID, r.BindingID).Scan(&current)
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected == 0 {
			return missing()
		}
		return nil
	})
	if err != nil {
		return wf.Occurrence{}, err
	}
	return current.value()
}

func reserveCorrection(tx *gorm.DB, o wf.Occurrence, id string, at time.Time) error {
	q := tx.Exec(`INSERT INTO rule_quota(id,tenant_id,quota_type,used,created_at,updated_at)
        VALUES (?,?,'CORRECTION',1,?,?) ON CONFLICT (tenant_id,quota_type)
        DO UPDATE SET used=rule_quota.used+1,updated_at=excluded.updated_at WHERE rule_quota.used<2`,
		id, o.TenantID, at, at)
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected == 0 {
		return errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "租户更正并发已满")
	}
	return nil
}

// StartCorrection 创建独立的更正轮次。受理、配额、任务、固定页和审计共用一个事务。
func (s *Store) StartCorrection(ctx context.Context, o wf.Occurrence, r wf.RecomputeRequest) (string, error) {
	// 每次强复核都会生成新的授权 ID。只比较发起者和原始业务入参，
	// 首次受理时的授权证据仍由 startRead 单独冻结，重试不覆盖。
	request := r
	request.Grant = wf.Grant{}
	reqHash, err := checksum(request)
	if err != nil {
		return "", err
	}
	now := s.now()
	tenant, err := idgen.Parse(o.TenantID)
	if err != nil {
		return "", err
	}
	var result string
	err = s.transaction(ctx, o.TenantID, func(ctx context.Context, tx *gorm.DB) error {
		var current struct{ Revision int64 }
		err := one(tx.Raw(`SELECT revision FROM rule_occurrence WHERE tenant_id=? AND id=? AND status='SUCCEEDED'
            FOR UPDATE`, o.TenantID, o.ID).Scan(&current))
		if err != nil {
			return err
		}
		var prior struct {
			TaskID        string
			RequestDigest []byte
		}
		err = tx.Raw(`SELECT task_id,request_digest FROM rule_aggregate_read WHERE tenant_id=? AND request_id=?`,
			o.TenantID, r.RequestID).Scan(&prior).Error
		if err != nil {
			return err
		}
		if prior.TaskID != "" {
			if !bytes.Equal(prior.RequestDigest, reqHash[:]) {
				return corrupt()
			}
			result = prior.TaskID
			return nil
		}
		if current.Revision != r.ExpectedRevision || !now.Before(o.Deadline) {
			return wf.Conflict()
		}
		if err := reserveCorrection(tx, o, s.id(), now); err != nil {
			return err
		}
		o.ReadID = s.id()
		params, err := encode(map[string]string{
			"rule_id": o.RuleID, "binding_id": o.BindingID,
			"occurrence_id": o.ID, "read_id": o.ReadID,
		})
		if err != nil {
			return err
		}
		task := &lro.Task{TenantID: tenant, Kind: "recompute", CreatedBy: "user:" + r.ActorID, Params: params}
		if err := s.Tasks.Create(ctx, tx, task); err != nil {
			return err
		}
		result = task.ID.String()
		o.TaskID = result
		return s.startRead(ctx, tx, o, r, reqHash, now)
	})
	return result, err
}

func (s *Store) startRead(
	ctx context.Context, tx *gorm.DB, o wf.Occurrence, r wf.RecomputeRequest, hash [32]byte, now time.Time,
) error {
	initiator, err := encode(r.Grant)
	if err != nil {
		return err
	}
	err = one(tx.Exec(`INSERT INTO rule_aggregate_read(id,tenant_id,occurrence_id,correction,expected_revision,status,
        task_id,request_id,request_digest,initiator,actor_id,reason,deadline_at,created_at,updated_at)
        VALUES (?,?,?,true,?,'READING',?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING`,
		o.ReadID, o.TenantID, o.ID, r.ExpectedRevision, o.TaskID, r.RequestID, hash[:], initiator, r.ActorID,
		r.Reason, o.Deadline, now, now))
	if err != nil {
		return err
	}
	if err := s.createBatches(tx, o, scheduledDevices(o.ScheduleSpec), now); err != nil {
		return err
	}
	return s.auditActor(ctx, tx, r.ActorID, audit.Entry{
		TenantID: o.TenantID, Entity: "aggregate", Action: "requested",
		ResourceType: "rule.iot/RuleRecomputeTask", ResourceName: "ruleRecomputeTasks/" + o.TaskID,
	})
}

// Differences 只能读取原发起者已经完整发布的任务差异。
func (s *Store) Differences(
	ctx context.Context, tenant, task, actor, after string, limit int,
) ([]wf.Difference, error) {
	var out []wf.Difference
	err := s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		var owner struct{ ID string }
		q := tx.Raw(`SELECT id FROM rule_aggregate_read WHERE tenant_id=? AND task_id=? AND actor_id=? AND
        status='COMPLETE'`,
			tenant, task, actor).Scan(&owner)
		if q.Error != nil {
			return q.Error
		}
		if owner.ID == "" {
			return missing()
		}
		stmt := tx.Table("rule_aggregate_result").Select("difference").Where("tenant_id=? AND task_id=?", tenant, task)
		if after != "" {
			stmt = stmt.Where("object_id>?", after)
		}
		var rows []struct{ Difference []byte }
		if err := stmt.Order("object_id").Limit(limit).Scan(&rows).Error; err != nil {
			return err
		}
		out = make([]wf.Difference, len(rows))
		for i, row := range rows {
			if json.Unmarshal(row.Difference, &out[i]) != nil {
				return corrupt()
			}
		}
		return nil
	})
	return out, err
}

// RecomputeTerminal 在 LRO 终态事务中核销配额并清空不可见暂存，取消同样执行。
func (s *Store) RecomputeTerminal(_ context.Context, tx *gorm.DB, t *lro.Task, to lro.State) error {
	tenant := t.TenantID.String()
	now := s.now()
	if to != lro.StateSucceeded {
		if err := one(tx.Exec(`UPDATE rule_aggregate_read SET status='FAILED',updated_at=?
            WHERE tenant_id=? AND task_id=? AND status='READING'`, now, tenant, t.ID)); err != nil {
			return err
		}
	}
	if err := tx.Exec(`DELETE FROM rule_aggregate_batch b USING rule_aggregate_read r
        WHERE b.tenant_id=? AND r.tenant_id=b.tenant_id AND b.read_id=r.id AND r.task_id=?`, tenant,
		t.ID).Error; err != nil {
		return err
	}
	return one(tx.Exec(`UPDATE rule_quota SET used=used-1,updated_at=?
        WHERE tenant_id=? AND quota_type='CORRECTION' AND used>0`, now, tenant))
}
