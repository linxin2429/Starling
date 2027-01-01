package purge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/db"
)

// 标记缺失时，旧任务不能证明零删除。单个任务串行执行，每次只允许一个未结清请求。
type jobProgress struct {
	Started          *bool                 `json:"delete_started"`
	Open             *Permit               `json:"permit,omitempty"`
	Verified         bool                  `json:"zero_deletion_verified,omitempty"`
	Counts           map[string]int64      `json:"counts,omitempty"`
	Items            []*commonv1.PurgeItem `json:"items,omitempty"`
	Markers          map[string]bool       `json:"markers,omitempty"`
	UntrustedThrough int32                 `json:"untrusted_through,omitempty"`
	Waiting          bool                  `json:"waiting,omitempty"`
	Audited          bool                  `json:"audited,omitempty"`
}

type participantJob struct {
	Job
	Pass, Attempts                     int
	State, Step, BlockedReason         string
	Cursor                             []string
	Progress                           jobProgress
	NextAttemptAt                      time.Time
	ReportedAt, ClearedAt, CompletedAt *time.Time
	Revision                           int64
}

var errJobChanged = errors.New("purge: 参与任务已被其他执行器更新")

const readJob = `SELECT id,tenant_id,scope,product_id,product_key,array_to_json(device_ids)::text AS devices,
	round,pass,state,step,cursor::text AS position,progress::text AS document,blocked_reason,
	attempts,next_attempt_at,reported_at,cleared_at,completed_at,revision FROM purge_job `

func (p *Participant) read(ctx context.Context, suffix string, args ...any) (*participantJob, error) {
	var row struct {
		ID, TenantID, ProductID                        uuid.UUID
		Scope, ProductKey, Devices, Position, Document string
		Pass, Attempts                                 int
		Round                                          int32
		State, Step, BlockedReason                     string
		NextAttemptAt                                  time.Time
		ReportedAt, ClearedAt, CompletedAt             *time.Time
		Revision                                       int64
	}
	res := p.cfg.App.Conn(ctx).Raw(readJob+suffix, args...).Scan(&row)
	if res.Error != nil || res.RowsAffected == 0 {
		return nil, res.Error
	}
	j := &participantJob{
		Job: Job{
			ID: row.ID, TenantID: row.TenantID, ProductID: row.ProductID,
			ProductKey: row.ProductKey, Round: row.Round,
		}, Pass: row.Pass, Attempts: row.Attempts, State: row.State,
		Step: row.Step, BlockedReason: row.BlockedReason, NextAttemptAt: row.NextAttemptAt, ReportedAt: row.ReportedAt,
		ClearedAt: row.ClearedAt, CompletedAt: row.CompletedAt, Revision: row.Revision,
	}
	for scope := range p.cfg.Owners {
		if jobRoute(scope).name == row.Scope {
			j.Scope = scope
		}
	}
	if j.Scope == 0 || !validJobIDs(j.ID, j.TenantID) {
		return nil, errors.New("purge: 任务范围或编号无效")
	}
	if err := json.Unmarshal([]byte(row.Devices), &j.DeviceIDs); err != nil {
		return nil, err
	}
	if row.Position != "{}" {
		if err := json.Unmarshal([]byte(row.Position), &j.Cursor); err != nil {
			return nil, err
		}
	}
	if err := json.Unmarshal([]byte(row.Document), &j.Progress); err != nil {
		return nil, err
	}
	return j, nil
}

func (p *Participant) inApp(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error {
	return p.cfg.App.InTx(db.WithTenant(ctx, tenant.String()), fn, db.WithMaxRetries(0))
}

func lockJobTenant(tx *gorm.DB, tenant uuid.UUID) error {
	return tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?, 1))", tenant.String()).Error
}

// TenantPurging 供会重建租户数据的消费事务检查。已完成但尚未过期的任务仍禁止写入。
func (p *Participant) TenantPurging(ctx context.Context, tenant uuid.UUID) (bool, error) {
	var found bool
	if tenant == uuid.Nil {
		return false, db.ErrInvalidTenant
	}
	err := p.inApp(ctx, tenant, func(ctx context.Context) error {
		return p.cfg.App.Conn(ctx).Raw(
			"SELECT EXISTS(SELECT 1 FROM purge_job WHERE tenant_id=? AND scope='tenant')", tenant).Scan(&found).Error
	})
	return found, err
}

func (p *Participant) insert(ctx context.Context, job Job) error {
	r := jobRoute(job.Scope)
	return p.cfg.App.Conn(ctx).Exec(`INSERT INTO purge_job
		(id,orchestrator,scope,tenant_id,product_id,product_key,device_ids,round,state,step,progress,next_attempt_at)
		VALUES (?,?,?,?,NULLIF(?::uuid,?::uuid),?,?::uuid[],?,'running','start','{"delete_started":false}',?)`,
		job.ID, r.owner, r.name, job.TenantID, job.ProductID, uuid.Nil, job.ProductKey, db.Array(job.DeviceIDs),
		job.Round, p.cfg.Clock.Now()).Error
}

func (p *Participant) save(ctx context.Context, j *participantJob) error {
	return p.updateJob(ctx, j, false)
}

func (p *Participant) updateJob(ctx context.Context, j *participantJob, register bool) error {
	document, err := json.Marshal(j.Progress)
	if err != nil {
		return err
	}
	position, err := json.Marshal(j.Cursor)
	if err != nil {
		return err
	}
	tx := p.cfg.App.Conn(ctx)
	res := tx.Exec(`UPDATE purge_job SET round=?,pass=?,state=?,step=?,cursor=?::jsonb,progress=?::jsonb,
		blocked_reason=?,attempts=?,next_attempt_at=?,reported_at=?,cleared_at=?,completed_at=?,revision=revision+1
		WHERE id=? AND tenant_id=? AND revision=? AND (NOT ? OR
			(round=? AND state IN ('running','verifying') AND progress->'permit' IS NULL))`,
		j.Round, j.Pass, j.State, j.Step, string(position), string(document), j.BlockedReason, j.Attempts,
		j.NextAttemptAt, j.ReportedAt, j.ClearedAt, j.CompletedAt, j.ID, j.TenantID, j.Revision, register, j.Round)
	if res.Error != nil {
		return fmt.Errorf("purge: 保存任务: %w", res.Error)
	}
	if res.RowsAffected != 1 {
		return errJobChanged
	}
	j.Revision++
	return nil
}

func (p *Participant) persist(ctx context.Context, j *participantJob) error {
	return p.inApp(ctx, j.TenantID, func(ctx context.Context) error { return p.save(ctx, j) })
}

func (p *Participant) forget(ctx context.Context, j *participantJob) error {
	if j.Progress.Open != nil {
		return errors.New("purge: 不得移除有未结清许可的任务")
	}
	return p.inApp(ctx, j.TenantID, func(ctx context.Context) error {
		r := p.cfg.App.Conn(ctx).Exec(`DELETE FROM purge_job WHERE id=? AND tenant_id=? AND revision=?`,
			j.ID, j.TenantID, j.Revision)
		if r.Error != nil {
			return r.Error
		}
		if r.RowsAffected != 1 {
			return errJobChanged
		}
		if p.cfg.Finish != nil {
			return p.cfg.Finish(ctx, []Job{j.Job})
		}
		return nil
	})
}

func (p *Participant) expireJobs(ctx context.Context) error {
	return p.cfg.App.InTx(ctx, func(ctx context.Context) error {
		return p.cfg.App.Conn(ctx).Exec(`WITH expired AS (
			SELECT id FROM purge_job WHERE state='done' AND completed_at<? ORDER BY completed_at LIMIT ?
			FOR UPDATE SKIP LOCKED)
			DELETE FROM purge_job j USING expired e WHERE j.id=e.id`,
			p.cfg.Clock.Now().Add(-p.cfg.RunRetention), p.cfg.BatchRows).Error
	}, db.TenantOptional())
}
