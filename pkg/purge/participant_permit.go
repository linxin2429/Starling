package purge

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/purge/internal/pgbatch"
)

func (p *Participant) reserve(ctx context.Context, j *participantJob, s ParticipantStep) (Permit, error) {
	if j.State != "running" || j.Progress.Open != nil || j.ClearedAt != nil {
		return Permit{}, errors.New("purge: 不允许登记删除许可")
	}
	permit := Permit{
		ID: p.cfg.IDs.New(), Instance: p.instance, Round: j.Round, Store: s.Store, Object: s.Object,
		PostgresBatch: s.Settled == nil,
	}
	err := p.inApp(ctx, j.TenantID, func(ctx context.Context) error {
		tx := p.cfg.App.Conn(ctx)
		if err := lockJobTenant(tx, j.TenantID); err != nil {
			return err
		}
		if !isTenantJob(j.Job) {
			covered, err := p.TenantPurging(ctx, j.TenantID)
			if err != nil {
				return err
			}
			if covered {
				return errJobChanged
			}
		}
		j.Progress.Open = &permit
		j.Progress.Started = new(true)
		return p.updateJob(ctx, j, true)
	})
	// 结果不明确时不发送。下一轮从主库读取实际存在的许可并核实。
	if err != nil {
		return Permit{}, err
	}
	return permit, nil
}

func lockPermit(tx *gorm.DB, id uuid.UUID) (bool, error) {
	var got bool
	err := tx.Raw("SELECT pg_try_advisory_xact_lock(hashtextextended(?, 2))", id.String()).Scan(&got).Error
	return got, err
}

// 清理连接没有任务表权限。在持有事务锁期间通过独立的应用事务读回许可。
// 锁在 DELETE 提交或回滚后才释放，执行器退出或提交响应丢失不影响接管判断。
func (p *Participant) deletePG(
	ctx context.Context, j Job, target pgbatch.Target, permit Permit,
) (int64, []string, error) {
	var result pgbatch.Result
	if permit.Instance != p.instance || permit.Round != j.Round || permit.Object != target.Table {
		return 0, nil, errJobChanged
	}
	err := p.cfg.Deleter.InTx(db.WithTenant(ctx, j.TenantID.String()), func(ctx context.Context) error {
		tx := p.cfg.Deleter.Conn(ctx)
		ok, err := lockPermit(tx, permit.ID)
		if err != nil {
			return err
		}
		if !ok {
			return errJobChanged
		}
		if err := p.inApp(ctx, j.TenantID, func(ctx context.Context) error {
			current, err := p.read(ctx, "WHERE id=? AND tenant_id=?", j.ID, j.TenantID)
			if err != nil {
				return err
			}
			if current == nil || current.Progress.Open == nil || *current.Progress.Open != permit {
				return errJobChanged
			}
			return nil
		}); err != nil {
			return err
		}
		result, err = pgbatch.Delete(tx, target, p.cfg.BatchRows)
		return err
	}, db.WithMaxRetries(0))
	return result.Deleted, result.Cursor, err
}

// 接管者撤销许可与只删事务竞争同一把锁。若先撤销，随后才抵达的旧执行器读不到许可。
func (p *Participant) drain(ctx context.Context, j *participantJob) (bool, error) {
	open := j.Progress.Open
	if open == nil {
		return true, nil
	}
	if open.ID == uuid.Nil || open.Round != j.Round {
		return false, errors.New("purge: 持久化的删除许可损坏")
	}
	if open.PostgresBatch {
		var got bool
		err := p.inApp(ctx, j.TenantID, func(ctx context.Context) error {
			var err error
			got, err = lockPermit(p.cfg.App.Conn(ctx), open.ID)
			if err != nil || !got {
				return err
			}
			current := *j
			current.Progress.Open = nil
			if err := p.save(ctx, &current); err != nil {
				return err
			}
			*j = current
			return nil
		})
		return got, err
	}
	for _, s := range p.cfg.Steps[j.Scope] {
		if s.Store != open.Store || s.Object != open.Object {
			continue
		}
		ok, err := s.Settled(ctx, j.Job, *open)
		if err != nil || !ok {
			return false, err
		}
		current := *j
		current.Progress.Open = nil
		if err := p.persist(ctx, &current); err != nil {
			return false, err
		}
		*j = current
		return true, nil
	}
	return false, fmt.Errorf("purge: 找不到原许可对应的核实步骤 %q", open.Object)
}

// 租户任务创建后该租户不再发出下级许可。先逐个结清在途请求，再分批移除任务。
func (p *Participant) removeCovered(ctx context.Context, j *participantJob) (bool, error) {
	var old *participantJob
	err := p.inApp(ctx, j.TenantID, func(ctx context.Context) error {
		var err error
		old, err = p.read(ctx, `WHERE tenant_id=? AND scope<>'tenant'
			AND progress->'permit' IS NOT NULL LIMIT 1`, j.TenantID)
		return err
	})
	if err != nil {
		return false, err
	}
	if old != nil {
		if settled, err := p.drain(ctx, old); err != nil || !settled {
			return false, err
		}
	}
	empty, err := p.pruneCovered(ctx, j)
	if err == nil && !empty {
		return false, errCoveredPending
	}
	return empty, err
}

var errCoveredPending = errors.New("purge: 下级任务尚有下一页")

func (p *Participant) pruneCovered(ctx context.Context, j *participantJob) (bool, error) {
	var empty bool
	err := p.inApp(ctx, j.TenantID, func(ctx context.Context) error {
		tx := p.cfg.App.Conn(ctx)
		if err := lockJobTenant(tx, j.TenantID); err != nil {
			return err
		}
		var current bool
		if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM purge_job WHERE id=? AND tenant_id=? AND revision=?)",
			j.ID, j.TenantID, j.Revision).Scan(&current).Error; err != nil {
			return err
		}
		if !current {
			return errJobChanged
		}
		var ids []uuid.UUID
		if err := tx.Raw(`WITH b AS (SELECT id FROM purge_job WHERE tenant_id=? AND scope<>'tenant'
			AND progress->'permit' IS NULL LIMIT ? FOR UPDATE)
			DELETE FROM purge_job j USING b WHERE j.id=b.id AND j.tenant_id=? RETURNING j.id`,
			j.TenantID, p.cfg.BatchRows, j.TenantID).Scan(&ids).Error; err != nil {
			return err
		}
		if len(ids) > 0 && p.cfg.Finish != nil {
			jobs := make([]Job, len(ids))
			for i, id := range ids {
				jobs[i] = Job{ID: id, TenantID: j.TenantID}
			}
			if err := p.cfg.Finish(ctx, jobs); err != nil {
				return err
			}
		}
		return tx.Raw("SELECT NOT EXISTS(SELECT 1 FROM purge_job WHERE tenant_id=? AND scope<>'tenant')",
			j.TenantID).Scan(&empty).Error
	})
	return empty, err
}
