package data

import (
	"bytes"
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

const system = "system:rule"

// Ensure 初始化空目录的水位，防止尚无规则的租户绕过未来切换上界。
func (s *Store) Ensure(ctx context.Context, tenant string) error {
	return s.InTx(ctx, tenant, func(ctx context.Context) error {
		now := s.now()
		return db.MapError(s.DB.Conn(ctx).Exec(`INSERT INTO rule_catalog
   (id,tenant_id,generation,scope_seq,scope_ready,covered_before,last_cutover,
    lease_owner,lease_until,fence,created_at,updated_at,created_by,updated_by)
   VALUES(?,?,0,0,FALSE,?,'epoch','',?,0,?,?,?,?) ON CONFLICT (tenant_id) DO NOTHING`,
			idgen.New(), tenant, now, now, now, now, system, system).Error)
	})
}

// Tenants 在只读平台连接枚举租户 ID，不读取设备、版本或状态列。
func (s *Store) Tenants(ctx context.Context, after string, limit int) ([]string, error) {
	return s.Directory.Tenants(ctx, after, limit)
}

const markSQL = `SELECT tenant_id,generation,scope_seq,scope_ready AS ready,checked_at,
 covered_before,scope_covered_before,last_cutover,lease_owner AS owner,lease_until,fence
 FROM rule_catalog WHERE tenant_id=?`

// Mark 可在发布事务中锁定目录，分配唯一的下一代和生效时刻。
func (s *Store) Mark(ctx context.Context, tenant string, lock bool) (catalog.Mark, error) {
	var out catalog.Mark
	suffix := ""
	if lock {
		suffix = " FOR UPDATE"
	}
	err := s.InTx(ctx, tenant, func(ctx context.Context) error {
		return found(s.DB.Conn(ctx).Raw(markSQL+suffix, tenant).Scan(&out))
	})
	return out, err
}

// Guard 在工作流提交前保留共享锁，发布和信号序列封闭必须在它之后。
func (s *Store) Guard(ctx context.Context, tenant string, entries []workflow.Binding) error {
	tx, ok := s.DB.Tx(ctx)
	if !ok {
		return catalog.ErrConflict
	}
	var m catalog.Mark
	if err := found(tx.Raw(markSQL+" FOR SHARE", tenant).Scan(&m)); err != nil {
		return err
	}
	for i := range entries {
		b := &entries[i]
		if b.TenantID != tenant || m.Generation != b.CatalogGeneration || b.ScopeRevision != m.ScopeSeq {
			return catalog.ErrConflict
		}
		if b.PolicyID != "" {
			var revision int64
			if err := found(tx.Raw(`SELECT active_revision FROM rule_signal_head WHERE tenant_id=?
    AND policy_id=? AND enabled AND NOT EXISTS(
    SELECT 1 FROM rule_release r WHERE r.tenant_id=? AND r.policy_id=? AND r.state='COMMITTED'
    AND r.previous_revision IS NULL AND r.effective_at<=?) FOR SHARE`,
				tenant, b.PolicyID, tenant, b.PolicyID, s.now()).Scan(&revision)); err != nil {
				return err
			}
			if revision != b.PolicyRevision {
				return catalog.ErrConflict
			}
		}
	}
	return nil
}

// Cover 对同一代已编译索引授予严格上界，并将编译摘要和本副本租约原子写入。
func (s *Store) Cover(ctx context.Context, m catalog.Mark, replica string, digest [32]byte) (catalog.Mark, error) {
	var out catalog.Mark
	err := s.InTx(ctx, m.TenantID, func(ctx context.Context) error {
		current, err := s.Mark(ctx, m.TenantID, true)
		if err != nil {
			return err
		}
		if current.Generation != m.Generation || current.ScopeSeq != m.ScopeSeq {
			return catalog.ErrConflict
		}
		now := s.now()
		upper := now.Add(3 * time.Second)
		if upper.Before(current.CoveredBefore) {
			upper = current.CoveredBefore
		}
		// 无范围依赖的调用可续期目录，但不能使已失去连续证明的区间重新可信。
		if current.Ready && !now.Before(current.CheckedAt) && now.Sub(current.CheckedAt) < 10*time.Second &&
			upper.After(current.ScopeCoveredBefore) {
			current.ScopeCoveredBefore = upper
		}
		tx := s.DB.Conn(ctx)
		if err := changed(tx.Exec(`UPDATE rule_catalog SET covered_before=?,scope_covered_before=?,
    updated_at=?,updated_by=?
    WHERE tenant_id=?`, upper, current.ScopeCoveredBefore, now, system, m.TenantID)); err != nil {
			return err
		}
		out = current
		out.CoveredBefore = upper
		return changed(tx.Exec(
			`INSERT INTO rule_replica
   (id,tenant_id,replica_id,generation,digest,lease_until,created_at,updated_at,created_by,updated_by)
   VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,replica_id) DO UPDATE SET generation=excluded.generation,
    digest=excluded.digest,lease_until=excluded.lease_until,updated_at=excluded.updated_at,
     updated_by=excluded.updated_by`,
			idgen.New(),
			m.TenantID,
			replica,
			m.Generation,
			digest[:],
			now.Add(5*time.Second),
			now,
			now,
			system,
			system,
		))
	})
	return out, err
}

// Ready 严格比较全部未过期副本的摘要。零副本不能切换。
func (s *Store) Ready(ctx context.Context, r catalog.Release, digest [32]byte) (bool, error) {
	var rows []struct {
		Generation int64
		Digest     []byte
	}
	tx := s.DB.Conn(ctx)
	q := tx.Raw("SELECT generation,digest FROM rule_replica WHERE tenant_id=? AND lease_until>?",
		r.TenantID, s.now()).Scan(&rows)
	if q.Error != nil {
		return false, db.MapError(q.Error)
	}
	var count int64
	m, err := s.Mark(ctx, r.TenantID, false)
	if err != nil {
		return false, err
	}
	for _, v := range rows {
		if v.Generation == m.Generation && bytes.Equal(v.Digest, digest[:]) {
			count++
		}
	}
	result := tx.Exec(`UPDATE rule_release SET ready_count=?,updated_at=?,updated_by=?
   WHERE tenant_id=? AND task_id=? AND state='PREPARING'`, count, s.now(), system, r.TenantID, r.TaskID)
	if result.Error != nil {
		return false, db.MapError(result.Error)
	}
	if result.RowsAffected != int64(r.Control.Followers+1) {
		return false, catalog.ErrConflict
	}
	return count > 0 && count == int64(len(rows)), nil
}
