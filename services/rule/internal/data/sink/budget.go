package sink

import (
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

type (
	limit     struct{ count, size int64 }
	budgetRow struct {
		ID, ScopeKind, ScopeID                                 string
		PendingCount, PendingBytes, PublishCount, PublishBytes int64
		AvailableAt, DegradedAt                                time.Time
		IsPaused                                               bool
	}
)

func (b budgetRow) pendingLimit() limit {
	if b.ScopeKind == "TARGET" {
		return limit{4096, 64 << 20}
	}
	return limit{16384, 256 << 20}
}

func (s *Store) groupShare(tenant string) limit {
	// 槽与待发布份额在同一清单按同一比例分给租户。分母取整个组，不依赖活跃数。
	current := s.Registry[tenant]
	var slots int
	for _, r := range s.Registry {
		if r.Group == current.Group {
			slots += r.Slots
		}
	}
	if slots == 0 {
		return limit{}
	}
	return limit{50000 * int64(current.Slots) / int64(slots), (512 << 20) * int64(current.Slots) / int64(slots)}
}

func (b budgetRow) high(n, size int64, share limit) bool {
	l := b.pendingLimit()
	if (b.PendingCount+n)*5 >= l.count*4 || (b.PendingBytes+size)*5 >= l.size*4 {
		return true
	}
	return b.ScopeKind == "TENANT" && ((b.PublishCount+n)*5 >= share.count*4 || (b.PublishBytes+size)*5 >= share.size*4)
}

func (b budgetRow) admit(n, size int64, share limit, publish bool) error {
	// 共享依赖异常时依照高水位退让，决策回滚。单个目标独立用尽时才明确失败。
	if b.IsPaused || !b.DegradedAt.IsZero() && b.high(n, size, share) {
		return biz.ErrUnavailable
	}
	l := b.pendingLimit()
	if b.PendingCount+n > l.count || b.PendingBytes+size > l.size {
		return biz.ErrQuota
	}
	if publish && b.ScopeKind == "TENANT" && (b.PublishCount+n > share.count || b.PublishBytes+size > share.size) {
		return biz.ErrUnavailable
	}
	return nil
}

func lockBudgets(tx *gorm.DB, tenant, group, target string) ([]budgetRow, error) {
	var rows []budgetRow
	err := tx.Raw(`SELECT id,scope_kind,scope_id,pending_count,pending_bytes,publish_count,publish_bytes,
        available_at,degraded_at,is_paused FROM rule_sink_budget
        WHERE tenant_id=? AND group_name=? AND ((scope_kind='TENANT' AND scope_id=?)
        OR (scope_kind='TARGET' AND scope_id=?)) ORDER BY scope_kind DESC FOR UPDATE`,
		tenant, group, tenant, target).Scan(&rows).Error
	if err != nil {
		return nil, db.MapError(err)
	}
	if len(rows) != 2 || rows[0].ScopeKind != "TENANT" || rows[1].ScopeKind != "TARGET" {
		return nil, biz.ErrCorrupt
	}
	return rows, nil
}

// 在所有额度均满足后同时修改两级。释放使用同样的加锁顺序并由唯一意图行的时间戳防重。
func (s *Store) adjust(tx *gorm.DB, tenant, target string, size, delta, publish int64) error {
	rows, err := lockBudgets(tx, tenant, s.Registry[tenant].Group, target)
	if err != nil {
		return err
	}
	if delta > 0 {
		share := s.groupShare(tenant)
		for i := range rows {
			b := &rows[i]
			if err := b.admit(delta, delta*size, share, publish > 0); err != nil {
				return err
			}
		}
	}
	for i := range rows {
		b := &rows[i]
		err := updated(tx.Exec(`UPDATE rule_sink_budget SET pending_count=pending_count+?,
            pending_bytes=pending_bytes+?,publish_count=publish_count+?,publish_bytes=publish_bytes+?,
            updated_at=?,updated_by=? WHERE tenant_id=? AND id=?`,
			delta, delta*size, publish, publish*size, s.now(), system, tenant, b.ID))
		if err != nil {
			return err
		}
	}
	return nil
}
