package subscription

import (
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// loadImpact 只计本次收缩新增的损失。预览和变更使用相同查询，变更持有订阅头锁。
func loadImpact(tx *gorm.DB, q biz.Query, st *biz.Snapshot, now time.Time) error {
	k, r := q.Key, q.Retention
	if q.Method == "update_subscription" {
		if r.Count == 0 {
			r.Count = st.Sub.Retention.Count
		}
		if r.Duration == 0 {
			r.Duration = st.Sub.Retention.Duration
		}
		if !r.Reduced(st.Sub.Retention) {
			return nil
		}
	}
	if !r.Valid() {
		return biz.ErrInvalid
	}
	st.Impact.AsOf = now
	type row struct {
		GroupID           string
		Affected, Through int64
	}
	var rows []row
	err := tx.Raw(`WITH lost AS MATERIALIZED (
            SELECT position FROM rule_sub_entry
            WHERE tenant_id=? AND subscription_id=? AND position>=? AND expire_at>? AND state<>'MISSING'
            AND (position<? OR created_at<=?)
        ), groups AS (
            SELECT g.id,c.generation,c.committed FROM rule_subscription_group g
            JOIN rule_group_cursor c ON c.tenant_id=g.tenant_id AND c.group_id=g.id
            WHERE g.tenant_id=? AND g.subscription_id=? AND g.deleted_at IS NULL
        )
        SELECT COALESCE(g.id::text,'') AS group_id,count(l.position) AS affected,
            COALESCE((SELECT max(position) FROM lost),0) AS through
        FROM (SELECT id,generation,committed FROM groups UNION ALL SELECT NULL,0,0) g
        LEFT JOIN lost l ON l.position>g.committed AND NOT EXISTS (
            SELECT 1 FROM rule_sub_lease a WHERE a.tenant_id=? AND a.group_id=g.id
            AND a.generation=g.generation AND a.position=l.position AND a.acked_at IS NOT NULL)
        GROUP BY g.id ORDER BY g.id`, k.Tenant, k.Subscription, st.Head.Floor, now, r.Floor(st.Head),
		now.Add(-r.Duration), k.Tenant, k.Subscription, k.Tenant).Scan(&rows).Error
	if err != nil {
		return db.MapError(err)
	}
	for _, r := range rows {
		st.Impact.Through = r.Through
		if r.GroupID != "" {
			st.Impact.Impacts = append(st.Impact.Impacts, biz.RetentionImpact{Group: r.GroupID, Count: r.Affected})
		}
	}
	return nil
}
