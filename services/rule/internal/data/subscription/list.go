package subscription

import (
	"context"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// List 在同一快照内计算总数和页内容。所有过滤都先于排序和分页。
func (s *Store) List(ctx context.Context, q biz.ListQuery) (biz.Page, error) {
	var page biz.Page
	err := s.tx(ctx, q.Key.Tenant, false, func(_ context.Context, tx *gorm.DB) error {
		switch q.Kind {
		case "subscriptions":
			return listSubscriptions(tx, q, &page)
		case "groups":
			return s.listGroups(tx, q, &page)
		case "gaps":
			return listGaps(tx, q, &page)
		default:
			return biz.ErrInvalid
		}
	})
	if err != nil {
		return biz.Page{}, err
	}
	return page, nil
}

func listSubscriptions(tx *gorm.DB, q biz.ListQuery, page *biz.Page) error {
	sql := ` FROM rule_subscription WHERE tenant_id=? AND deleted_at IS NULL`
	args := []any{q.Key.Tenant}
	if q.Creator != "" {
		sql += " AND created_by=?"
		args = append(args, "user:"+q.Creator)
	}
	if q.State != "" {
		sql += " AND enabled=?"
		args = append(args, q.State == "ENABLED")
	}
	if err := tx.Raw("SELECT count(1)"+sql, args...).Scan(&page.Total).Error; err != nil {
		return db.MapError(err)
	}
	var rows []subscriptionRow
	query := "SELECT " + subColumns + sql + " ORDER BY created_at DESC,id DESC LIMIT ? OFFSET ?"
	if err := tx.Raw(query, append(args, q.Limit, q.Offset)...).Scan(&rows).Error; err != nil {
		return db.MapError(err)
	}
	for i := range rows {
		sub, err := rows[i].build()
		if err != nil {
			return err
		}
		page.Subscriptions = append(page.Subscriptions, sub)
	}
	return nil
}

func (s *Store) listGroups(tx *gorm.DB, q biz.ListQuery, page *biz.Page) error {
	k := q.Key
	var base biz.Snapshot
	if err := loadSubscription(tx, k, &base, s.now(), false); err != nil {
		return err
	}
	sql := `SELECT id FROM rule_subscription_group WHERE tenant_id=? AND subscription_id=? AND deleted_at IS NULL`
	args := []any{k.Tenant, k.Subscription}
	if q.Creator != "" {
		sql += " AND created_by=?"
		args = append(args, "user:"+q.Creator)
	}
	var ids []string
	if err := tx.Raw(sql+" ORDER BY created_at DESC,id DESC LIMIT 8", args...).Scan(&ids).Error; err != nil {
		return db.MapError(err)
	}
	for _, id := range ids {
		st := base
		k.Group = id
		if err := s.loadGroup(tx, biz.Query{Key: k, Method: "get"}, &st, false); err != nil {
			return err
		}
		if q.State != "" && q.State != st.State() {
			continue
		}
		page.Total++
		if int64(page.Total) > q.Offset && len(page.Groups) < int(q.Limit) {
			page.Groups = append(page.Groups, st.View())
		}
	}
	return nil
}

func listGaps(tx *gorm.DB, q biz.ListQuery, page *biz.Page) error {
	sql := `SELECT ` + gapColumns + ` FROM rule_sub_gap
        WHERE tenant_id=? AND group_id=? AND created_at>=? AND created_at<?`
	args := []any{q.Key.Tenant, q.Key.Group, q.Start, q.End}
	if !q.Before.IsZero() {
		sql += " AND (created_at,id)<(?,?)"
		args = append(args, q.Before, q.BeforeID)
	}
	var rows []gapRow
	query := sql + " ORDER BY created_at DESC,id DESC LIMIT ?"
	if err := tx.Raw(query, append(args, q.Limit)...).Scan(&rows).Error; err != nil {
		return db.MapError(err)
	}
	for i := range rows {
		page.Gaps = append(page.Gaps, rows[i].build())
	}
	return nil
}
