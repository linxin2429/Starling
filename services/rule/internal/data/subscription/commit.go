package subscription

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"maps"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/quota"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// Commit 先尝试查重，再按预算、头、组、游标和位置的固定顺序锁定。任何错误都不返回临时结果。
func (s *Store) Commit(ctx context.Context, c biz.Command,
	apply func(*biz.Snapshot) (biz.Reply, error),
) (biz.Reply, error) {
	// 限额不进入请求摘要，调整套餐后同一请求仍能读回原结果。
	var limit int64
	var readErr error
	if c.Method == "create_subscription" {
		limit, readErr = s.TenantLimit(ctx, c.Key.Tenant, quota.SubscriptionsPerTenant)
	}
	var out biz.Reply
	err := s.tx(ctx, c.Key.Tenant, true, func(ctx context.Context, tx *gorm.DB) error {
		out = biz.Reply{}
		now := s.now()
		duplicate, err := request(tx, c, &out, now)
		if err != nil || duplicate {
			return err
		}
		if readErr != nil {
			return readErr
		}
		if err := checkBudget(tx, c, now, limit); err != nil {
			return err
		}
		out, err = s.applyChange(ctx, tx, c, now, apply)
		return err
	})
	if err != nil {
		if limit > 0 && errorx.IsReason(err, errorx.ReasonQuotaExceeded) {
			s.Metrics.QuotaRejected(ctx, quota.SubscriptionsPerTenant)
		}
		return biz.Reply{}, err
	}
	return out, nil
}

func (s *Store) applyChange(ctx context.Context, tx *gorm.DB, c biz.Command, now time.Time,
	apply func(*biz.Snapshot) (biz.Reply, error),
) (biz.Reply, error) {
	st, err := s.load(ctx, tx, c.Query, true)
	if err != nil {
		return biz.Reply{}, err
	}
	old := *st
	old.Leases = maps.Clone(st.Leases)
	old.Gaps = slices.Clone(st.Gaps)
	out, err := apply(st)
	if err != nil {
		return biz.Reply{}, err
	}
	change := transition{
		cmd: c, old: &old, next: st, reply: &out,
		now: s.now(), by: actor(c.Actor), ref: c.RequestID,
	}
	if change.ref == "" {
		change.ref = newID(now)
	}
	if err := s.persist(tx, &change); err != nil {
		return biz.Reply{}, err
	}
	if err := s.record(ctx, tx, &change); err != nil {
		return biz.Reply{}, err
	}
	if err := finish(tx, c, &out); err != nil {
		return biz.Reply{}, err
	}
	return out, nil
}

type transition struct {
	cmd       biz.Command
	old, next *biz.Snapshot
	reply     *biz.Reply
	now       time.Time
	by, ref   string
}

func (s *Store) persist(tx *gorm.DB, tr *transition) error {
	switch tr.cmd.Method {
	case "create_subscription":
		return s.createSubscription(tx, tr)
	case "update_subscription", "enable", "disable", "delete_subscription":
		return s.updateSubscription(tx, tr)
	case "create_group":
		return createGroup(tx, tr)
	case "issue_ticket":
		return issue(tx, tr)
	case "open":
		return redeem(tx, tr)
	default:
		return saveGroup(tx, tr)
	}
}

func request(tx *gorm.DB, c biz.Command, out *biz.Reply, now time.Time) (bool, error) {
	if c.RequestID == "" {
		return false, nil
	}
	key := "rule/sub/" + c.Key.Tenant + "/" + c.Method + "/" + c.RequestID
	var held bool
	if err := tx.Raw("SELECT pg_try_advisory_xact_lock(hashtextextended(?, 1))", key).Scan(&held).Error; err != nil {
		return false, db.MapError(err)
	}
	if !held {
		return false, biz.ErrConflict.WithMetadata("in_progress", "true")
	}
	if c.Fingerprint == (biz.Hash{}) {
		return false, biz.ErrInvalid
	}
	body, err := encode(&c)
	if err != nil {
		return false, err
	}
	hash := sha256.Sum256([]byte(body))
	err = tx.Exec(`DELETE FROM rule_sub_request WHERE tenant_id=? AND method=? AND request_id=? AND created_at<=?`,
		c.Key.Tenant, c.Method, c.RequestID, now.Add(-24*time.Hour)).Error
	if err != nil {
		return false, db.MapError(err)
	}
	var row struct {
		RequestHash []byte
		Result      string
	}
	q := tx.Raw(`SELECT request_hash,COALESCE(result::text,'') AS result FROM rule_sub_request
        WHERE tenant_id=? AND method=? AND request_id=?`, c.Key.Tenant, c.Method, c.RequestID).Scan(&row)
	if q.Error != nil {
		return false, db.MapError(q.Error)
	}
	if q.RowsAffected > 0 {
		if subtle.ConstantTimeCompare(hash[:], row.RequestHash) != 1 {
			return false, biz.ErrInvalid
		}
		if c.Secret() {
			return false, biz.ErrConflict.WithMetadata("completed_not_replayable", "true")
		}
		return true, decode(row.Result, out)
	}
	by := actor(c.Actor)
	return false, db.MapError(tx.Exec(`INSERT INTO rule_sub_request
        (id,tenant_id,method,request_id,request_hash,created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?,?,?,?)`, newID(now), c.Key.Tenant, c.Method, c.RequestID, hash[:], now, now, by, by).Error)
}

func finish(tx *gorm.DB, c biz.Command, out *biz.Reply) error {
	if c.RequestID == "" || c.Secret() {
		return nil
	}
	result, err := encode(out)
	if err != nil {
		return err
	}
	return cas(tx.Exec(`UPDATE rule_sub_request SET result=?::jsonb
        WHERE tenant_id=? AND method=? AND request_id=?`, result, c.Key.Tenant, c.Method, c.RequestID))
}
