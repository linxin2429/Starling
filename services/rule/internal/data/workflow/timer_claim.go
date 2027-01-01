package workflow

import (
	"context"
	"time"

	"gorm.io/gorm"

	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// ClaimTimers 按操作批量领取，同一等待各代的处理相互隔离。
func (s *Store) ClaimTimers(ctx context.Context, tenant, op string, limit int) ([]wf.Wake, error) {
	if limit < 1 {
		return nil, nil
	}
	var rows []wf.Wake
	at := s.now()
	err := s.claimTransaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		rows = nil
		return tx.Raw(`WITH chosen AS (
                SELECT i.id FROM rule_timer_intent i JOIN rule_wait w
                  ON w.tenant_id=i.tenant_id AND w.id=i.wait_id AND w.generation=i.generation
                WHERE i.tenant_id=? AND i.operation=? AND i.next_attempt_at<=?
                  AND (i.lease_until IS NULL OR i.lease_until<=?)
                  AND (w.status NOT IN ('BLOCKED','SETTLED','CANCELED') OR i.operation='CANCEL')
                ORDER BY i.next_attempt_at,i.id LIMIT ? FOR UPDATE OF i SKIP LOCKED
            ), leased AS (
                UPDATE rule_timer_intent i SET lease=i.lease+1,lease_until=?,updated_at=?
                FROM chosen c WHERE i.tenant_id=? AND i.id=c.id
                RETURNING i.tenant_id,i.id,i.operation,i.wait_id,i.lease,i.next_attempt_at,i.source_cut,
                  i.source_raw_cut,i.source_log_cut
            ) SELECT `+waitColumns+`,w.tenant_id,w.rule_id,w.device_id,w.product_id,w.source,
              i.operation,i.id AS intent_id,i.lease,w.payload,COALESCE(i.source_cut,0) AS source_cut,
              i.source_raw_cut,i.source_log_cut FROM leased i
            JOIN rule_wait w ON w.tenant_id=i.tenant_id AND w.id=i.wait_id
            ORDER BY i.next_attempt_at,i.id`, tenant, op, at, at, min(500, limit), at.Add(leaseDuration), at,
			tenant).Scan(&rows).Error
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// ApplyTimer 只有原租约和等待代仍然有效才采用回包。先到的通知必须与权威 fire_id 对照。
func (s *Store) ApplyTimer(
	ctx context.Context, w wf.Wake, p wf.TimerProof, requested, reason string, retryAt time.Time,
) error {
	now := s.now()
	var expired bool
	err := s.transaction(ctx, w.TenantID, func(_ context.Context, tx *gorm.DB) error {
		// 整个事务可能重试，必须重新计算本次采纳的状态与计数。
		status, next := requested, retryAt
		expired = false
		var saved struct {
			Generation         int64
			NotifiedID, Status string
		}
		err := one(tx.Raw("SELECT generation,notified_id,status FROM rule_wait WHERE tenant_id=? AND id=? FOR UPDATE",
			w.TenantID, w.ID).Scan(&saved))
		if err != nil {
			return err
		}
		if saved.Generation != w.Generation || !timerResponseOpen(saved.Status, w.Operation) {
			return nil
		}
		if err := finishLease(tx, w, now); err != nil {
			return err
		}
		fire, op := w.FireID, status
		switch status {
		case wf.Registered:
			fire = p.FireID
			status, op, next = registration(saved.NotifiedID, fire, next, now)
		case wf.Settle:
			fire = p.FireID
		default:
		}
		if err := closeSiblings(tx, w, status, now); err != nil {
			return err
		}
		err = one(tx.Exec(`UPDATE rule_wait SET status=?,reason=?,fire_id=?,updated_at=?
            WHERE tenant_id=? AND id=? AND generation=?`, status, reason, nullID(fire), now, w.TenantID, w.ID,
			w.Generation))
		if err != nil {
			return err
		}
		if next.IsZero() {
			expired = status == wf.Blocked && reason == wf.TimerProofExpired
			return nil
		}
		return s.enqueueTimer(tx, w.TenantID, w.ID, w.Generation, op, next)
	})
	// 提交后才计数，重复回包和回滚不计入。
	if err == nil && expired {
		s.Metrics.Blocked(ctx, observe.TimerProofExpired)
	}
	return err
}

func timerResponseOpen(status, operation string) bool {
	if status == wf.Settle || status == wf.Canceled {
		return operation == wf.Cancel
	}
	return !completedWait(status)
}

func finishLease(tx *gorm.DB, w wf.Wake, at time.Time) error {
	return one(tx.Exec(`UPDATE rule_timer_intent SET next_attempt_at=NULL,lease_until=NULL,updated_at=?
        WHERE tenant_id=? AND id=? AND wait_id=? AND generation=? AND lease=? AND lease_until>?`,
		at, w.TenantID, w.IntentID, w.ID, w.Generation, w.Lease, at))
}

func consumeWake(tx *gorm.DB, w wf.Wake, at time.Time) error {
	err := one(tx.Exec(`UPDATE rule_wait SET status='SETTLED',updated_at=? WHERE tenant_id=? AND id=?
        AND status IN ('SETTLE','ACTIVATE') AND generation=? AND fire_id=? AND fire_at=?`,
		at, w.TenantID, w.ID, w.Generation, w.FireID, w.FireAt))
	if err != nil {
		return err
	}
	if err := finishLease(tx, w, at); err != nil {
		return err
	}
	return closeTimers(tx, w.TenantID, w.ID, w.Generation, at)
}

// FinishDelay 只为原动作创建一次完成证据，由原执行游标恢复后续分支。
func (s *Store) FinishDelay(ctx context.Context, w wf.Wake) error {
	now := s.now()
	return s.transaction(ctx, w.TenantID, func(_ context.Context, tx *gorm.DB) error {
		if err := consumeWake(tx, w, now); err != nil {
			return err
		}
		r := wf.Result{Status: wf.Succeeded, DownstreamID: w.ID, Revision: w.Generation, CompletedAt: w.FireAt}
		digest, err := checksum(r)
		if err != nil {
			return err
		}
		return s.feedback(tx, wf.Feedback{
			TenantID: w.TenantID, Kind: "DELAY", ActionID: w.ActionID, MID: w.FireID, Result: r, Digest: digest,
		}, now)
	})
}

func registration(notified, fire string, next, now time.Time) (string, string, time.Time) {
	switch notified {
	case "":
		return wf.Registered, wf.Lookup, next
	case fire:
		return wf.Settle, wf.Settle, now
	default:
		return wf.Lookup, wf.Lookup, now
	}
}

// 同代提前通知、登记响应、主动核查可能并发。已有结算证明时撤回落后的登记与核查租约。
func closeSiblings(tx *gorm.DB, w wf.Wake, status string, now time.Time) error {
	switch status {
	case wf.Blocked, wf.Canceled:
		return closeTimers(tx, w.TenantID, w.ID, w.Generation, now)
	case wf.Settle:
		return tx.Exec(`UPDATE rule_timer_intent SET next_attempt_at=NULL,lease_until=NULL,updated_at=?
   WHERE tenant_id=? AND wait_id=? AND generation=? AND operation IN ('REGISTER','LOOKUP')`,
			now, w.TenantID, w.ID, w.Generation).Error
	default:
		return nil
	}
}
