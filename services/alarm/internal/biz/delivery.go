package biz

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

const notificationMembers = "notification"

// Authorization 包含 notify 从原始调用经规范化得到的固定摘要，不信任外部提供的用户或对象。
type Authorization struct {
	TenantID, ID, ActionID, RouteID string
	Revision                        int64
	Digest                          []byte
}

func (e *Engine) notification(ctx context.Context, tenant, id string) (Notification, error) {
	return e.read(ctx, tenant, func(ctx context.Context) (Notification, error) {
		return e.Store.Notification(ctx, id, Unlocked)
	})
}

// CheckAuthorization 逐项核查一份已签出通知的全部原成员，不向 notify 发起循环查询。
func (e *Engine) CheckAuthorization(ctx context.Context, req Authorization) (bool, time.Time, error) {
	permit, err := e.CheckDispatch(ctx, req)
	return permit.Allowed, permit.ValidUntil, err
}

// Permit 只在通过原意图核验后签出归并元数据，不采信模板变量或业务键的分组声明。
type Permit struct {
	Allowed, Storm                     bool
	ValidUntil                         time.Time
	EventType, MergeScope, OriginalMid string
}

// CheckDispatch 返回获准通知的原始策略、处置阶段和是否参加风暴桶。
func (e *Engine) CheckDispatch(ctx context.Context, req Authorization) (Permit, error) {
	n, err := e.notification(ctx, req.TenantID, req.ID)
	if err != nil {
		return Permit{}, err
	}
	if !n.Authorizes(req.ActionID, req.RouteID, req.Revision, req.Digest, time.Time{}) {
		return Permit{}, ErrNotFound
	}
	if !e.now().Before(n.ExpiresAt) || !e.Config.Notify || !e.enabled(req.TenantID) {
		return Permit{}, nil
	}
	s, err := e.selectMembers(ctx, Work{TenantID: req.TenantID, Kind: notificationMembers, TargetID: req.ID})
	if err != nil {
		return Permit{}, err
	}
	if int64(len(s.refs)) != n.Count || len(s.refs) == 0 {
		return Permit{}, ErrHistory
	}
	if err := e.confirmMembers(ctx, &s); err != nil {
		return Permit{}, err
	}
	valid := minTime(s.until, minTime(n.ExpiresAt, e.now().Add(time.Second)))
	allowed, until, err := e.permissionAtCommit(ctx, n, s, valid)
	if err != nil || !allowed {
		return Permit{}, err
	}
	return n.permit(s.v, until)
}

func notificationID(value string) bool {
	id, err := idgen.Parse(value)
	return err == nil && id.Version() == 7 && id.String() == value
}

func (n Notification) permit(v Release, until time.Time) (Permit, error) {
	if !notificationID(v.ResourceID) || !notificationID(n.Mid) || n.BucketID != "" && !notificationID(n.BucketID) ||
		n.Route.Security != (v.Definition.Spec.Kind == Platform) {
		return Permit{}, ErrHistory
	}
	event := "TRIGGER"
	switch {
	case n.Stage == ClearStage:
		event = "RECOVERY"
	case n.Stage == FirstStage:
	case n.Stage > 0 && n.Stage <= 5:
		event = "ESCALATE"
	default:
		return Permit{}, ErrHistory
	}
	return Permit{
		Allowed: true, ValidUntil: until, EventType: event, MergeScope: v.ResourceID,
		OriginalMid: n.Mid, Storm: n.BucketID != "",
	}, nil
}

func (e *Engine) permissionAtCommit(ctx context.Context, n Notification, s selection, valid time.Time,
) (bool, time.Time, error) {
	allowed, err := e.read(ctx, n.TenantID, func(ctx context.Context) (bool, error) {
		p, err := e.Store.Resource(ctx, Policy, s.v.ResourceID, Shared)
		if err != nil {
			return false, err
		}
		if p.Stopped() || p.Active == 0 {
			return false, nil
		}
		members, err := e.Store.Participants(ctx, notificationMembers, n.ID)
		if err != nil {
			return false, err
		}
		return s.permits(n, members) && e.now().Before(valid) && s.live(), nil
	})
	if err != nil || !allowed {
		return false, time.Time{}, err
	}
	return true, valid, nil
}

func (s selection) permits(n Notification, rows []Participant) bool {
	if int64(len(rows)) != n.Count {
		return false
	}
	for i := range rows {
		p := &rows[i]
		if !s.eligible[p.Incident.ID] || p.Candidate.NotificationID != n.ID ||
			p.Candidate.Route != n.Route || p.Incident.ReviewRequired || p.Candidate.PolicyID != s.v.ResourceID ||
			p.Candidate.OpeningRevision != s.v.Revision || p.Candidate.Stage != n.Stage ||
			p.Candidate.BucketID != n.BucketID {
			return false
		}
	}
	return true
}

func (s selection) live() bool { return s.current == nil || s.current() }

func minTime(t, u time.Time) time.Time {
	if u.Before(t) {
		return u
	}
	return t
}

// Retry 对明确未受理、未过期的原意图发起受控重试，始终复用原通知 ID。
func (e *Engine) Retry(ctx context.Context, c Command, expected int64) (Receipt, error) {
	if _, err := User(ctx); err != nil {
		return Receipt{}, err
	}
	n, err := e.notification(ctx, c.TenantID, c.ID)
	if err != nil {
		return Receipt{}, err
	}
	if err := e.retryAccess(ctx, c, n); err != nil {
		return Receipt{}, err
	}
	if v, ok, err := e.replay[Receipt](ctx, c); ok || err != nil {
		return v, err
	}
	if n.Delivery.Revision != expected {
		return Receipt{}, ErrConflict
	}
	if n.Delivery.Retryable <= 0 || !e.now().Before(n.ExpiresAt) {
		return Receipt{}, ErrState
	}
	r, err := e.Peers.Receipt(ctx, n, c.RequestID)
	if err != nil {
		return Receipt{}, err
	}
	return e.write(ctx, c, func(ctx context.Context, a *Audit) (Receipt, error) {
		a.Revision, a.State, a.Reason = r.Revision, r.State, r.Reason
		if err := e.acceptReceipt(ctx, r, true); err != nil {
			return Receipt{}, err
		}
		return r, nil
	})
}

func (e *Engine) retryAccess(ctx context.Context, c Command, n Notification) error {
	refs, err := e.selectMembers(ctx, Work{TenantID: c.TenantID, Kind: notificationMembers, TargetID: c.ID})
	if err != nil {
		return err
	}
	perms := []string{readAlarm, "notify:route:use", c.Permission}
	if refs.v.Definition.Spec.Kind == Platform {
		perms = append(perms, "alarm:security:read")
	}
	scope, err := e.current(ctx, perms...)
	if err != nil {
		return err
	}
	if scope.DataScope != principal.ScopeAll {
		return ErrDenied
	}
	ok, _, err := e.CheckAuthorization(ctx, Authorization{
		TenantID: c.TenantID, ID: c.ID, ActionID: n.ActionID, RouteID: n.Route.ID,
		Revision: n.Route.Revision, Digest: n.Digest,
	})
	if err != nil {
		return err
	}
	if !ok {
		return ErrDenied
	}
	return nil
}

// VerifyReceipt 在 inbox 事务外核对异常跃迁。变更若在核对期间推进，只能取更新的完整快照。
func (e *Engine) VerifyReceipt(ctx context.Context, tenant string, r Receipt) (Receipt, error) {
	n, err := e.notification(ctx, tenant, r.NotificationID)
	if err != nil {
		return Receipt{}, err
	}
	before := n.Delivery
	probe := n
	newer, err := probe.AcceptReceipt(r, e.now())
	if err != nil || !newer {
		return r, err
	}
	if r.Revision-before.Revision == 1 && (before.State != "DELIVERED" || r.State == "DELIVERED") {
		return r, nil
	}
	official, err := e.Peers.Receipt(ctx, n, "")
	if err != nil {
		return Receipt{}, err
	}
	if official.Revision < r.Revision {
		return Receipt{}, ErrUnavailable
	}
	if _, err := probe.AcceptReceipt(official, e.now()); err != nil {
		return Receipt{}, err
	}
	return official, nil
}

// Delivery 在消费端原始事务内比较业务意图和结果修订，重复或较低版本不会覆盖。
func (e *Engine) Delivery(ctx context.Context, tenant string, r Receipt) error {
	return e.Store.InTx(ctx, tenant, func(ctx context.Context) error { return e.acceptReceipt(ctx, r, true) })
}

func (e *Engine) acceptReceipt(ctx context.Context, r Receipt, schedule bool) error {
	n, err := e.Store.Notification(ctx, r.NotificationID, Exclusive)
	if err != nil {
		return err
	}
	updated, err := n.AcceptReceipt(r, e.now())
	if err != nil || !updated {
		return err
	}
	if err := e.Store.SaveReceipt(ctx, n, true); err != nil {
		return err
	}
	if schedule && !n.NextCheck.IsZero() {
		if err := e.schedule(ctx, TrackReceipt, n.ID, 1, n.NextCheck); err != nil {
			return err
		}
	}
	return e.Store.RecordAudit(ctx, Audit{
		Command:  auditCommand(n.TenantID, "notification", "delivery", n.ID),
		Revision: r.Revision, State: r.State, Reason: r.Reason, Count: int64(r.Pending),
	})
}

func (e *Engine) receipt(ctx context.Context, w Work) error {
	n, err := e.notification(ctx, w.TenantID, w.TargetID)
	if err != nil {
		return err
	}
	if n.NextCheck.IsZero() || n.NextCheck.After(e.now()) {
		return e.deferTo(ctx, w, n.NextCheck)
	}
	if n.Delivery.Revision == 0 {
		pending, err := e.read(ctx, n.TenantID, func(ctx context.Context) (bool, error) {
			return e.Store.PendingOutbox(ctx, n.Mid)
		})
		if err != nil {
			return err
		}
		if pending && e.now().Before(n.ExpiresAt) {
			return e.deferTo(ctx, w, n.Recheck(e.now()))
		}
	}
	r, err := e.Peers.Receipt(ctx, n, "")
	if err != nil {
		if !errorx.IsCode(err, errorx.CodeNotFound) {
			return err
		}
		if !n.ExpiresAt.After(e.now()) && e.now().Sub(n.OccurredAt) >= 24*time.Hour {
			return e.unconfirmed(ctx, w, n)
		}
		return e.deferTo(ctx, w, n.Recheck(e.now()))
	}
	return e.complete(ctx, w, func(ctx context.Context, _ *Work) (time.Time, error) {
		if err := e.acceptReceipt(ctx, r, false); err != nil {
			return time.Time{}, err
		}
		updated, err := e.Store.Notification(ctx, n.ID, Exclusive)
		if err != nil {
			return time.Time{}, err
		}
		updated.NextCheck = updated.Recheck(e.now())
		return updated.NextCheck, e.Store.SaveReceipt(ctx, updated, false)
	})
}

func (e *Engine) unconfirmed(ctx context.Context, w Work, n Notification) error {
	return e.complete(ctx, w, func(ctx context.Context, _ *Work) (time.Time, error) {
		cur, err := e.Store.Notification(ctx, n.ID, Exclusive)
		if err != nil {
			return time.Time{}, err
		}
		if cur.Delivery.Revision != n.Delivery.Revision {
			return cur.NextCheck, nil
		}
		record := !cur.Unconfirmed && cur.Delivery.State != "UNKNOWN"
		cur.Unconfirmed = true
		if cur.Delivery.Revision == 0 {
			cur.Delivery.State, cur.Delivery.Reason = "UNKNOWN", "AWAIT_RECEIPT"
		}
		// 即使先前已有 QUEUED、ACCEPTED 或部分回执，也须推进复查时间。
		// 优先服从最后一次实际尝试的截止点，完全未知时按最长有效期加 72 h 查证。
		end := cur.Delivery.ReconcileUntil
		if end.IsZero() {
			end = cur.ExpiresAt.Add(72 * time.Hour)
		}
		cur.NextCheck = time.Time{}
		if now := e.now(); now.Before(end) {
			cur.NextCheck = now.Add(time.Hour)
			if end.Before(cur.NextCheck) {
				cur.NextCheck = end
			}
		}
		return cur.NextCheck, e.Store.SaveReceipt(ctx, cur, record)
	})
}
