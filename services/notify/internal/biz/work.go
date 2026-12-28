package biz

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// Work 是本地持久待办的短租约。Generation 防止过期处理者覆盖较新的决定。
type Work struct {
	ID, TenantID, ObjectID uuid.UUID
	Kind, TraceParent      string
	BlockedBy              string
	Probe                  bool
	Generation             int64
	DueAt, LeaseUntil      time.Time
}

// Tasks 的平台扫描只返回候选键，领取、推进和清理均在租户事务中执行。
type Tasks interface {
	Claim(ctx context.Context, limit int) ([]Work, error)
	Lease(ctx context.Context, w Work) error
	Finish(ctx context.Context, w Work, next time.Time) error
	OrphanCheck(ctx context.Context, id uuid.UUID, at time.Time) error
	Reconcile(ctx context.Context) error
}

// Stage 将已校验信封的意图和 inbox、待办原子提交，不访问 IAM 或来源服务。
func (s *System) Stage(ctx context.Context, t uuid.UUID, in *Intent) error {
	var status string
	intake := *in
	intake.InternalDenied = !s.gate.Internal(t)
	intake.ExternalDenied = !s.gate.External(t)
	err := s.repo.Tx(ctx, t, func(ctx context.Context) error {
		var err error
		status, err = s.repo.Stage(ctx, t, &intake)
		return err
	})
	if err != nil {
		status = "error"
	}
	s.metrics.Request(ctx, strings.ToLower(in.Source), status)
	if status == "quarantined" {
		s.metrics.Integrity(ctx, "digest")
	}
	return err
}

// Claim 一次领取有界数量的待办。
func (s *System) Claim(ctx context.Context, limit int) ([]Work, error) {
	return s.repo.Claim(ctx, min(max(1, limit), 64))
}

// Reconcile 复核最近应完成的巡检并按租户推进检查点。
func (s *System) Reconcile(ctx context.Context) error { return s.repo.Reconcile(ctx) }

// OrphanCheck 处理定时器触发的幂等巡检批次。
func (s *System) OrphanCheck(ctx context.Context, id uuid.UUID, at time.Time) error {
	return s.repo.OrphanCheck(ctx, id, at)
}

// Process 处理一个租约，失败时仅重排本地工作，不能直接触发任何外部发送。
func (s *System) Process(ctx context.Context, w Work) error {
	ctx, health := trackDependencies(ctx)
	w.BlockedBy = ""
	var err error
	switch w.Kind {
	case "activate":
		err = s.activate(ctx, w)
	case "expire":
		err = s.repo.Tx(ctx, w.TenantID, func(ctx context.Context) error {
			if err := s.repo.Lease(ctx, w); err != nil {
				return err
			}
			if err := s.expireChallenge(ctx, coordinates{
				tenant: w.TenantID,
				object: w.ObjectID,
			}); err != nil {
				return err
			}
			return s.repo.Finish(ctx, w, time.Time{})
		})
	case "resolve":
		err = s.resolve(ctx, w)
	case "deliver":
		err = s.deliver(ctx, w)
	default:
		return ErrIntegrity
	}
	if err == nil || errors.Is(err, ErrConflict) {
		return err
	}
	delay := time.Duration(min(60, 1<<min(max(w.Generation-1, 0), 6))) * time.Second
	w.BlockedBy = health.failed
	release := s.repo.Tx(ctx, w.TenantID, func(ctx context.Context) error {
		return s.repo.Finish(ctx, w, health.retry(s.now(), delay))
	})
	return errors.Join(err, release)
}

func (s *System) resolve(ctx context.Context, w Work) error {
	ctx, checks := beginChecks(ctx)
	in, err := s.repo.Staged(ctx, w.TenantID, w.ObjectID)
	if err != nil {
		return err
	}
	deadline(ctx, in.ExpiresAt)
	evidence, err := s.auth.Source(ctx, w.TenantID, in)
	if err != nil {
		return s.rejectSource(ctx, w, in, err)
	}
	now := s.now()
	n := &Notification{
		Origin: evidence.Origin, Intent: *in, CreatedAt: now, UpdatedAt: now,
		Outcome: Outcome{State: Queued, Revision: 1},
	}
	snap, targets, err := s.initialPlan(ctx, w.TenantID, n, evidence.Authorized)
	if err != nil {
		return err
	}
	// 大组的本人地址必须逐人核对。授权剩余时间不足时，在事务外重新取得同一意图的证明。
	if snap != nil && evidence.Until.Sub(s.now()) < 500*time.Millisecond {
		evidence, err = s.auth.Source(ctx, w.TenantID, in)
		if err != nil {
			return s.rejectSource(ctx, w, in, err)
		}
		if !evidence.Authorized {
			snap, targets = nil, nil
			n.Outcome = Outcome{Revision: 1, State: Suppressed, Reason: "SOURCE_REVOKED"}
		} else if evidence.Origin != n.Origin {
			return s.rejectSource(ctx, w, in, ErrNotFound)
		}
	}
	if n.Category == "" {
		if err := s.classify(ctx, w.TenantID, n); err != nil {
			return err
		}
	}
	valid := func() bool {
		return checks.valid() && (snap == nil || s.now().Before(earlier(evidence.Until, n.ExpiresAt)))
	}
	return s.commitPlan(ctx, w, n, snap, targets, valid)
}

func (s *System) initialPlan(ctx context.Context, t uuid.UUID, n *Notification,
	authorized bool,
) (*Snapshot, []*Target, error) {
	switch {
	case n.InternalDenied || !s.gate.Internal(t):
		n.State, n.Reason = Suppressed, "ROUTE_DISABLED"
	case !authorized:
		n.State, n.Reason = Suppressed, "SOURCE_REVOKED"
	case !s.now().Before(n.ExpiresAt):
		n.State, n.Reason = Failed, "EXPIRED"
	default:
		return s.plan(ctx, t, n)
	}
	return nil, nil, nil
}

func (s *System) rejectSource(ctx context.Context, w Work, in *Intent, err error) error {
	if s.now().Before(in.ExpiresAt) && !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrDenied) {
		return err
	}
	s.metrics.Integrity(ctx, "digest")
	return s.repo.Tx(ctx, w.TenantID, func(ctx context.Context) error {
		return s.closeStage(ctx,
			w, in, "quarantined")
	})
}

// 撤权、停用或过期结果也按来源原有的可信路由版本判定管理权限。无法确认时保持分类为空并隐藏。
func (s *System) classify(ctx context.Context, t uuid.UUID, n *Notification) error {
	r, err := s.repo.Resource(ctx, t, Route, n.Route)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if r.Reference == n.Route && (r.State == Published || r.State == Disabled) &&
		r.Approver != uuid.Nil && hasSource(r, n.Source) {
		n.Category = r.Definition.Category
	}
	return nil
}

func (s *System) closeStage(ctx context.Context, w Work, in *Intent, status string) error {
	if err := s.repo.Lease(ctx, w); err != nil {
		return err
	}
	if err := s.repo.CompleteStage(ctx, w.TenantID, in.MID, in.Digest, status); err != nil {
		return err
	}
	return s.repo.Finish(ctx, w, time.Time{})
}

func (s *System) lockPlan(ctx context.Context, t uuid.UUID, snap *Snapshot) error {
	if snap == nil {
		return nil
	}
	current, err := s.repo.Guard(ctx, t, true)
	if err != nil {
		return err
	}
	if !bytes.Equal(current, snap.guard) {
		return ErrUnavailable
	}
	return s.repo.Current(ctx, t, append(snap.Dependencies, snap.Route))
}

func (s *System) commitPlan(ctx context.Context, w Work, n *Notification, snap *Snapshot,
	targets []*Target, valid func() bool,
) error {
	t := w.TenantID
	return s.repo.Tx(ctx, t, func(ctx context.Context) error {
		if err := s.lockPlan(ctx, t, snap); err != nil {
			return err
		}
		if !valid() {
			return ErrUnavailable
		}
		if err := s.closeStage(ctx, w, &n.Intent, "bound"); err != nil {
			return err
		}
		if err := s.admit(ctx, t, n, targets); err != nil {
			return err
		}
		created, err := s.repo.Bind(ctx, t, n)
		if err != nil || !created {
			return err
		}
		if err := s.persistTargets(ctx, t, n, snap, targets); err != nil {
			return err
		}
		if err := s.repo.Publish(ctx, t, n); err != nil {
			return err
		}
		if !valid() {
			return ErrUnavailable
		}
		return nil
	})
}

func (s *System) plan(ctx context.Context, t uuid.UUID, n *Notification) (*Snapshot, []*Target, error) {
	snap, err := s.approvedRoute(ctx, t, n)
	if err != nil {
		return rejectPlan(n, err)
	}
	n.Category = snap.Route.Definition.Category
	n.DeliveryCapable = snap.Route.Approval.DeliveryCapable
	n.ExpiresAt = earlier(n.ExpiresAt, n.OccurredAt.Add(snap.Route.Definition.MaxAge))
	if !s.now().Before(n.ExpiresAt) {
		n.State, n.Reason = Failed, "EXPIRED"
		return nil, nil, nil
	}
	snap.guard, err = s.repo.Guard(ctx, t, false)
	if err != nil {
		return nil, nil, err
	}
	targets, err := s.expand(ctx, t, n, snap)
	if err != nil {
		return rejectPlan(n, err)
	}
	if len(targets) == 0 || len(targets) > 500 {
		n.State, n.Reason = Failed, "RECIPIENT_LIMIT"
		return nil, nil, nil
	}
	o, err := Reduce(targets)
	if err != nil {
		return nil, nil, err
	}
	o.Revision = n.Revision
	o.DeliveryCapable = n.DeliveryCapable
	n.Outcome = o
	return snap, targets, nil
}

func (s *System) approvedRoute(ctx context.Context, t uuid.UUID, n *Notification) (*Snapshot, error) {
	r, err := s.repo.Resource(ctx, t, Route, n.Route)
	if err != nil {
		return nil, err
	}
	if r.State != Published || !hasSource(r, n.Source) || !s.admitted(t, r) ||
		n.ExternalDenied && r.Approval.External {
		return nil, ErrDisabled
	}
	return s.resolveRoute(ctx, t, r)
}

func hasSource(r *Resource, source string) bool {
	for _, v := range r.Definition.Sources {
		if v == source {
			return true
		}
	}
	return false
}

func rejectPlan(n *Notification, err error) (*Snapshot, []*Target, error) {
	switch {
	case errors.Is(err, ErrDenied), errors.Is(err, ErrUnverified), errors.Is(err, ErrDisabled):
		n.State, n.Reason = Suppressed, "ROUTE_DISABLED"
	case errors.Is(err, ErrNotFound):
		n.State, n.Reason = Failed, "NO_ROUTE"
	case errorx.IsReason(err, "NOTIFY_TEMPLATE_INVALID"):
		n.State, n.Reason = Failed, "TEMPLATE_INVALID"
	case errors.Is(err, ErrSelector), errorx.IsCode(err, errorx.CodeResourceExhausted):
		n.State, n.Reason = Failed, "RECIPIENT_LIMIT"
	default:
		return nil, nil, err
	}
	return nil, nil, nil
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func (s *System) persistTargets(ctx context.Context, t uuid.UUID, n *Notification, snap *Snapshot,
	targets []*Target,
) error {
	if len(targets) == 0 {
		return nil
	}
	keys := make([]BatchKey, 0, len(targets))
	active := make([]*Target, 0, len(targets))
	for _, target := range targets {
		if target.State != Processing {
			continue
		}
		key := s.bucket(t, n, target, snap)
		active = append(active, target)
		keys = append(keys, key)
		target.EligibleAt = key.Due
		if !target.Deferred && !key.Due.After(target.DueAt) && !n.IntakeAt.IsZero() {
			target.EligibleAt = n.IntakeAt
			if len(targets) == 1 && target.Protocol == Inbox {
				target.SLIDueAt = n.IntakeAt.Add(2 * time.Second)
			}
		}
	}
	if err := s.assignBatches(ctx, t, active, keys); err != nil {
		return err
	}
	return s.repo.InsertTargets(ctx, t, targets)
}

func (s *System) assignBatches(ctx context.Context, t uuid.UUID, active []*Target, keys []BatchKey) error {
	if len(keys) == 0 {
		return nil
	}
	groups, err := s.repo.Reserve(ctx, t, keys, 50)
	if err != nil {
		return err
	}
	if len(groups) != len(keys) {
		return ErrIntegrity
	}
	for i, id := range groups {
		if id == uuid.Nil {
			return ErrIntegrity
		}
		active[i].DispatchID = id
	}
	return nil
}

func (s *System) admit(ctx context.Context, t uuid.UUID, n *Notification, targets []*Target) error {
	if len(targets) == 0 {
		return nil
	}
	if err := s.repo.Capacity(ctx, t, targets); err != nil {
		return err
	}
	o, err := Reduce(targets)
	if err != nil {
		return err
	}
	o.Revision = n.Revision
	o.DeliveryCapable = n.DeliveryCapable
	n.Outcome = o
	return nil
}
