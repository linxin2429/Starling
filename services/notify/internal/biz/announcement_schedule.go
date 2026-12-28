package biz

import (
	"context"
	"crypto/hmac"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/principal"
)

// Activation 是定时公告的最终判定。依赖暂不可用时不作判定，工作在展示期内可重新核验。
type Activation string

const (
	// Activated 表示已按生效时的授权和人群冻结展示凭据。
	Activated Activation = "activated"
	// ActivationDenied 表示审批、原授权或租户资格不再有效。
	ActivationDenied Activation = "denied"
	// ActivationInvalid 表示受众为空、超出上限或已不可解析。
	ActivationInvalid Activation = "invalid_audience"
	// ActivationExpired 表示未生效便已结束展示期。
	ActivationExpired Activation = "expired"
)

// activate 在事务外复核，租约、审批修订、冻结名单、审计和工作完成在租户事务内一起提交。
func (s *System) activate(ctx context.Context, w Work) error {
	r, err := s.repo.PendingAnnouncement(ctx, w.TenantID, w.ObjectID)
	if errors.Is(err, ErrNotFound) {
		// 管理员已撤回，或者该修订早已生效。
		return s.finishActivation(ctx, w, time.Time{})
	}
	if err != nil {
		return err
	}
	if r.Kind != Announcement || r.RevisionID != w.ObjectID || r.State != Published ||
		!r.StartTime().After(r.ApprovedAt) {
		return ErrIntegrity
	}
	now := s.now()
	if now.Before(r.StartTime()) {
		return s.finishActivation(ctx, w, r.StartTime())
	}
	deadline(ctx, r.Definition.EndAt)
	ctx, leases := beginChecks(ctx)
	result, err := s.checkActivation(ctx, w.TenantID, r, now)
	if err != nil {
		return err
	}
	return s.commitActivation(ctx, w, r, result, now, leases)
}

func (s *System) commitActivation(ctx context.Context, w Work, r *Resource, result Activation, checkedAt time.Time,
	leases *checks,
) error {
	valid := func() bool {
		at := s.now()
		return at.Before(checkedAt.Add(5*time.Second)) && at.Before(r.Definition.EndAt) &&
			!at.Before(r.StartTime()) && leases.valid()
	}
	return s.repo.Tx(ctx, w.TenantID, func(ctx context.Context) error {
		if err := s.repo.Lease(ctx, w); err != nil {
			return err
		}
		if result == Activated {
			if err := s.repo.Current(ctx, w.TenantID, []*Resource{r}); err != nil {
				return err
			}
			if !valid() {
				return ErrUnavailable
			}
		}
		if err := s.repo.SettleAnnouncement(ctx, w.TenantID, r, s.now(), result); err != nil {
			return err
		}
		if err := s.repo.Finish(ctx, w, time.Time{}); err != nil {
			return err
		}
		if result == Activated && !valid() {
			return ErrUnavailable
		}
		return nil
	})
}

func (s *System) finishActivation(ctx context.Context, w Work, at time.Time) error {
	return s.repo.Tx(ctx, w.TenantID, func(ctx context.Context) error {
		if err := s.repo.Lease(ctx, w); err != nil {
			return err
		}
		return s.repo.Finish(ctx, w, at)
	})
}

func (s *System) checkActivation(ctx context.Context, t uuid.UUID, r *Resource, now time.Time) (Activation, error) {
	if !now.Before(r.Definition.EndAt) {
		return ActivationExpired, nil
	}
	if !s.admitted(t, r) || !r.approvedAnnouncement() {
		return ActivationDenied, nil
	}
	candidate := *r
	if err := s.digest(t, &candidate); err != nil {
		return "", err
	}
	if !hmac.Equal(candidate.Digest, r.Digest) {
		return ActivationDenied, nil
	}
	if _, err := s.auth.Check(ctx, t, r.Grants); err != nil {
		if errors.Is(err, ErrDenied) || errors.Is(err, ErrNotFound) {
			return ActivationDenied, nil
		}
		return "", err
	}
	if err := s.checkAudience(ctx, t, r); err != nil {
		if errors.Is(err, ErrDenied) || errors.Is(err, ErrSelector) || errors.Is(err, ErrNotFound) {
			return ActivationInvalid, nil
		}
		return "", err
	}
	return Activated, nil
}

func (r *Resource) approvedAnnouncement() bool {
	return r.mayApprove(r.Approver) && len(r.Grants) == 2 &&
		announcementGrant(r.Grants[0], r.Submitter, "submit") &&
		announcementGrant(r.Grants[1], r.Approver, "publish")
}

// 禁止把缺失的原审批代次当作一笔新的授权申请。
func announcementGrant(g Grant, expected uuid.UUID, verb string) bool {
	return expected != uuid.Nil && g.UserID == expected && g.Purpose == "PERMISSIONS" &&
		g.TenantEpoch > 0 && g.PrincipalEpoch > 0 && g.GrantEpoch > 0 && g.Scope == principal.ScopeAll &&
		slices.Equal(g.Permissions, []string{"notify:announcement:" + verb})
}
