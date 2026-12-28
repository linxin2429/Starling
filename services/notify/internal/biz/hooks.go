package biz

import (
	"context"
	"crypto/hmac"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

var _ dispatch.Hooks = (*System)(nil)

type coordinates struct {
	tenant, object, dispatch uuid.UUID
	channel                  Reference
}

func parseRef(r dispatch.Ref) (coordinates, error) {
	var k coordinates
	for _, pair := range []struct {
		raw string
		out *uuid.UUID
	}{
		{r.TenantID, &k.tenant},
		{r.ObjectID, &k.object},
		{r.DispatchID, &k.dispatch},
		{r.ChannelID, &k.channel.ID},
	} {
		id, err := uuid.Parse(pair.raw)
		if err != nil || id == uuid.Nil {
			return coordinates{}, ErrIntegrity
		}
		*pair.out = id
	}
	k.channel.Version = r.ChannelRevision
	if r.ChannelRevision < 1 || r.PolicyRevision < 1 {
		return coordinates{}, ErrIntegrity
	}
	return k, nil
}

// Authorize 回源核实本次操作，许可绝不超过第一项强复核后一秒，查询不恢复原发送许可。
func (s *System) Authorize(ctx context.Context, ref dispatch.Ref) (dispatch.Permit, error) {
	ctx, checks := beginChecks(ctx)
	var permit dispatch.Permit
	k, err := parseRef(ref)
	if err != nil {
		return permit, err
	}
	now := s.now()
	if ref.Operation != dispatch.Query && !s.gate.External(k.tenant) {
		return permit, nil
	}
	if ref.PolicyRevision != s.policy || !now.Before(ref.ExpiresAt) {
		return permit, nil
	}
	permit.Guard, err = s.repo.Guard(ctx, k.tenant, false)
	if err != nil {
		return permit, err
	}
	ch, err := s.repo.Resource(ctx, k.tenant, Channel, k.channel)
	if err != nil {
		return permit, err
	}
	if !ch.operationAllowed(ref) {
		return permit, nil
	}
	permit.ValidUntil = earlier(now.Add(time.Second), ref.ExpiresAt)
	if err := s.authorizeOperation(ctx, k, ch, ref, &permit); err != nil {
		if permanentFailure(err) {
			return dispatch.Permit{Rejections: permit.Rejections}, nil
		}
		return dispatch.Permit{}, err
	}
	if !s.now().Before(permit.ValidUntil) {
		return dispatch.Permit{}, ErrUnavailable
	}
	if !permit.DeferUntil.IsZero() {
		return permit, nil
	}
	permit.CheckGrants = checks.canDispatch
	permit.Allowed = true
	permit.Endpoint = ch.Definition.Endpoint
	permit.RateLimit = int(ch.Definition.RateLimit)
	permit.CredentialRevision = ch.Approval.CredentialRevision
	return permit, nil
}

func (s *System) authorizeOperation(ctx context.Context, k coordinates, ch *Resource,
	ref dispatch.Ref, permit *dispatch.Permit,
) error {
	if ref.Operation == dispatch.Query || ref.Operation == dispatch.Send && ch.Approval.DeliveryCapable {
		digest, err := s.queryGrant(k.tenant, ch)
		if err != nil {
			return err
		}
		permit.QueryGrant = digest
		if ref.Operation == dispatch.Query {
			_, err := s.auth.Check(ctx, k.tenant, []Grant{*ch.Approval.Query})
			return err
		}
	}
	if ref.Purpose == "PROBE" && ref.Operation == dispatch.Probe {
		return s.authorizeProbe(ctx, k, ch)
	}
	if ref.Operation != dispatch.Send {
		return ErrDenied
	}
	switch ref.Purpose {
	case "VERIFY":
		return s.authorizeChallenge(ctx, k, ch)
	case SourceTest:
		return s.authorizeTest(ctx, k, ch)
	case "BUSINESS":
		return s.authorizeBusiness(ctx, k, ch, ref, permit)
	default:
		return ErrDenied
	}
}

// 查询权冻结在原渠道修订的批准人及其三项代次上，轮换同账号凭据不会移交查询权。
func (s *System) queryGrant(tenant uuid.UUID, ch *Resource) ([]byte, error) {
	g := ch.Approval.Query
	if !ch.Approval.DeliveryCapable || !ch.Approval.External || g == nil || g.UserID == uuid.Nil ||
		g.UserID != ch.Approver || g.Purpose != "PERMISSIONS" || len(g.Permissions) != 1 ||
		g.Permissions[0] != "notify:channel:publish" || g.TenantEpoch <= 0 ||
		g.PrincipalEpoch <= 0 || g.GrantEpoch <= 0 {
		return nil, ErrDenied
	}
	return s.fingerprint(tenant, "channel/query", struct {
		Revision, Approver                      uuid.UUID
		Purpose                                 string
		TenantEpoch, PrincipalEpoch, GrantEpoch int64
	}{ch.RevisionID, g.UserID, g.Purpose, g.TenantEpoch, g.PrincipalEpoch, g.GrantEpoch})
}

func (s *System) authorizeChallenge(ctx context.Context, k coordinates, ch *Resource) error {
	c, err := s.repo.Challenge(ctx, k.tenant, k.object, false)
	if err != nil {
		return err
	}
	if c.Channel != ch.Reference || len(c.CodeHash) == 0 || !s.now().Before(c.ExpiresAt) {
		return ErrUnverified
	}
	if err := s.verificationChannel(ctx, k.tenant, ch, c.Field); err != nil {
		return err
	}
	v := &Verify{
		Call:        Call{Actor: Actor{TenantID: k.tenant, UserID: c.UserID, All: c.ContactID != uuid.Nil}},
		ChallengeID: c.ID, ContactID: c.ContactID, Expected: c.Sequence,
	}
	_, err = s.verifiedCandidate(ctx, v, c)
	return err
}

func (s *System) authorizeTest(ctx context.Context, k coordinates, ch *Resource) error {
	items, err := s.repo.Members(ctx, k.tenant, k.dispatch, false)
	if err != nil {
		return err
	}
	if len(items) != 1 || items[0].Request.ID != k.object || len(items[0].Target.Recipient.Selectors) != 1 {
		return ErrDenied
	}
	m := items[0]
	if _, err := s.auth.Check(ctx, k.tenant, m.Request.Grants); err != nil {
		return err
	}
	target, _, err := s.testTarget(ctx, k.tenant, ch, m.Target.Recipient.Selectors[0], s.now())
	if err != nil {
		return err
	}
	if !sameTarget(m.Target, target) {
		return ErrDenied
	}
	return nil
}

// CheckCurrent 在发放许可事务内锁定本地开关与收件条件，再核对本轮权限摘要。
func (s *System) CheckCurrent(ctx context.Context, ref dispatch.Ref, permit dispatch.Permit) error {
	if !permit.Allowed || len(permit.Guard) == 0 || ref.PolicyRevision != s.policy ||
		!s.now().Before(permit.ValidUntil) {
		return ErrDenied
	}
	k, err := parseRef(ref)
	if err != nil {
		return err
	}
	if ref.Operation != dispatch.Query && !s.gate.External(k.tenant) {
		return ErrDenied
	}
	guard, err := s.repo.Guard(ctx, k.tenant, true)
	if err != nil {
		return err
	}
	if permit.CheckGrants == nil || !permit.CheckGrants() {
		return ErrUnavailable
	}
	if !hmac.Equal(guard, permit.Guard) {
		return ErrConflict
	}
	return nil
}

// Settle 共用派发事务，更新各逻辑目标及来源快照。已终结目标不能由更早阶段反向覆盖。
func (s *System) Settle(ctx context.Context, u dispatch.Update) error {
	k, err := parseRef(u.Ref)
	if err != nil {
		return err
	}
	switch u.Purpose {
	case "PROBE":
		p, err := s.repo.Probe(ctx, k.tenant, k.object)
		if err != nil {
			return err
		}
		p.Result, p.Reason, p.UpdatedAt = u.State, u.Reason, s.now()
		return s.repo.SaveProbe(ctx, k.tenant, p)
	case "VERIFY":
		if u.State != "FAILED" && u.State != "SUPPRESSED" {
			return nil
		}
		return s.expireChallenge(ctx, k)
	case "BUSINESS", SourceTest:
		items, err := s.repo.Members(ctx, k.tenant, k.dispatch, true)
		if err != nil {
			return err
		}
		if len(items) != u.MemberCount || !validRejections(items, u) {
			return ErrIntegrity
		}
		for _, m := range items {
			if err := s.settleTarget(ctx, k.tenant, m, u); err != nil {
				return err
			}
		}
		return nil
	default:
		return ErrIntegrity
	}
}

func (s *System) expireChallenge(ctx context.Context, k coordinates) error {
	c, err := s.repo.Challenge(ctx, k.tenant, k.object, true)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(c.CodeHash) == 0 {
		return nil
	}
	c.InvalidatedAt = s.now()
	c.CodeHash = nil
	if err := s.repo.SaveChallenge(ctx, k.tenant, c, false); err != nil {
		return err
	}
	if c.ContactID == uuid.Nil {
		return nil
	}
	r, err := s.repo.Resource(ctx, k.tenant, Contact, Reference{ID: c.ContactID})
	if err != nil {
		return err
	}
	if r.State != Verifying || r.Sequence != c.Sequence {
		return nil
	}
	next := *r
	next.State = Review
	next.Approver = uuid.Nil
	next.ApprovedAt = time.Time{}
	next.Grants = next.Grants[1:]
	next.Sequence++
	next.UpdatedAt = s.now()
	return s.repo.Save(ctx, k.tenant, r, &next, false)
}

func validRejections(items []Member, u dispatch.Update) bool {
	if len(u.Rejections) == 0 {
		return true
	}
	if u.Purpose != "BUSINESS" || u.Operation != dispatch.Send || len(u.Rejections) != len(items) ||
		(u.State != "SUPPRESSED" && u.State != "FAILED") || u.Retryable || u.Disputed {
		return false
	}
	invalid := false
	for _, m := range items {
		reason := u.Rejections[m.Target.ID.String()]
		if !dispatch.ValidRejection(reason) {
			return false
		}
		invalid = invalid || reason != "GROUP_INVALIDATED"
	}
	return invalid
}

func memberRejection(reason string) (State, string) {
	if reason == "EXPIRED" {
		return Failed, reason
	}
	return Suppressed, reason
}

func (s *System) settleTarget(ctx context.Context, t uuid.UUID, m Member, u dispatch.Update) error {
	target := m.Target
	state := State(strings.ToLower(u.State))
	if u.Disputed && target.State == Delivered && target.Reason != "DISPUTED" {
		target.Reason, target.EvidenceKind = "DISPUTED", "DISPUTED"
		target.Retryable = false
		return s.changeTarget(ctx, t, m)
	}
	if target.State == Delivered || target.State == Suppressed {
		return nil
	}
	if !target.AcceptedAt.IsZero() && u.Retryable {
		return ErrIntegrity
	}
	if state == Failed && u.MemberCount > 1 {
		u.Retryable = false
	}
	if u.Disputed {
		u.EvidenceKind, u.Reason, u.Retryable = "DISPUTED", "DISPUTED", false
	}
	if len(u.Rejections) > 0 {
		state, u.Reason = memberRejection(u.Rejections[target.ID.String()])
	}
	target.State = state
	target.Reason = u.Reason
	target.EvidenceKind = u.EvidenceKind
	target.ReceiptPending = u.ReceiptPending
	target.Retryable = u.Retryable
	if target.AcceptedAt.IsZero() {
		target.AcceptedAt = u.AcceptedAt
	}
	if target.DeliveredAt.IsZero() {
		target.DeliveredAt = u.DeliveredAt
	}
	if u.ReconcileUntil.After(target.ReconcileUntil) {
		target.ReconcileUntil = u.ReconcileUntil
	}
	return s.changeTarget(ctx, t, m)
}

func (s *System) authorizeBusiness(ctx context.Context, k coordinates, ch *Resource,
	ref dispatch.Ref, permit *dispatch.Permit,
) error {
	d, err := s.decide(ctx, k.tenant, k.dispatch)
	if err != nil {
		return err
	}
	if len(d.items) != ref.MemberCount {
		return ErrDenied
	}
	if len(d.accepted) != ref.MemberCount {
		permit.Rejections = make(map[string]string, len(d.items))
		for _, m := range d.items {
			reason := m.Target.Reason
			if m.Target.State == Processing {
				reason = "GROUP_INVALIDATED"
			}
			permit.Rejections[m.Target.ID.String()] = reason
		}
		return ErrDenied
	}
	if d.branch.Channel.Reference != ch.Reference {
		return ErrDenied
	}
	permit.ValidUntil = earlier(permit.ValidUntil, d.until)
	if s.now().Before(d.due) {
		permit.DeferUntil = d.due
	}
	return nil
}

func (s *System) authorizeProbe(ctx context.Context, k coordinates, ch *Resource) error {
	p, err := s.repo.Probe(ctx, k.tenant, k.object)
	if err != nil {
		return err
	}
	if p.Result != "INCONCLUSIVE" || !hmac.Equal(p.Digest, ch.Digest) || p.RevisionID != ch.RevisionID ||
		p.PolicyRevision != s.policy || p.CredentialRevision != ch.Approval.CredentialRevision {
		return ErrDenied
	}
	_, err = s.auth.Check(ctx, k.tenant, p.Grants)
	return err
}

// CheckCredential 在领取材料的事务中锁定渠道，禁止停用、换版或撤回后再次取得凭据。
func (s *System) CheckCredential(ctx context.Context, ref dispatch.Ref, revision int64) error {
	k, err := parseRef(ref)
	if err != nil {
		return err
	}
	if ref.Operation != dispatch.Query && !s.gate.External(k.tenant) {
		return ErrDenied
	}
	if revision <= 0 || ref.PolicyRevision != s.policy || !s.now().Before(ref.ExpiresAt) {
		return ErrDenied
	}
	ch, err := s.repo.Resource(ctx, k.tenant, Channel, k.channel)
	if err != nil {
		return err
	}
	if ch.Approval.CredentialRevision != revision || ch.Definition.ChannelType != ref.Channel {
		return ErrDenied
	}
	if ch.State != Published && (ref.Operation != dispatch.Probe || ch.State != Draft && ch.State != Review) {
		return ErrDenied
	}
	return s.repo.Current(ctx, k.tenant, []*Resource{ch})
}

func (r *Resource) operationAllowed(ref dispatch.Ref) bool {
	if r.Definition.ChannelType != ref.Channel {
		return false
	}
	return r.State == Published || ref.Operation == dispatch.Probe && (r.State == Draft || r.State == Review)
}
