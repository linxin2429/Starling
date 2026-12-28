package biz

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
)

// 只有完全相同的原始审批、收件依据、合并范围才能共用一份路由和即时收件复核。
func sameBatch(a, b Member) bool {
	x, y := a.Target, b.Target
	n, m := a.Request, b.Request
	if n.Route != m.Route || n.Source != m.Source || n.Category != m.Category || n.Origin != m.Origin ||
		n.ExternalDenied != m.ExternalDenied || x.Channel != y.Channel || x.Branch != y.Branch ||
		x.Protocol != y.Protocol {
		return false
	}
	return sameRecipientEvidence(&x.Recipient, &y.Recipient)
}

func sameRecipientEvidence(p, q *RecipientEvidence) bool {
	return p.UserID == q.UserID && p.ContactID == q.ContactID && p.UserRevision == q.UserRevision &&
		p.ContactVersion == q.ContactVersion && p.PreferenceRevision == q.PreferenceRevision &&
		p.Locale == q.Locale && p.Zone == q.Zone && bytes.Equal(p.AddressHash, q.AddressHash) &&
		slices.Equal(p.Selectors, q.Selectors) && slices.Equal(p.Matched, q.Matched)
}

// 来源逐件独立复核，不能把一件通知的授权扩展给同一桶的其他成员。
func (s *System) checkSources(ctx context.Context, t uuid.UUID, items []Member) ([]time.Time, error) {
	until := make([]time.Time, len(items))
	err := parallel(ctx, len(items), func(ctx context.Context, i int) error {
		n, target := items[i].Request, items[i].Target
		if target.State != Processing {
			return ErrConflict
		}
		if !sameBatch(items[0], items[i]) {
			return ErrIntegrity
		}
		if !s.gate.Internal(t) || target.Protocol != Inbox && !s.gate.External(t) {
			target.State, target.Reason = Suppressed, "ROUTE_DISABLED"
			return nil
		}
		if !s.now().Before(target.ExpiresAt) {
			target.State, target.Reason = Failed, "EXPIRED"
			return nil
		}
		proof, err := s.auth.Source(ctx, t, &n.Intent)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if !proof.Authorized || proof.Origin != n.Origin {
			target.State, target.Reason = Suppressed, "SOURCE_REVOKED"
			return nil
		}
		until[i] = proof.Until
		return nil
	})
	return until, err
}

func (s *System) checkBatch(ctx context.Context, t uuid.UUID, d *decision) error {
	until, err := s.checkSources(ctx, t, d.items)
	if err != nil {
		return err
	}
	active := slices.IndexFunc(until, func(at time.Time) bool { return !at.IsZero() })
	if active < 0 {
		return nil
	}
	first := d.items[active]
	snap, err := s.approvedRoute(ctx, t, first.Request)
	if err != nil {
		if !permanentFailure(err) {
			return err
		}
		for _, m := range d.items {
			if m.Target.State == Processing {
				m.Target.State, m.Target.Reason = Suppressed, "ROUTE_DISABLED"
			}
		}
		return nil
	}
	idx := first.Target.Branch
	if idx < 0 || idx >= len(snap.Bindings) || snap.Bindings[idx].Channel.Reference != first.Target.Channel {
		return ErrIntegrity
	}
	d.branch, d.route = snap.Bindings[idx], snap.Route
	d.deps = append(slices.Clone(snap.Dependencies), snap.Route)
	checks, err := s.batchRecipients(ctx, t, d, active)
	if err != nil {
		return err
	}
	for i, m := range d.items {
		if m.Target.State != Processing {
			continue
		}
		if err := d.include(m, checks[i], s.now(), until[i]); err != nil {
			return err
		}
	}
	return nil
}

// 值班组固定以各意图的发生时刻核验。其余相同依据只需在本轮复核一次，不跨事务缓存。
func (s *System) batchRecipients(ctx context.Context, t uuid.UUID, d *decision, active int) ([]targetCheck, error) {
	checks := make([]targetCheck, len(d.items))
	verify := func(ctx context.Context, i int) error {
		m := d.items[i]
		if m.Target.State != Processing {
			return nil
		}
		x, err := s.verifyRecipient(ctx, t, m.Request, candidate{Target: m.Target}, d.branch, true)
		if errors.Is(err, ErrDenied) || errors.Is(err, ErrUnverified) {
			m.Target.State, m.Target.Reason = Suppressed, "RECIPIENT_REVOKED"
			return nil
		}
		if err != nil {
			return err
		}
		checks[i] = x
		return nil
	}
	original := d.items[active].Target
	if slices.ContainsFunc(original.Recipient.Selectors, func(sel Selector) bool { return sel.Kind == OnCall }) {
		return checks, parallel(ctx, len(d.items), verify)
	}
	if err := verify(ctx, active); err != nil {
		return nil, err
	}
	for i, m := range d.items {
		if m.Target.State == Processing {
			m.Target.State, m.Target.Reason = original.State, original.Reason
			checks[i] = checks[active]
		}
	}
	return checks, nil
}

func (d *decision) include(m Member, x targetCheck, now, until time.Time) error {
	target := m.Target
	due, err := FirstAllowed(now, target.ExpiresAt, d.route.Definition.Availability, x.Contact, x.Quiet)
	if err != nil {
		return err
	}
	if due.IsZero() {
		target.State, target.Reason = Suppressed, "QUIET_UNTIL_EXPIRED"
		return nil
	}
	d.until = earlier(d.until, until)
	if due.After(d.due) {
		d.due = due
	}
	if d.expires.IsZero() || target.ExpiresAt.Before(d.expires) {
		d.expires = target.ExpiresAt
	}
	d.accepted = append(d.accepted, target)
	d.representative = m.Request
	d.address = x.Address
	return nil
}
