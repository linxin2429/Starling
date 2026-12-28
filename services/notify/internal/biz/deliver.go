package biz

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

type decision struct {
	items               []Member
	deps                []*Resource
	until, due, expires time.Time
	accepted            []*Target
	branch              Branch
	route               *Resource
	representative      *Notification
	address             string
	content             dispatch.Content
}

func (d *decision) render() error {
	if len(d.accepted) == 0 {
		return nil
	}
	n, t := d.representative, d.accepted[0]
	sample := Sample{
		Channel: t.Protocol, Source: n.Source, Locale: t.Recipient.Locale, Zone: t.Recipient.Zone,
		RouteLocale: d.route.Definition.DefaultLocale, Variables: n.Variables,
	}
	if len(d.accepted) > 1 {
		sample.MemberCount = len(d.accepted)
	}
	v, err := Render(&d.branch.Template.Definition, sample)
	if err != nil {
		return err
	}
	if len(v.Missing) > 0 {
		return templateError("variables", "缺失必填变量")
	}
	content := v.Content
	content.Destination = d.address
	content.Category = n.Category
	content.OccurredAt = n.OccurredAt
	for _, x := range n.Variables {
		switch x.Key {
		case "event", "event_type":
			content.Event = x.Text
		case "level", "severity":
			content.Severity = int(x.Integer)
		case "count":
			content.Count = int(x.Integer)
		}
	}
	if content.Event == "" {
		content.Event = n.EventType
	}
	if content.Count == 0 {
		content.Count = 1
	}
	if sample.MemberCount > 0 {
		content.Count = sample.MemberCount
	}
	d.content = content
	return nil
}

func (s *System) decide(ctx context.Context, t, id uuid.UUID) (*decision, error) {
	items, err := s.repo.Members(ctx, t, id, false)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 || len(items) > 50 {
		return nil, ErrIntegrity
	}
	for _, m := range items {
		deadline(ctx, m.Target.ExpiresAt)
	}
	d := &decision{items: items, until: s.now().Add(time.Second)}
	if err := s.checkBatch(ctx, t, d); err != nil {
		return nil, err
	}
	if !s.now().Before(d.until) {
		return nil, ErrUnavailable
	}
	return d, nil
}

func (s *System) deliver(ctx context.Context, w Work) error {
	ctx, checks := beginChecks(ctx)
	guard, err := s.repo.Guard(ctx, w.TenantID, false)
	if err != nil {
		return err
	}
	d, err := s.decide(ctx, w.TenantID, w.ObjectID)
	if err != nil {
		return err
	}
	if err := d.render(); err != nil {
		for _, t := range d.accepted {
			t.State, t.Reason = Failed, "TEMPLATE_INVALID"
		}
		d.accepted = nil
	}
	var hint *InboxMessage
	err = s.repo.Tx(ctx, w.TenantID, func(ctx context.Context) error {
		hint = nil
		if err := s.lockMembers(ctx, w, d, guard); err != nil {
			return err
		}
		if !checks.canDispatch() {
			return ErrUnavailable
		}
		hint, err = s.commitDelivery(ctx, w, d)
		if err == nil && !d.current(ctx, s.now()) {
			return ErrUnavailable
		}
		return err
	})
	if err != nil {
		return err
	}
	s.afterDelivery(ctx, w.TenantID, d, hint)
	return nil
}

func (s *System) afterDelivery(ctx context.Context, t uuid.UUID, d *decision, hint *InboxMessage) {
	for _, item := range d.items {
		if item.Target.SLIResult == "good" || item.Target.SLIResult == "bad" {
			objective := "inbox"
			if item.Target.Protocol != Inbox {
				objective = "dispatch"
			}
			s.metrics.SLI(ctx, objective, item.Target.SLIResult == "good")
		}
	}
	if hint != nil {
		s.hint(ctx, t, hint)
		s.metrics.Merged(ctx, "inbox", len(d.accepted)-1)
		for _, item := range d.accepted {
			latency := hint.CreatedAt.Sub(item.EligibleAt)
			s.metrics.Inbox(ctx, "ok", latency)
		}
	}
}

func sameMembers(locked, planned []Member) bool {
	return slices.EqualFunc(locked, planned, func(a, b Member) bool {
		return a.Target.ID == b.Target.ID && a.Target.DispatchID == b.Target.DispatchID &&
			a.Request.Revision == b.Request.Revision && a.Target.State == Processing
	})
}

func (d *decision) current(ctx context.Context, at time.Time) bool {
	return currentDispatch(ctx) && at.Before(d.until) && (len(d.accepted) == 0 || at.Before(d.expires))
}

func (s *System) commitDelivery(ctx context.Context, w Work, d *decision) (*InboxMessage, error) {
	now := s.now()
	if !d.current(ctx, now) {
		return nil, ErrUnavailable
	}
	t := w.TenantID
	if len(d.accepted) > 0 && now.Before(d.due) {
		return nil, s.repo.Finish(ctx, w, d.due)
	}
	var hint *InboxMessage
	if len(d.accepted) > 0 && d.accepted[0].Protocol == Inbox {
		var next time.Time
		var err error
		hint, next, err = s.deliverInbox(ctx, w, d, now)
		if err != nil {
			return nil, err
		}
		if !next.IsZero() {
			return nil, s.repo.Finish(ctx, w, next)
		}
	} else if len(d.accepted) > 0 {
		if err := s.enqueue(ctx, t, w.ObjectID, d); err != nil {
			return nil, err
		}
	}
	for _, m := range d.items {
		if m.Target.State == Processing {
			continue
		}
		if m.Target.State != Delivered {
			m.Target.DispatchID = uuid.Nil
		}
		if err := s.changeTarget(ctx, t, m); err != nil {
			return nil, err
		}
	}
	return hint, s.repo.Finish(ctx, w, time.Time{})
}

func (s *System) enqueue(ctx context.Context, t, id uuid.UUID, d *decision) error {
	ch := d.branch.Channel
	ready := s.now()
	for _, item := range d.accepted {
		if !item.EligibleAt.IsZero() {
			ready = earlier(ready, item.EligibleAt)
		}
	}
	job := dispatch.Job{
		Ref: dispatch.Ref{
			TenantID: t.String(), ObjectID: id.String(), DispatchID: id.String(), Purpose: "BUSINESS",
			ChannelID: ch.ID.String(), ChannelRevision: ch.Version, PolicyRevision: s.policy,
			Channel:   ch.Definition.ChannelType,
			Operation: dispatch.Send, MemberCount: len(d.accepted), ExpiresAt: d.expires,
		},
		Endpoint: ch.Definition.Endpoint, Content: d.content, DueAt: ready,
	}
	return s.queue.Enqueue(ctx, job)
}

func (s *System) changeTarget(ctx context.Context, t uuid.UUID, m Member) error {
	m.Target.UpdatedAt = s.now()
	if err := s.repo.UpdateTarget(ctx, t, m.Target); err != nil {
		return err
	}
	if err := s.publish(ctx, t, m.Request); err != nil {
		return err
	}
	s.metrics.Target(ctx, string(m.Target.Protocol), string(m.Target.State), m.Target.Reason)
	return nil
}

func permanentFailure(err error) bool {
	return errors.Is(err, ErrDenied) || errors.Is(err, ErrDisabled) || errors.Is(err, ErrUnverified) ||
		errorx.IsCode(err, errorx.CodeNotFound) || errorx.IsCode(err, errorx.CodeInvalidArgument)
}

func (s *System) deliverInbox(ctx context.Context, w Work, d *decision,
	now time.Time,
) (*InboxMessage, time.Time, error) {
	t := w.TenantID
	user := d.accepted[0].Recipient.UserID
	next, err := s.repo.InboxSlot(ctx, t, user, now)
	if err != nil {
		return nil, time.Time{}, err
	}
	if !next.IsZero() {
		return nil, next, nil
	}
	now = s.now()
	if !d.current(ctx, now) {
		return nil, time.Time{}, ErrUnavailable
	}
	hint := &InboxMessage{
		ID: s.ids.New(), UserID: user, DispatchID: w.ObjectID, Category: d.content.Category,
		Title: d.content.Title, Body: d.content.Text, Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	if err := s.repo.InsertInbox(ctx, t, hint); err != nil {
		return nil, time.Time{}, err
	}
	if !d.current(ctx, s.now()) {
		return nil, time.Time{}, ErrUnavailable
	}
	for _, item := range d.accepted {
		item.State, item.EvidenceKind = Delivered, "INBOX_COMMIT"
		item.AcceptedAt, item.DeliveredAt = now, now
	}
	return hint, time.Time{}, nil
}

func (s *System) lockMembers(ctx context.Context, w Work, d *decision, guard []byte) error {
	current, guardErr := s.repo.Guard(ctx, w.TenantID, true)
	if guardErr != nil {
		return guardErr
	}
	if !bytes.Equal(current, guard) {
		return ErrConflict
	}
	if err := s.repo.Lease(ctx, w); err != nil {
		return err
	}
	if err := s.repo.Current(ctx, w.TenantID, d.deps); err != nil {
		return err
	}
	if err := s.repo.Seal(ctx, w.TenantID, w.ObjectID); err != nil {
		return err
	}
	items, err := s.repo.Members(ctx, w.TenantID, w.ObjectID, true)
	if err != nil {
		return err
	}
	if !sameMembers(items, d.items) {
		return ErrConflict
	}
	return nil
}
