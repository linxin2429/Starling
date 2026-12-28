package biz

import (
	"context"
	"crypto/hmac"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// Probe 仅证明候选渠道连接能力，不能作为正式收件证据。
type Probe struct {
	ID, ActorID, RevisionID            uuid.UUID
	Channel                            Reference
	PolicyRevision, CredentialRevision int64
	Digest                             []byte
	Grants                             []Grant
	Result, Reason                     string
	CreatedAt, UpdatedAt               time.Time
}

func (s *System) localJob(t, id uuid.UUID, purpose string, ch *Resource, due, expires time.Time) dispatch.Job {
	job := dispatch.Job{Ref: dispatch.Ref{
		TenantID: t.String(), ObjectID: id.String(), DispatchID: s.ids.New().String(),
		ChannelID: ch.ID.String(), ChannelRevision: ch.Version, Channel: ch.Definition.ChannelType,
		PolicyRevision: s.policy, Purpose: purpose, Operation: dispatch.Send, MemberCount: 1,
		ExpiresAt: expires,
	}, Endpoint: ch.Definition.Endpoint, DueAt: due}
	if purpose == "PROBE" {
		job.Operation = dispatch.Probe
	}
	return job
}

// Probe 只供发起人查询当前测试，不返回地址、证书和原始握手结果。
func (s *System) Probe(ctx context.Context, a Actor, id uuid.UUID) (*Probe, error) {
	p, err := s.repo.Probe(ctx, a.TenantID, id)
	if err != nil {
		return nil, err
	}
	if !a.All || p.ActorID != a.UserID {
		return nil, ErrNotFound
	}
	return p, nil
}

// TestChannel 先提交候选任务和审计，再在事务外等待已登记的唯一探测结果。
func (s *System) TestChannel(ctx context.Context, e *Edit) (*Probe, error) {
	if !e.All {
		return nil, ErrDenied
	}
	result, err := s.mutate(ctx, &e.Call, func(ctx context.Context) (commit, error) {
		r, err := s.repo.Resource(ctx, e.TenantID, Channel, e.Reference)
		if err != nil {
			return nil, err
		}
		if !s.admitted(e.TenantID, r) {
			return nil, ErrDenied
		}
		if r.State == Disabled || r.State == Retired {
			return nil, ErrDisabled
		}
		if e.Expected > 0 && e.Expected != r.Sequence {
			return nil, ErrConflict
		}
		g, err := s.auth.Check(ctx, e.TenantID, []Grant{management(e.UserID, "notify:channel:test")})
		if err != nil {
			return nil, err
		}
		now := s.now()
		p := &Probe{
			ID: s.ids.New(), ActorID: e.UserID, RevisionID: r.RevisionID, Channel: r.Reference,
			PolicyRevision: s.policy, CredentialRevision: r.Approval.CredentialRevision,
			Digest: r.Digest, Grants: g,
			CreatedAt: now, UpdatedAt: now, Result: "INCONCLUSIVE",
		}
		if r.Definition.ChannelType == Inbox {
			if err := s.repo.ProbeInbox(ctx, e.Actor); err != nil {
				return nil, err
			}
			p.Result = "CONNECTED"
		}
		return func(ctx context.Context) (*Change, error) {
			return s.commitProbe(ctx, e.TenantID, r, p)
		}, nil
	})
	if err != nil {
		return nil, err
	}
	return s.awaitProbe(ctx, e.Actor, result.Probe)
}

func (s *System) awaitProbe(ctx context.Context, a Actor, p *Probe) (*Probe, error) {
	if p.Result != "INCONCLUSIVE" {
		return p, nil
	}
	deadline := p.CreatedAt.Add(10 * time.Second)
	ticker := s.clock.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for s.now().Before(deadline) {
		current, err := s.Probe(ctx, a, p.ID)
		if err != nil {
			return p, nil
		}
		if current.Result != "INCONCLUSIVE" {
			return current, nil
		}
		select {
		case <-ctx.Done():
			return p, nil
		case <-ticker.C():
		}
	}
	return p, nil
}

func (s *System) testTarget(ctx context.Context, t uuid.UUID, r *Resource, sel Selector,
	now time.Time,
) (*Target, string, error) {
	ch := r.Definition.ChannelType
	if !allowedSelector(sel, ch, true) || sel.Kind != Endpoint && sel.Kind != External && sel.Kind != User {
		return nil, "", ErrSelector
	}
	branch := Branch{Channel: r, Selectors: []Selector{sel}}
	if sel.Kind == External {
		c, err := s.repo.Resource(ctx, t, Contact, Reference{ID: sel.ID, Version: sel.Version})
		if err != nil {
			return nil, "", err
		}
		if c.State != Published {
			return nil, "", ErrUnverified
		}
		if _, err := s.auth.Check(ctx, t, c.Grants); err != nil {
			return nil, "", err
		}
		branch.Contacts = map[uuid.UUID]*Resource{sel.ID: c}
	}
	n := &Notification{Category: CategoryRule, CreatedAt: now, Intent: Intent{
		OccurredAt: now,
		ExpiresAt:  now.Add(10 * time.Minute),
	}}
	targets, err := s.targets(ctx, t, n, branch, 0)
	if err != nil {
		return nil, "", err
	}
	if len(targets) != 1 || targets[0].State != Processing {
		return nil, "", ErrUnverified
	}
	item := targets[0]
	item.ID = s.ids.New()
	item.DueAt = now
	item.Recipient.Selectors = []Selector{sel}
	check, err := s.verifyRecipient(ctx, t, n, item, branch, false)
	if err != nil {
		return nil, "", err
	}
	due, err := FirstAllowed(now, n.ExpiresAt, Schedule{}, check.Contact, check.Quiet)
	if err != nil {
		return nil, "", err
	}
	if !due.Equal(now) {
		return nil, "", ErrDenied
	}
	return item.Target, check.Address, nil
}

func sameTarget(x, y *Target) bool {
	return x.Channel == y.Channel && x.Recipient.UserRevision == y.Recipient.UserRevision &&
		x.Recipient.PreferenceRevision == y.Recipient.PreferenceRevision &&
		hmac.Equal(x.Recipient.AddressHash, y.Recipient.AddressHash)
}

// SendTest 通过固定样例执行一次真实渠道测试，不能向调用方自填的地址发信。
func (s *System) SendTest(ctx context.Context, e *Edit, sel Selector, confirm bool) (*Notification, error) {
	if !confirm || !e.All {
		return nil, ErrDenied
	}
	var hint *InboxMessage
	result, err := s.mutate(ctx, &e.Call, func(ctx context.Context) (commit, error) {
		ch, grants, err := s.testChannel(ctx, e)
		if err != nil {
			return nil, err
		}
		now := s.now()
		guard, err := s.repo.Guard(ctx, e.TenantID, false)
		if err != nil {
			return nil, err
		}
		item, address, err := s.testTarget(ctx, e.TenantID, ch, sel, now)
		if err != nil {
			return nil, err
		}
		n := &Notification{
			Intent: Intent{
				ID: s.ids.New(), ActionID: s.ids.New(), Source: SourceTest,
				BusinessKey: "test", OccurredAt: now, ExpiresAt: item.ExpiresAt,
			}, ActorID: e.UserID, Grants: grants,
			Category: CategoryRule, Outcome: Outcome{
				Revision:        1,
				DeliveryCapable: ch.Approval.DeliveryCapable,
			},
			CreatedAt: now, UpdatedAt: now,
		}
		item.NotificationID = n.ID
		job := s.localJob(e.TenantID, n.ID, SourceTest, ch, now, item.ExpiresAt)
		job.Content = testContent(ch, n.ID, address, now)
		return func(ctx context.Context) (*Change, error) {
			current, err := s.repo.Guard(ctx, e.TenantID, true)
			if err != nil {
				return nil, err
			}
			if !hmac.Equal(current, guard) {
				return nil, ErrConflict
			}
			hint, err = s.commitTest(ctx, e.TenantID, ch, n, item, job)
			if err != nil {
				return nil, err
			}
			return &Change{
				Entity: "channel", Action: "send_test", Name: ch.ID.String(),
				Notification: n,
			}, nil
		}, nil
	})
	if err != nil {
		return nil, err
	}
	if hint != nil {
		s.hint(ctx, e.TenantID, hint)
	}
	return result.Notification, nil
}

func testContent(ch *Resource, id uuid.UUID, address string, now time.Time) dispatch.Content {
	marker := fmt.Sprintf("%x", id[8:])
	c := dispatch.Content{Destination: address, Category: CategoryRule, Event: "TEST", Count: 1, OccurredAt: now}
	if cloud(ch.Definition.ChannelType) {
		c.TemplateID = ch.Definition.TestTemplate
		c.Parameters = []dispatch.Parameter{{Name: "marker", Value: marker}}
		c.SMSUnits = 1
	} else {
		c.Title = "Starling 渠道测试"
		c.Text = "测试标记 " + marker
	}
	return c
}

func (s *System) testCurrent(ctx context.Context, n *Notification, now time.Time) bool {
	return currentDispatch(ctx) && now.Before(n.CreatedAt.Add(time.Second)) && now.Before(n.ExpiresAt)
}

func (s *System) commitTest(ctx context.Context, t uuid.UUID, ch *Resource, n *Notification,
	item *Target, job dispatch.Job,
) (*InboxMessage, error) {
	if err := s.repo.Current(ctx, t, []*Resource{ch}); err != nil {
		return nil, err
	}
	group, err := uuid.Parse(job.DispatchID)
	if err != nil {
		return nil, ErrIntegrity
	}
	item.DispatchID = group
	now := s.now()
	if !now.Before(n.CreatedAt.Add(time.Second)) {
		return nil, ErrUnavailable
	}
	var hint *InboxMessage
	if item.Protocol == Inbox {
		hint, err = s.testInbox(ctx, t, n, item, job, now)
		if err != nil {
			return nil, err
		}
	} else if err := s.queue.Enqueue(ctx, job); err != nil {
		return nil, err
	}
	out, err := Reduce([]*Target{item})
	if err != nil {
		return nil, err
	}
	out.Revision = 1
	out.DeliveryCapable = n.DeliveryCapable
	n.Outcome = out
	n.Digest, err = s.fingerprint(t, "send_test", item)
	if err != nil {
		return nil, err
	}
	ok, err := s.repo.Bind(ctx, t, n)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrConflict
	}
	if err := s.repo.InsertTargets(ctx, t, []*Target{item}); err != nil {
		return nil, err
	}
	if item.Protocol == Inbox && !s.testCurrent(ctx, n, s.now()) {
		return nil, ErrUnavailable
	}
	return hint, nil
}

func (s *System) testInbox(ctx context.Context, t uuid.UUID, n *Notification, item *Target,
	job dispatch.Job, now time.Time,
) (*InboxMessage, error) {
	due, err := s.repo.InboxSlot(ctx, t, item.Recipient.UserID, now)
	if err != nil {
		return nil, err
	}
	if !due.IsZero() {
		return nil, ErrRate
	}
	now = s.now()
	if !s.testCurrent(ctx, n, now) {
		return nil, ErrUnavailable
	}
	hint := &InboxMessage{
		ID: s.ids.New(), UserID: item.Recipient.UserID, DispatchID: item.DispatchID, Category: CategoryRule,
		Title: job.Content.Title, Body: job.Content.Text, Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	if err := s.repo.InsertInbox(ctx, t, hint); err != nil {
		return nil, err
	}
	if !s.testCurrent(ctx, n, s.now()) {
		return nil, ErrUnavailable
	}
	item.State, item.EvidenceKind = Delivered, "INBOX_COMMIT"
	item.AcceptedAt, item.DeliveredAt = now, now
	return hint, nil
}

func (s *System) commitProbe(ctx context.Context, t uuid.UUID, r *Resource, p *Probe) (*Change, error) {
	now := p.CreatedAt
	if err := s.repo.Current(ctx, t, []*Resource{r}); err != nil {
		return nil, err
	}
	if err := s.repo.SaveProbe(ctx, t, p); err != nil {
		return nil, err
	}
	if p.Result != "CONNECTED" {
		job := s.localJob(t, p.ID, "PROBE", r, now, now.Add(10*time.Second))
		if err := s.queue.Enqueue(ctx, job); err != nil {
			return nil, err
		}
	}
	return &Change{Entity: "channel", Action: "test", Name: r.ID.String(), Probe: p}, nil
}

func (s *System) testChannel(ctx context.Context, e *Edit) (*Resource, []Grant, error) {
	ch, err := s.repo.Resource(ctx, e.TenantID, Channel, e.Reference)
	if err != nil {
		return nil, nil, err
	}
	if !s.admitted(e.TenantID, ch) {
		return nil, nil, ErrDenied
	}
	if ch.State != Published {
		return nil, nil, ErrDisabled
	}
	if cloud(ch.Definition.ChannelType) && ch.Definition.TestTemplate == "" {
		return nil, nil, errorx.InvalidField("test_template", "未配置已审核测试模板")
	}
	g := append([]Grant{management(e.UserID, "notify:channel:sendTest")}, ch.Grants...)
	grants, err := s.auth.Check(ctx, e.TenantID, g)
	if err != nil {
		return nil, nil, err
	}

	return ch, grants, nil
}
