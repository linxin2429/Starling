package biz

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// Denial 一项拒收依据，仅同一持有人在拒收后重新核验并明确同意才可解除。
type Denial struct {
	OwnerID     uuid.UUID
	External    bool
	Kind        string
	AddressHash []byte
	VerifiedAt  time.Time
}

// Personal 的所有本人查询都包含已认证主体；写方法必须与业务审计共用事务。
type Personal interface {
	Preference(ctx context.Context, a Actor) (*Preference, error)
	SavePreference(ctx context.Context, a Actor, p *Preference, previous int64) error
	Challenge(ctx context.Context, tenant, id uuid.UUID, lock bool) (*Challenge, error)
	Proof(ctx context.Context, a Actor, field string) (*Challenge, error)
	SaveChallenge(ctx context.Context, tenant uuid.UUID, c *Challenge, create bool) error
	InvalidateContact(ctx context.Context, tenant, id uuid.UUID) error
	Denied(ctx context.Context, tenant uuid.UUID, kind string, destination []byte) (bool, error)
	Deny(ctx context.Context, tenant uuid.UUID, d Denial) error
	Inbox(ctx context.Context, a Actor, id uuid.UUID, lock bool) (*InboxMessage, error)
	Inboxes(ctx context.Context, a Actor, p Page) ([]*InboxMessage, error)
	InboxSlot(ctx context.Context, tenant, user uuid.UUID, now time.Time) (time.Time, error)
	InsertInbox(ctx context.Context, tenant uuid.UUID, m *InboxMessage) error
	SaveInbox(ctx context.Context, a Actor, m *InboxMessage) error
	Unread(ctx context.Context, a Actor, now time.Time) (int32, error)
	Announcements(ctx context.Context, a Actor, now time.Time) ([]*Resource, error)
	ReadAt(ctx context.Context, a Actor, r *Resource) (time.Time, error)
	MarkAnnouncement(ctx context.Context, a Actor, id uuid.UUID, now time.Time) (time.Time, error)
}

func (p *Preference) allows(category string, ch dispatch.Channel) bool {
	if p.Disabled {
		return false
	}
	allowed := ch == Inbox
	for _, sub := range p.Subscriptions {
		if sub.Category != category || channelGroup(sub.Channel) != channelGroup(ch) {
			continue
		}
		if !sub.Enabled {
			return false
		}
		allowed = true
	}
	return allowed
}

func (p *Preference) needs(field string) bool {
	return !p.Disabled && slices.ContainsFunc(p.Subscriptions, func(sub Subscription) bool {
		return sub.Enabled && addressType(sub.Channel) == field
	})
}

func (p *Preference) validate() error {
	if p.Locale != "" {
		l, err := canonicalLocale(p.Locale)
		if err != nil {
			return err
		}
		p.Locale = l
	}
	if err := p.Quiet.validate(); err != nil {
		return err
	}
	seen := make(map[string]bool, len(p.Subscriptions))
	for _, sub := range p.Subscriptions {
		key := sub.Category + "/" + channelGroup(sub.Channel)
		if !validCategory(sub.Category) || seen[key] || endpointOnly(sub.Channel) {
			return errorx.InvalidField("subscriptions", "重复或不适用的订阅")
		}
		seen[key] = true
	}
	return nil
}

func (p *Preference) patch(input *Preference, fields []string) error {
	if len(fields) == 0 {
		return errorx.InvalidField("update_mask", "没有可更新的字段")
	}
	for _, field := range fields {
		switch field {
		case "disabled":
			p.Disabled = input.Disabled
		case "locale":
			p.Locale = input.Locale
		case "time_zone":
			p.Quiet.Zone = input.Quiet.Zone
		case "quiet_hours":
			p.Quiet.Windows = input.Quiet.Windows
		case "subscriptions":
			p.Subscriptions = input.Subscriptions
		default:
			return errorx.InvalidField("update_mask", "不支持的偏好字段")
		}
	}
	return p.validate()
}

func (s *System) verified(ctx context.Context, a Actor, field string) (*Challenge, error) {
	proof, err := s.repo.Proof(ctx, a, field)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := s.confirmSelf(ctx, a, proof); err != nil {
		if errors.Is(err, ErrUnverified) || errors.Is(err, ErrDenied) {
			return nil, nil
		}
		return nil, err
	}
	return proof, nil
}

func (s *System) preference(ctx context.Context, a Actor) (*Preference, map[string]*Challenge, error) {
	p, err := s.repo.Preference(ctx, a)
	if err != nil {
		return nil, nil, err
	}
	proofs := map[string]*Challenge{}
	for _, field := range []string{"EMAIL", "PHONE"} {
		proof, err := s.verified(ctx, a, field)
		if err != nil {
			return nil, nil, err
		}
		if proof != nil {
			proofs[field] = proof
		}
	}
	p.EmailVerified = proofs["EMAIL"] != nil
	p.PhoneVerified = proofs["PHONE"] != nil
	return p, proofs, nil
}

// Preference 在首次读取时只返回默认值，不创建用户行。
func (s *System) Preference(ctx context.Context, a Actor) (*Preference, error) {
	p, _, err := s.preference(ctx, a)
	return p, err
}

// UpdatePreference 核对本人地址和订阅，地址拒收与偏好同一事务生效。
func (s *System) UpdatePreference(ctx context.Context, call *Call, input *Preference, fields []string,
	expected int64,
) (*Preference, error) {
	if input.UserID != call.UserID {
		return nil, ErrNotFound
	}
	result, err := s.mutate(ctx, call, func(ctx context.Context) (commit, error) {
		p, proofs, err := s.preference(ctx, call.Actor)
		if err != nil {
			return nil, err
		}
		if expected > 0 && p.Revision != expected {
			return nil, ErrConflict
		}
		prior := *p
		if err := p.patch(input, fields); err != nil {
			return nil, err
		}
		if err := p.checkProofs(proofs); err != nil {
			return nil, err
		}
		p.Revision++
		p.rememberWithdrawal(&prior)
		p.UpdatedAt = s.now()
		if p.CreatedAt.IsZero() {
			p.CreatedAt = p.UpdatedAt
		}
		return func(ctx context.Context) (*Change, error) {
			if err := s.repo.SavePreference(ctx, call.Actor, p, prior.Revision); err != nil {
				return nil, err
			}
			if err := s.updateDenials(ctx, call.Actor, &prior, p, proofs); err != nil {
				return nil, err
			}
			return &Change{
				Entity: "preference", Action: "update", Name: call.UserID.String(),
				Preference: p,
			}, nil
		}, nil
	})
	if err != nil {
		return nil, err
	}
	return result.Preference, nil
}

// 禁用后立即重新启用，不得复活已在队列中的旧通知。只影响撤回过的订阅。
func (p *Preference) rememberWithdrawal(old *Preference) {
	if p.Withdrawals == nil {
		p.Withdrawals = make(map[string]int64)
	}
	for _, cat := range []string{CategoryAlarm, CategoryRule, CategorySecurity} {
		for _, ch := range []dispatch.Channel{Inbox, dispatch.SMTP, dispatch.AliSMS, dispatch.AliVoice} {
			if old.allows(cat, ch) && !p.allows(cat, ch) {
				p.Withdrawals[cat+"/"+channelGroup(ch)] = p.Revision
			}
		}
	}
}

func (s *System) updateDenials(ctx context.Context, a Actor, old, p *Preference, proofs map[string]*Challenge) error {
	for _, ch := range []dispatch.Channel{dispatch.SMTP, dispatch.AliSMS, dispatch.AliVoice} {
		deny := !old.Disabled && p.Disabled || s.newRefusal(old, p, ch)
		var enable bool
		for _, cat := range []string{CategoryAlarm, CategoryRule, CategorySecurity} {
			before, after := old.allows(cat, ch), p.allows(cat, ch)
			deny = deny || before && !after
			enable = enable || after && !before
		}
		if !deny && !enable {
			continue
		}
		if enable && !deny && !s.gate.External(a.TenantID) {
			return ErrDenied
		}
		if err := s.recordDenial(ctx, a, ch, proofs[addressType(ch)], deny); err != nil {
			return err
		}
	}
	return nil
}

func (s *System) recordDenial(ctx context.Context, a Actor, ch dispatch.Channel, proof *Challenge, deny bool) error {
	if proof == nil {
		stored, err := s.repo.Proof(ctx, a, addressType(ch))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		proof = stored
	}
	d := Denial{OwnerID: a.UserID, Kind: channelGroup(ch), AddressHash: proof.AddressHash}
	if !deny {
		d.VerifiedAt = proof.VerifiedAt
	}
	return s.repo.Deny(ctx, a.TenantID, d)
}

// Inbox 读取不会改变站内信的已读状态。
func (s *System) Inbox(ctx context.Context, a Actor, id uuid.UUID) (*InboxMessage, error) {
	m, err := s.repo.Inbox(ctx, a, id, false)
	if err != nil {
		return nil, err
	}
	if !m.DeletedAt.IsZero() {
		return nil, ErrNotFound
	}
	return m, nil
}

// Inboxes 按本人、保留边界和观察时刻返回站内信。
func (s *System) Inboxes(ctx context.Context, a Actor, p Page) ([]*InboxMessage, error) {
	return s.repo.Inboxes(ctx, a, p)
}

// MarkInbox 在持锁事务中完成第一次标读或删除，提交后才发提示。
func (s *System) MarkInbox(ctx context.Context, call *Call, id uuid.UUID, remove bool) (*InboxMessage, error) {
	changed := false
	result, err := s.mutate(ctx, call, func(context.Context) (commit, error) {
		return func(ctx context.Context) (*Change, error) {
			return s.changeInbox(ctx, call.Actor, id, remove, &changed)
		}, nil
	})
	if err != nil {
		return nil, err
	}
	if changed {
		s.hint(ctx, call.TenantID, result.Inbox)
	}
	return result.Inbox, nil
}

func (s *System) hint(ctx context.Context, tenant uuid.UUID, m *InboxMessage) {
	// 提示是可损的。用户通过有权限的查询恢复，提示故障不能回滚已经提交的投递。
	if err := s.signals.Inbox(ctx, tenant, m); err != nil {
		s.metrics.Inbox(ctx, "hint_error", 0)
	}
}

// Unread 分别统计站内信与当前本人仍可见的公告。
func (s *System) Unread(ctx context.Context, a Actor) (int32, int32, time.Time, error) {
	at := s.now()
	count, err := s.repo.Unread(ctx, a, at)
	if err != nil {
		return 0, 0, at, err
	}
	anns, err := s.Announcements(ctx, a, Page{Limit: 100})
	if err != nil {
		return 0, 0, at, err
	}
	var unread int32
	for _, ann := range anns {
		if ann.ReadAt.IsZero() {
			unread++
		}
	}
	return count, unread, at, nil
}

func (p *Preference) checkProofs(proofs map[string]*Challenge) error {
	for _, field := range []string{"EMAIL", "PHONE"} {
		if p.needs(field) && proofs[field] == nil {
			return ErrUnverified
		}
	}
	return nil
}

func (s *System) changeInbox(ctx context.Context, a Actor, id uuid.UUID, remove bool, changed *bool) (*Change, error) {
	m, err := s.repo.Inbox(ctx, a, id, true)
	if err != nil {
		return nil, err
	}
	change := &Change{Entity: "inbox", Action: "read", Name: id.String(), Inbox: m}
	if remove {
		change.Action = "delete"
	}
	if remove && !m.DeletedAt.IsZero() || !remove && !m.ReadAt.IsZero() && m.DeletedAt.IsZero() {
		change.Noop = true
		return change, nil
	}
	if !m.DeletedAt.IsZero() {
		return nil, ErrNotFound
	}
	m.UpdatedAt = s.now()
	if remove {
		m.DeletedAt = m.UpdatedAt
		m.Body = ""
		m.Title = ""
	} else {
		m.ReadAt = m.UpdatedAt
	}
	m.Revision++
	if err := s.repo.SaveInbox(ctx, a, m); err != nil {
		return nil, err
	}
	*changed = true
	return change, nil
}

// 首次明确退订也要阻断同地址的外部联系人，不能只检查曾经开启的订阅。
func (*System) newRefusal(old, p *Preference, kind dispatch.Channel) bool {
	for _, sub := range p.Subscriptions {
		if sub.Enabled || channelGroup(sub.Channel) != channelGroup(kind) {
			continue
		}
		already := slices.ContainsFunc(old.Subscriptions, func(prior Subscription) bool {
			return !prior.Enabled && prior.Category == sub.Category &&
				channelGroup(prior.Channel) == channelGroup(kind)
		})
		if !already {
			return true
		}
	}
	return false
}
