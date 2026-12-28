package biz

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// Challenge 是地址持有证明的独立快照。口令只以租户和挑战 ID 分离的 HMAC 持久化。
type Challenge struct {
	ID, UserID, ContactID                           uuid.UUID
	Field                                           string
	UserRevision                                    int64
	Channel                                         Reference
	Subject                                         Grant
	Candidate, CodeHash, AddressHash                []byte
	CreatedAt, ExpiresAt, VerifiedAt, InvalidatedAt time.Time
	Failures                                        int
	ConsentRef                                      string
	Sequence                                        int64
}

// Verify 是本人核验或外部联系人核验的预期条件。
type Verify struct {
	Call
	ChallengeID, ContactID uuid.UUID
	Expected               int64
	Code, ConsentRef       string
}

func (s *System) destination(t uuid.UUID, field, addr string) []byte {
	return s.sign(t, "destination/"+field, []byte(addr))
}

func (s *System) oneUser(ctx context.Context, a Actor, field string) (Recipient, error) {
	sel := []Selector{{Kind: User, ID: a.UserID}}
	users, err := s.auth.Recipients(ctx, a.TenantID, sel, field, []uuid.UUID{a.UserID})
	if err != nil {
		return Recipient{}, err
	}
	if len(users) != 1 || users[0].UserID != a.UserID || users[0].Revision < 1 || !users[0].Available {
		return Recipient{}, ErrUnverified
	}
	ch := dispatch.SMTP
	if field == "PHONE" {
		ch = dispatch.AliSMS
	}
	address, err := dispatch.NormalizeAddress(ch, users[0].Address)
	if err != nil {
		return Recipient{}, ErrUnverified
	}
	users[0].Address = address
	return users[0], nil
}

func (s *System) confirmSelf(ctx context.Context, a Actor, c *Challenge) error {
	if c.UserID != a.UserID || c.Subject.UserID != a.UserID || c.Subject.Purpose != "SELF_ADDRESS_VERIFY" ||
		!c.InvalidatedAt.IsZero() || c.UserRevision <= 0 {
		return ErrUnverified
	}
	if _, err := s.auth.Check(ctx, a.TenantID, []Grant{c.Subject}); err != nil {
		return err
	}
	person, err := s.oneUser(ctx, a, c.Field)
	if err != nil {
		return err
	}
	if c.UserRevision != person.Revision ||
		!hmac.Equal(c.AddressHash, s.destination(a.TenantID, c.Field, person.Address)) {
		return ErrUnverified
	}
	return nil
}

func (s *System) verificationChannel(ctx context.Context, t uuid.UUID, ch *Resource, field string) error {
	if ch.State != Published || !ch.Definition.Verification || addressType(ch.Definition.ChannelType) != field {
		return ErrUnverified
	}
	_, err := s.auth.Check(ctx, t, ch.Grants)
	return err
}

// RequestSelf 固定使用已批准的验证渠道，地址和授权均从 IAM 本人视图取得。
func (s *System) RequestSelf(ctx context.Context, call *Call, field string) (*Challenge, error) {
	if field != "EMAIL" && field != "PHONE" {
		return nil, errorx.InvalidField("address_type", "地址类型无效")
	}
	result, err := s.mutate(ctx, call, func(ctx context.Context) (commit, error) {
		if !s.gate.External(call.TenantID) {
			return nil, ErrDenied
		}
		g, err := s.auth.Check(ctx, call.TenantID, []Grant{{
			UserID:  call.UserID,
			Purpose: "SELF_ADDRESS_VERIFY",
		}})
		if err != nil {
			return nil, err
		}
		user, err := s.oneUser(ctx, call.Actor, field)
		if err != nil {
			return nil, err
		}
		ch, err := s.repo.VerificationChannel(ctx, call.TenantID, field)
		if err != nil {
			return nil, err
		}
		if err := s.verificationChannel(ctx, call.TenantID, ch, field); err != nil {
			return nil, err
		}
		c := &Challenge{UserID: user.UserID, Field: field, UserRevision: user.Revision, Subject: g[0]}
		return s.challengeCommit(call, c, ch, user.Address, nil, nil)
	})
	if err != nil {
		return nil, err
	}
	return result.Challenge, nil
}

// RequestContact 以独立审批人复核候选摘要和验证渠道，登记批准与挑战为同一原子操作。
func (s *System) RequestContact(ctx context.Context, e *Edit) (*Challenge, error) {
	if !e.All {
		return nil, ErrDenied
	}
	result, err := s.mutate(ctx, &e.Call, func(ctx context.Context) (commit, error) {
		if !s.gate.External(e.TenantID) {
			return nil, ErrDenied
		}
		old, err := s.repo.Resource(ctx, e.TenantID, Contact, e.Reference)
		if err != nil {
			return nil, err
		}
		if old.State != Review || old.Editor == e.UserID || old.Submitter == e.UserID ||
			!hmac.Equal(e.Digest, old.Digest) {
			return nil, ErrApproval
		}
		if e.Expected != old.Sequence {
			return nil, ErrConflict
		}
		if !old.Definition.Consent.ExpiresAt.After(s.now()) {
			return nil, ErrUnverified
		}
		deps, err := s.dependencies(ctx, e.TenantID, old)
		if err != nil {
			return nil, err
		}
		g := append([]Grant{management(e.UserID, "notify:contact:requestVerification")}, old.Grants...)
		grants, err := s.auth.Check(ctx, e.TenantID, g)
		if err != nil {
			return nil, err
		}
		next := *old
		next.Approver = e.UserID
		next.ApprovedAt = s.now()
		next.UpdatedAt = next.ApprovedAt
		next.State = Verifying
		next.Grants = grants
		next.Sequence++
		c := &Challenge{
			ContactID: next.ID, Candidate: next.Digest, Subject: grants[0], Sequence: next.Sequence,
			Field: addressType(deps[0].Definition.ChannelType),
		}
		return s.challengeCommit(&e.Call, c, deps[0], old.Definition.Address, old, &next)
	})
	if err != nil {
		return nil, err
	}
	return result.Challenge, nil
}

func (s *System) challengeCommit(call *Call, c *Challenge, ch *Resource, address string,
	old, next *Resource,
) (commit, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(100_000_000))
	if err != nil {
		return nil, fmt.Errorf("notify: 生成挑战: %w", err)
	}
	code := fmt.Sprintf("%08d", n)
	c.ID = s.ids.New()
	c.CreatedAt = s.now()
	c.ExpiresAt = c.CreatedAt.Add(10 * time.Minute)
	c.Channel = ch.Reference
	c.CodeHash = s.sign(call.TenantID, "challenge", c.ID[:], []byte(code))
	c.AddressHash = s.destination(call.TenantID, c.Field, address)
	job := s.localJob(call.TenantID, c.ID, "VERIFY", ch, c.CreatedAt, c.ExpiresAt)
	job.Content = verificationContent(ch, code, address)
	return func(ctx context.Context) (*Change, error) {
		if !s.now().Before(c.CreatedAt.Add(5 * time.Second)) {
			return nil, ErrUnavailable
		}
		if err := s.repo.Current(ctx, call.TenantID, []*Resource{ch}); err != nil {
			return nil, err
		}
		item := &Change{Entity: "preference", Action: "request_verification", Name: c.ID.String(), Challenge: c}
		if next != nil {
			if err := s.repo.Save(ctx, call.TenantID, old, next, false); err != nil {
				return nil, err
			}
			item.Entity = "contact"
			item.Name = next.ID.String()
		}
		if err := s.repo.SaveChallenge(ctx, call.TenantID, c, true); err != nil {
			return nil, err
		}
		if err := s.queue.Enqueue(ctx, job); err != nil {
			return nil, err
		}
		return item, nil
	}, nil
}

func verificationContent(ch *Resource, code, address string) dispatch.Content {
	c := dispatch.Content{Destination: address}
	if ch.Definition.ChannelType == dispatch.SMTP {
		c.Title = "Starling 地址验证"
		c.Text = "验证码为 " + code + "，10 分钟内有效。请勿转发。"
	} else {
		c.TemplateID = ch.Definition.VerificationTemplate
		c.Parameters = []dispatch.Parameter{{Name: "code", Value: code}}
		c.SMSUnits = 1
	}
	return c
}

func (s *System) revokeContact(ctx context.Context, t uuid.UUID, old, next *Resource) error {
	if old.Definition.Address == next.Definition.Address && next.State != Disabled && next.State != Retired &&
		old.State != Verifying && old.State != Published {
		return nil
	}
	if err := s.repo.InvalidateContact(ctx, t, next.ID); err != nil {
		return err
	}
	if old.State != Published {
		return nil
	}
	for _, ch := range old.Definition.Consent.Channels {
		fp := s.destination(t, addressType(ch), old.Definition.Address)
		if err := s.repo.Deny(ctx, t, Denial{
			OwnerID: old.ID, External: true,
			Kind: channelGroup(ch), AddressHash: fp,
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *System) verifiedCandidate(ctx context.Context, v *Verify, c *Challenge) (*Resource, error) {
	if c.ContactID != v.ContactID || c.ContactID == uuid.Nil && c.UserID != v.UserID ||
		c.ContactID != uuid.Nil && (!v.All || c.UserID != uuid.Nil) {
		return nil, ErrNotFound
	}
	if !c.VerifiedAt.IsZero() || !c.InvalidatedAt.IsZero() {
		return nil, ErrUnverified
	}
	if v.ContactID == uuid.Nil {
		return nil, s.confirmSelf(ctx, v.Actor, c)
	}
	return s.verifyContact(ctx, v, c)
}

func (s *System) verifyContact(ctx context.Context, v *Verify, c *Challenge) (*Resource, error) {
	r, err := s.repo.Resource(ctx, v.TenantID, Contact, Reference{ID: c.ContactID})
	if err != nil {
		return nil, err
	}
	if r.Sequence != v.Expected || c.Sequence != r.Sequence {
		return nil, ErrConflict
	}
	if r.State != Verifying || !hmac.Equal(c.Candidate, r.Digest) || !r.Definition.Consent.ExpiresAt.
		After(s.now()) {
		return nil, ErrUnverified
	}
	if _, err := s.auth.Check(ctx, v.TenantID, r.Grants); err != nil {
		return nil, err
	}
	return r, nil
}

// Verify 核验当前身份与修订。无效口令会提交失败次数，达到上限即作废。
func (s *System) Verify(ctx context.Context, v *Verify) (*Change, error) {
	if v.ContactID != uuid.Nil && v.ConsentRef == "" {
		return nil, ErrUnverified
	}
	result, err := s.mutate(ctx, &v.Call, func(ctx context.Context) (commit, error) {
		if !s.gate.External(v.TenantID) {
			return nil, ErrDenied
		}
		before := s.now()
		c, err := s.repo.Challenge(ctx, v.TenantID, v.ChallengeID, false)
		if err != nil {
			return nil, err
		}
		r, err := s.verifiedCandidate(ctx, v, c)
		if err != nil {
			return nil, err
		}
		ch, err := s.repo.Resource(ctx, v.TenantID, Channel, c.Channel)
		if err != nil {
			return nil, err
		}
		if err := s.verificationChannel(ctx, v.TenantID, ch, c.Field); err != nil {
			return nil, err
		}
		return func(ctx context.Context) (*Change, error) {
			return s.confirmCode(ctx, v, c, r, ch, before)
		}, nil
	})
	if err != nil {
		return nil, err
	}
	if result.VerificationFailed {
		return nil, ErrUnverified
	}
	return result, nil
}

func (s *System) completeVerification(ctx context.Context, v *Verify, c *Challenge, r *Resource) (*Change, error) {
	now := s.now()
	hash := s.sign(v.TenantID, "challenge", c.ID[:], []byte(v.Code))
	expired := !now.Before(c.ExpiresAt)
	ok := !expired && hmac.Equal(hash, c.CodeHash)
	c.recordResult(ok, expired, now, v.ConsentRef)
	if err := s.repo.SaveChallenge(ctx, v.TenantID, c, false); err != nil {
		return nil, err
	}
	res := &Change{Entity: "preference", Action: "verify", Name: c.ID.String(), VerificationFailed: !ok}
	if r != nil {
		res.Entity = "contact"
		res.Name = r.ID.String()
		if !ok && c.InvalidatedAt.IsZero() {
			return res, nil
		}
		next := *r
		next.Sequence++
		next.UpdatedAt = now
		next.State = Published
		if !ok {
			next.State = Review
			next.Approver = uuid.Nil
			next.ApprovedAt = time.Time{}
			next.Grants = next.Grants[1:]
		}
		if err := s.repo.Save(ctx, v.TenantID, r, &next, false); err != nil {
			return nil, err
		}
		res.Resource = &next
	} else if ok {
		p, err := s.repo.Preference(ctx, v.Actor)
		if err != nil {
			return nil, err
		}
		p.EmailVerified = c.Field == "EMAIL"
		p.PhoneVerified = c.Field == "PHONE"
		res.Preference = p
	}
	if ok && r != nil {
		if err := s.releaseDenials(ctx, v.TenantID, c, r); err != nil {
			return nil, err
		}
	}
	return res, nil
}

func (s *System) releaseDenials(ctx context.Context, t uuid.UUID, c *Challenge, r *Resource) error {
	for _, ch := range r.Definition.Consent.Channels {
		if addressType(ch) != c.Field {
			continue
		}
		if err := s.repo.Deny(ctx, t, Denial{
			OwnerID: c.ContactID, External: true, Kind: channelGroup(ch),
			AddressHash: c.AddressHash, VerifiedAt: c.VerifiedAt,
		}); err != nil {
			return err
		}
	}
	return nil
}

// verifiedAddress 复核发送时的本人地址，不依赖首次解析的可变地址原文。
func (s *System) verifiedAddress(ctx context.Context, a Actor, field string, person Recipient) error {
	proof, err := s.repo.Proof(ctx, a, field)
	if errors.Is(err, ErrNotFound) {
		return ErrUnverified
	}
	if err != nil {
		return err
	}
	return s.matchAddress(ctx, a, field, person, proof)
}

func (s *System) matchAddress(ctx context.Context, a Actor, field string,
	person Recipient, proof *Challenge,
) error {
	if proof == nil || proof.UserID != a.UserID || proof.Field != field || proof.Subject.UserID != a.UserID ||
		proof.UserRevision != person.Revision || !proof.InvalidatedAt.IsZero() || proof.VerifiedAt.IsZero() ||
		!hmac.Equal(proof.AddressHash, s.destination(a.TenantID, field, person.Address)) {
		return ErrUnverified
	}
	if _, err := s.auth.Check(ctx, a.TenantID, []Grant{proof.Subject}); err != nil {
		return err
	}
	return nil
}

func (s *System) confirmCode(ctx context.Context, v *Verify, c *Challenge, r, ch *Resource,
	before time.Time,
) (*Change, error) {
	if !s.now().Before(before.Add(5 * time.Second)) {
		return nil, ErrUnavailable
	}
	if err := s.repo.Current(ctx, v.TenantID, []*Resource{ch}); err != nil {
		return nil, err
	}
	locked, err := s.repo.Challenge(ctx, v.TenantID, c.ID, true)
	if err != nil {
		return nil, err
	}
	if !hmac.Equal(c.CodeHash, locked.CodeHash) || len(locked.CodeHash) == 0 ||
		!locked.VerifiedAt.IsZero() || !locked.InvalidatedAt.IsZero() {
		return nil, ErrUnverified
	}
	return s.completeVerification(ctx, v, locked, r)
}

func (c *Challenge) recordResult(ok, expired bool, now time.Time, consent string) {
	if ok {
		c.CodeHash = nil
		c.VerifiedAt = now
		c.ConsentRef = consent
	} else {
		c.Failures++
		if expired || c.Failures >= 5 {
			c.CodeHash = nil
			c.InvalidatedAt = now
		}
	}
}
