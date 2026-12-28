package biz

import (
	"crypto/rand"
	"regexp"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func (f *fixture) last(t *testing.T, purpose string) dispatch.Job {
	t.Helper()
	require.NotEmpty(t, f.jobs)
	job := f.jobs[len(f.jobs)-1]
	require.Equal(t, purpose, job.Purpose)
	return job
}

func (f *fixture) authorized(t *testing.T, job dispatch.Job) dispatch.Permit {
	t.Helper()
	p, err := f.s.Authorize(t.Context(), job.Ref)
	require.NoError(t, err)
	require.True(t, p.Allowed)
	require.Positive(t, p.CredentialRevision)
	require.NoError(t, f.s.CheckCurrent(t.Context(), job.Ref, p))
	require.NoError(t, f.s.CheckCredential(t.Context(), job.Ref, p.CredentialRevision))
	return p
}

func (f *fixture) code(t *testing.T) string {
	t.Helper()
	job := f.last(t, "VERIFY")
	f.authorized(t, job)
	code := regexp.MustCompile(`\d{8}`).FindString(job.Content.Text)
	require.Len(t, code, 8)
	return code
}

func (f *fixture) verifySelf(t *testing.T, a Actor) *Challenge {
	t.Helper()
	ctx := t.Context()
	c, err := f.s.RequestSelf(ctx, new(request(a)), "EMAIL")
	require.NoError(t, err)
	reply, err := f.s.Verify(ctx, &Verify{Call: request(a), ChallengeID: c.ID, Code: f.code(t)})
	require.NoError(t, err)
	require.True(t, reply.Preference.EmailVerified)
	proof, err := f.Proof(ctx, a, "EMAIL")
	require.NoError(t, err)
	require.Empty(t, proof.CodeHash)
	return proof
}

func (f *fixture) proposeContact(t *testing.T, ch *Resource) *Resource {
	t.Helper()
	contact := f.create(t, Contact, Definition{
		DisplayName: "应急联系人", Address: "staff@EXAMPLE.test", Locale: "en",
		Consent: Consent{
			Categories: []string{CategoryRule, CategoryAlarm},
			Channels:   []dispatch.Channel{dispatch.SMTP}, ExpiresAt: f.clock.Now().Add(24 * time.Hour),
		},
	})
	submit := op(f.editor, contact, "submit")
	submit.Verification = ch.Reference
	c, err := f.s.Edit(t.Context(), submit)
	require.NoError(t, err)
	require.Equal(t, Review, c.State)
	return c
}

func (f *fixture) contact(t *testing.T, ch *Resource) *Resource {
	t.Helper()
	c := f.proposeContact(t, ch)
	ctx := t.Context()
	_, err := f.s.RequestContact(ctx, op(f.editor, c, "request"))
	require.ErrorIs(t, err, ErrApproval)
	challenge, err := f.s.RequestContact(ctx, op(f.reviewer, c, "request"))
	require.NoError(t, err)
	v := &Verify{
		Call: request(f.editor), ChallengeID: challenge.ID, ContactID: c.ID,
		Expected: challenge.Sequence, Code: f.code(t),
	}
	_, err = f.s.Verify(ctx, v)
	require.ErrorIs(t, err, ErrUnverified)
	v.ConsentRef = idgen.NewString()
	res, err := f.s.Verify(ctx, v)
	require.NoError(t, err)
	require.Equal(t, Published, res.Resource.State)
	return res.Resource
}

func TestAddressProofAndSubscription(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	s, a := f.s, f.editor
	_, err := s.RequestSelf(ctx, new(request(a)), "DEVICE")
	require.Error(t, err)
	_, err = s.RequestSelf(ctx, new(request(a)), "EMAIL")
	require.ErrorIs(t, err, ErrUnverified)
	ch := f.publish(t, f.create(t, Channel, mailDefinition()))
	sub := Subscription{Category: CategoryRule, Channel: dispatch.SMTP, Enabled: true}
	p := &Preference{UserID: a.UserID, Subscriptions: []Subscription{sub}}
	mask := []string{"subscriptions"}
	_, err = s.UpdatePreference(ctx, new(request(a)), p, mask, 1)
	require.ErrorIs(t, err, ErrUnverified)
	proof := f.verifySelf(t, a)
	before, err := s.Preference(ctx, a)
	require.NoError(t, err)
	require.True(t, before.EmailVerified)
	require.False(t, before.allows(CategoryRule, dispatch.SMTP))
	_, err = s.UpdatePreference(ctx, new(request(f.reviewer)), p, mask, 1)
	require.ErrorIs(t, err, ErrNotFound)
	saved, err := s.UpdatePreference(ctx, new(request(a)), p, mask, 1)
	require.NoError(t, err)
	require.Equal(t, int64(2), saved.Revision)
	_, err = s.UpdatePreference(ctx, new(request(a)), p, mask, 1)
	require.ErrorIs(t, err, ErrConflict)
	sel := Selector{Kind: User, ID: a.UserID}
	edit := op(a, ch, "sendTest")
	_, err = s.SendTest(ctx, edit, sel, false)
	require.ErrorIs(t, err, ErrDenied)
	sent, err := s.SendTest(ctx, edit, sel, true)
	require.NoError(t, err)
	require.Equal(t, SourceTest, sent.Source)
	job := f.last(t, SourceTest)
	f.authorized(t, job)
	require.Equal(t, f.mail, job.Content.Destination)
	_, err = s.Notification(ctx, f.reviewer, sent.ID)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = s.Notification(ctx, a, sent.ID)
	require.NoError(t, err)
	_, err = s.UpdatePreference(ctx, new(request(a)), &Preference{
		UserID:   a.UserID,
		Disabled: true,
	}, []string{"disabled"}, 2)
	require.NoError(t, err)
	require.True(t, f.rejected["email"+string(proof.AddressHash)])
	denied, err := s.Authorize(ctx, job.Ref)
	require.NoError(t, err)
	require.False(t, denied.Allowed)
	f.revision++
	changed, err := s.Preference(ctx, a)
	require.NoError(t, err)
	require.False(t, changed.EmailVerified)
}

func TestBadChallengesAndExpiry(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	ch := f.publish(t, f.create(t, Channel, mailDefinition()))
	c := f.proposeContact(t, ch)
	start := func() *Challenge {
		r := f.configs[c.Reference]
		challenge, err := f.s.RequestContact(ctx, op(f.reviewer, r, "request"))
		require.NoError(t, err)
		return challenge
	}
	challenge := start()
	verify := &Verify{
		Call: request(f.reviewer), ChallengeID: challenge.ID, ContactID: c.ID, ConsentRef: "ticket_1",
		Expected: c.Sequence, Code: "invalid",
	}
	_, err := f.s.Verify(ctx, verify)
	require.ErrorIs(t, err, ErrConflict)
	verify.Expected = challenge.Sequence
	for range 5 {
		verify.Call = request(f.reviewer)
		_, err = f.s.Verify(ctx, verify)
		require.ErrorIs(t, err, ErrUnverified)
	}
	require.Equal(t, Review, f.configs[c.Reference].State)
	require.Empty(t, f.proofs[challenge.ID].CodeHash)
	challenge = start()
	f.clock.Advance(11 * time.Minute)
	require.NoError(t, f.s.Process(ctx, Work{Kind: "expire", TenantID: f.editor.TenantID, ObjectID: challenge.ID}))
	require.Empty(t, f.proofs[challenge.ID].CodeHash)
	require.Equal(t, Review, f.configs[c.Reference].State)
	require.NoError(t, f.s.expireChallenge(ctx, coordinates{object: idgen.New()}))
	challenge = start()
	job := f.last(t, "VERIFY")
	require.NoError(t, f.settle(ctx, dispatch.Update{Ref: job.Ref, State: "FAILED"}))
	require.Empty(t, f.proofs[challenge.ID].CodeHash)
	require.Equal(t, Review, f.configs[c.Reference].State)
	require.NoError(t, f.settle(ctx, dispatch.Update{Ref: job.Ref, State: "SUPPRESSED"}))
	require.NoError(t, f.settle(ctx, dispatch.Update{Ref: job.Ref, State: "ACCEPTED"}))
}

func TestChallengeIdentityCannotChange(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	f.publish(t, f.create(t, Channel, mailDefinition()))
	c, err := f.s.RequestSelf(ctx, new(request(f.editor)), "EMAIL")
	require.NoError(t, err)
	v := &Verify{Call: request(f.reviewer), ChallengeID: c.ID, Code: f.code(t)}
	_, err = f.s.Verify(ctx, v)
	require.ErrorIs(t, err, ErrNotFound)
	v.Call = request(f.editor)
	f.revision++
	_, err = f.s.Verify(ctx, v)
	require.ErrorIs(t, err, ErrUnverified)
	f.revision--
	f.mail = "other@example.test"
	_, err = f.s.Verify(ctx, v)
	require.ErrorIs(t, err, ErrUnverified)
	f.mail = "user@example.test"
	f.clock.Advance(10 * time.Minute)
	_, err = f.s.Verify(ctx, v)
	require.ErrorIs(t, err, ErrUnverified)
	require.Empty(t, f.proofs[c.ID].CodeHash)
	_, err = f.s.Verify(ctx, v)
	require.ErrorIs(t, err, ErrUnverified)
	f.users = nil
	_, err = f.s.RequestSelf(ctx, new(request(f.editor)), "EMAIL")
	require.ErrorIs(t, err, ErrUnverified)
}

func TestSelfSMSChallenge(t *testing.T) {
	f := newFixture(t)
	sms := Definition{
		DisplayName: "验证短信", ChannelType: dispatch.AliSMS, Verification: true,
		VerificationTemplate: "code", TestTemplate: "mark",
		Endpoint: dispatch.Endpoint{
			AccountID: "issuer", AccessKeyID: rand.Text(),
			AccessKeySecret: rand.Text(), SignName: "Starling",
		},
	}
	ch := f.publish(t, f.create(t, Channel, sms))
	require.NotNil(t, ch.Approval.Query)
	ctx := t.Context()
	c, err := f.s.RequestSelf(ctx, new(request(f.editor)), "PHONE")
	require.NoError(t, err)
	job := f.last(t, "VERIFY")
	require.Equal(t, "code", job.Content.TemplateID)
	require.Len(t, job.Content.Parameters, 1)
	p := f.authorized(t, job)
	require.Len(t, p.QueryGrant, 32)
	v := &Verify{Call: request(f.editor), ChallengeID: c.ID, Code: job.Content.Parameters[0].Value}
	res, err := f.s.Verify(ctx, v)
	require.NoError(t, err)
	require.True(t, res.Preference.PhoneVerified)
	p, err = f.s.Authorize(ctx, job.Ref)
	require.NoError(t, err)
	require.False(t, p.Allowed)
	payload := testContent(ch, uuid.New(), "+8613812345678", f.clock.Now())
	require.Equal(t, "mark", payload.TemplateID)
	require.Len(t, payload.Parameters, 1)
	require.Equal(t, "marker", payload.Parameters[0].Name)
}

func TestPreferencesValidation(t *testing.T) {
	pref := &Preference{}
	require.Error(t, pref.patch(&Preference{}, nil))
	require.Error(t, pref.patch(&Preference{}, []string{"user_id"}))
	require.Error(t, pref.patch(&Preference{Locale: "_"}, []string{"locale"}))
	p := &Preference{Locale: "en", Quiet: Schedule{
		Zone:    "Asia/Shanghai",
		Windows: []Window{{Day: 2, Start: 60, End: 120}},
	}}
	require.NoError(t, pref.patch(p, []string{"locale", "time_zone", "quiet_hours"}))
	require.Equal(t, p.Quiet, pref.Quiet)
	p.Quiet.Windows = []Window{{Day: 0}}
	require.Error(t, pref.patch(p, []string{"quiet_hours"}))
	sms := Subscription{Category: CategoryRule, Channel: dispatch.AliSMS, Enabled: true}
	pref = &Preference{Subscriptions: []Subscription{sms}}
	require.True(t, pref.allows(CategoryRule, dispatch.TencentSMS))
	pref.Subscriptions = append(pref.Subscriptions, Subscription{
		Category: CategoryRule,
		Channel:  dispatch.TencentSMS,
	})
	require.Error(t, pref.validate())
	require.False(t, pref.allows(CategoryRule, dispatch.AliSMS))
	pref.Subscriptions = []Subscription{{Category: CategoryAlarm, Channel: dispatch.Webhook, Enabled: true}}
	require.Error(t, pref.validate())
}

func TestDisableVerifiedContact(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	ch := f.publish(t, f.create(t, Channel, mailDefinition()))
	c := f.contact(t, ch)
	sel := Selector{Kind: External, ID: c.ID, Version: c.Version}
	_, err := f.s.SendTest(ctx, op(f.editor, ch, "test"), sel, true)
	require.NoError(t, err)
	job := f.last(t, SourceTest)
	f.authorized(t, job)
	require.Equal(t, "staff@example.test", job.Content.Destination)
	_, err = f.s.Edit(ctx, op(f.editor, c, "disable"))
	require.NoError(t, err)
	p, err := f.s.Authorize(ctx, job.Ref)
	require.NoError(t, err)
	require.False(t, p.Allowed)
	require.Len(t, f.rejected, 1)
}
