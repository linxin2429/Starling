//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"regexp"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

const (
	smtpType     = v1.ChannelType_CHANNEL_TYPE_SMTP
	ruleCategory = v1.Category_CATEGORY_RULE
)

func (f *flow) smtp(t *testing.T) *v1.Channel {
	t.Helper()
	editor := user(t.Context(), f.tenant, f.owner)
	review := user(t.Context(), f.tenant, f.reviewer)
	req := &v1.CreateChannelRequest{Channel: &v1.Channel{
		DisplayName: "验证渠道", ChannelType: smtpType, Verification: true,
		Endpoint: &v1.DispatchEndpoint{Protocol: &v1.DispatchEndpoint_Smtp{Smtp: &v1.SmtpEndpoint{
			Host: "mail.example.test", Sender: "notify@example.test", Username: "sender",
			Password: rand.Text(),
		}}},
	}, RequestId: uuid.NewString()}
	ch, err := f.CreateChannel(editor, req)
	requireOK(t, err)
	require.Nil(t, ch.GetEndpoint())
	replay, err := f.CreateChannel(editor, req)
	requireOK(t, err)
	require.True(t, proto.Equal(ch, replay))
	ch, err = f.SubmitChannel(editor, &v1.SubmitChannelRequest{Name: ch.GetName(), Etag: ch.GetEtag()})
	requireOK(t, err)
	publish := &v1.PublishChannelRequest{
		Name: ch.GetName(), Etag: ch.GetEtag(),
		CandidateDigest: ch.GetCandidateDigest(),
	}
	_, err = f.PublishChannel(editor, publish)
	require.ErrorIs(t, err, biz.ErrApproval)
	_, err = f.PublishChannel(review, publish)
	require.ErrorIs(t, err, biz.ErrApproval)
	probe, err := f.TestChannel(editor, &v1.TestChannelRequest{
		Name: ch.GetName(),
		Etag: ch.GetEtag(), RequestId: uuid.NewString(),
	})
	requireOK(t, err)
	require.Equal(t, "CONNECTED", probe.GetResult())
	_, err = f.GetChannelTest(review, &v1.GetChannelTestRequest{Name: probe.GetName()})
	require.ErrorIs(t, err, biz.ErrNotFound)
	ch, err = f.PublishChannel(review, publish)
	requireOK(t, err)
	require.Equal(t, published, ch.GetState())
	require.False(t, ch.GetDeliveryCapable())
	require.Nil(t, ch.GetEndpoint())
	return ch
}

func (f *flow) lastJob(t *testing.T, purpose string) dispatch.Job {
	t.Helper()
	require.NotEmpty(t, f.jobs)
	job := f.jobs[len(f.jobs)-1]
	require.Equal(t, purpose, job.Purpose)
	return job
}

func (f *flow) permit(t *testing.T, job dispatch.Job) dispatch.Permit {
	t.Helper()
	p, err := f.system.Authorize(t.Context(), job.Ref)
	requireOK(t, err)
	require.True(t, p.Allowed)
	require.Positive(t, p.CredentialRevision)
	requireOK(t, f.store.Tx(t.Context(), f.tenant, func(ctx context.Context) error {
		if err := f.system.CheckCurrent(ctx, job.Ref, p); err != nil {
			return err
		}
		return f.system.CheckCredential(ctx, job.Ref, p.CredentialRevision)
	}))
	return p
}

func (f *flow) challengeCode(t *testing.T) string {
	t.Helper()
	job := f.lastJob(t, "VERIFY")
	f.permit(t, job)
	code := regexp.MustCompile(`\d{8}`).FindString(job.Content.Text)
	require.Len(t, code, 8)
	return code
}

func wrongCode(code string) string {
	if code[0] == '0' {
		return "1" + code[1:]
	}
	return "0" + code[1:]
}

func (f *flow) verifyOwner(t *testing.T) *v1.MyPreference {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	name := "notificationPreferences/" + f.owner.String()
	req := &v1.RequestMyAddressVerificationRequest{
		Name:        name,
		AddressType: v1.AddressType_ADDRESS_TYPE_EMAIL, RequestId: uuid.NewString(),
	}
	c, err := f.RequestMyAddressVerification(ctx, req)
	requireOK(t, err)
	code := f.challengeCode(t)
	again, err := f.RequestMyAddressVerification(ctx, req)
	requireOK(t, err)
	require.True(t, proto.Equal(c, again))
	req.RequestId = uuid.NewString()
	_, err = f.RequestMyAddressVerification(ctx, req)
	require.ErrorIs(t, err, biz.ErrRate)
	v := &v1.VerifyMyAddressRequest{
		Name: name, ChallengeId: c.GetChallengeId(),
		Code: wrongCode(code), RequestId: uuid.NewString(),
	}
	for range 2 {
		_, err = f.VerifyMyAddress(ctx, v)
		require.ErrorIs(t, err, biz.ErrUnverified)
	}
	proof, err := f.store.Challenge(t.Context(), f.tenant, uuid.MustParse(c.GetChallengeId()), false)
	requireOK(t, err)
	require.Equal(t, 1, proof.Failures)
	v.Code = code
	v.RequestId = uuid.NewString()
	p, err := f.VerifyMyAddress(ctx, v)
	requireOK(t, err)
	require.True(t, p.GetEmailVerified())
	v.Name = "notificationPreferences/" + f.reviewer.String()
	v.RequestId = uuid.NewString()
	_, err = f.VerifyMyAddress(user(t.Context(), f.tenant, f.reviewer), v)
	require.ErrorIs(t, err, biz.ErrNotFound)
	return p
}

func (f *flow) subscribe(ctx context.Context, p *v1.MyPreference, enabled bool) (*v1.MyPreference, error) {
	return f.UpdateMyPreference(ctx, &v1.UpdateMyPreferenceRequest{
		MyPreference: &v1.MyPreference{
			Name: p.GetName(), Etag: p.GetEtag(),
			Subscriptions: []*v1.Subscription{{
				Category: ruleCategory, ChannelType: smtpType,
				Enabled: enabled,
			}},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"subscriptions"}},
	})
}

func verificationFlow(t *testing.T, f *flow) {
	ctx := user(t.Context(), f.tenant, f.owner)
	ch := f.smtp(t)
	p, err := f.GetMyPreference(ctx, nil)
	requireOK(t, err)
	_, err = f.subscribe(ctx, p, true)
	require.ErrorIs(t, err, biz.ErrUnverified)
	p = f.verifyOwner(t)
	require.Empty(t, p.GetSubscriptions())
	req := &v1.SendChannelTestRequest{
		Name: ch.GetName(), Revision: ch.GetRevision(),
		ConfirmBilling: true, Recipient: byUser(f.owner),
	}
	_, err = f.SendChannelTest(ctx, req)
	require.ErrorIs(t, err, biz.ErrDenied)
	p, err = f.subscribe(ctx, p, true)
	requireOK(t, err)
	n, err := f.SendChannelTest(ctx, req)
	requireOK(t, err)
	job := f.lastJob(t, "SEND_TEST")
	permit := f.permit(t, job)
	f.settle(t, job)
	sent, err := f.GetNotification(ctx, &v1.GetNotificationRequest{Name: n.GetName()})
	requireOK(t, err)
	require.Equal(t, int32(1), sent.GetCounts().GetAccepted())
	p, err = f.subscribe(ctx, p, false)
	requireOK(t, err)
	err = f.store.Tx(t.Context(), f.tenant, func(ctx context.Context) error {
		return f.system.CheckCurrent(ctx, job.Ref, permit)
	})
	require.ErrorIs(t, err, biz.ErrConflict)
	_, err = f.subscribe(ctx, p, true)
	require.ErrorIs(t, err, biz.ErrUnverified)
	proof, err := f.store.Proof(t.Context(), biz.Actor{TenantID: f.tenant, UserID: f.owner}, "EMAIL")
	requireOK(t, err)
	f.clock.Advance(11 * time.Minute)
	p = f.verifyOwner(t)
	blocked, err := f.store.Denied(t.Context(), f.tenant, "email", proof.AddressHash)
	requireOK(t, err)
	require.True(t, blocked)
	_, err = f.subscribe(ctx, p, true)
	requireOK(t, err)
	blocked, err = f.store.Denied(t.Context(), f.tenant, "email", proof.AddressHash)
	requireOK(t, err)
	require.False(t, blocked)
	f.revision++
	p, err = f.GetMyPreference(ctx, nil)
	requireOK(t, err)
	require.False(t, p.GetEmailVerified())
	_, err = f.SendChannelTest(ctx, req)
	require.ErrorIs(t, err, biz.ErrUnverified)
}

func (f *flow) settle(t *testing.T, job dispatch.Job) {
	t.Helper()
	requireOK(t, f.store.Tx(t.Context(), f.tenant, func(ctx context.Context) error {
		return f.system.Settle(ctx, dispatch.Update{
			Ref:   job.Ref,
			State: "ACCEPTED", EvidenceKind: "SMTP_ACCEPTED", AcceptedAt: f.clock.Now(),
		})
	}))
}

func (f *flow) acceptedContact(t *testing.T, ch *v1.Channel) *v1.Contact {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	review := user(t.Context(), f.tenant, f.reviewer)
	c, err := f.CreateContact(ctx, &v1.CreateContactRequest{Contact: &v1.Contact{
		DisplayName: "外部值守人员", Address: "operator@example.test", Consent: &v1.Consent{
			Categories: []v1.Category{ruleCategory, alarmCategory}, Channels: []v1.ChannelType{smtpType},
			ExpireTime: timestamppb.New(f.clock.Now().Add(24 * time.Hour)),
		},
	}})
	requireOK(t, err)
	require.Empty(t, c.GetAddress())
	c, err = f.SubmitContact(ctx, &v1.SubmitContactRequest{
		Name: c.GetName(), Etag: c.GetEtag(),
		VerificationChannel: ch.GetName(), ChannelRevision: ch.GetRevision(),
	})
	requireOK(t, err)
	req := &v1.RequestContactVerificationRequest{
		Name: c.GetName(), Etag: c.GetEtag(),
		CandidateDigest: c.GetCandidateDigest(), RequestId: uuid.NewString(),
	}
	_, err = f.RequestContactVerification(ctx, req)
	require.ErrorIs(t, err, biz.ErrApproval)
	challenge, err := f.RequestContactVerification(review, req)
	requireOK(t, err)
	code := f.challengeCode(t)
	v := &v1.VerifyContactRequest{
		Name: c.GetName(), Etag: challenge.GetEtag(), ChallengeId: challenge.GetChallengeId(),
		ConsentRef: idgen.NewString(), Code: code, RequestId: uuid.NewString(),
	}
	c, err = f.VerifyContact(review, v)
	requireOK(t, err)
	require.Equal(t, published, c.GetState())
	require.Empty(t, c.GetAddress())
	return c
}

func contactFlow(t *testing.T, f *flow) {
	ch := f.smtp(t)
	c := f.acceptedContact(t, ch)
	ctx := user(t.Context(), f.tenant, f.owner)
	sel := &v1.Selector{Target: &v1.Selector_Contact{Contact: &v1.ContactReference{Contact: c.
		GetName(), Revision: c.GetRevision()}}}
	n, err := f.SendChannelTest(ctx, &v1.SendChannelTestRequest{
		Name: ch.GetName(), Revision: ch.GetRevision(), ConfirmBilling: true, Recipient: sel,
	})
	requireOK(t, err)
	require.NotEmpty(t, n.GetName())
	job := f.lastJob(t, "SEND_TEST")
	f.permit(t, job)
	_, err = f.DisableContact(ctx, &v1.DisableContactRequest{Name: c.GetName(), Etag: c.GetEtag()})
	requireOK(t, err)
	permit, err := f.system.Authorize(t.Context(), job.Ref)
	requireOK(t, err)
	require.False(t, permit.Allowed)
}

func (f *flow) mailRoute(t *testing.T, ch *v1.Channel, sel *v1.Selector) *v1.NotificationRoute {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	review := user(t.Context(), f.tenant, f.reviewer)
	tpl, err := f.CreateTemplate(ctx, &v1.CreateTemplateRequest{Template: &v1.Template{
		DisplayName: "告警摘要", Category: alarmCategory, DefaultLocale: "zh-CN",
		Variables: []*v1.Variable{
			{
				Key: "count", Type: v1.VariableType_VARIABLE_TYPE_INTEGER, Required: true,
				Minimum: 1, Maximum: 1000,
			},
			{
				Key: "severity", Type: v1.VariableType_VARIABLE_TYPE_INTEGER, Required: true,
				Minimum: 1, Maximum: 5,
			},
		}, Localizations: []*v1.Localization{
			{Locale: "zh-CN", Smtp: &v1.TextVariant{Title: "告警", Body: "收到 {{count}} 条新提醒"}},
		},
	}})
	requireOK(t, err)
	tpl, err = f.SubmitTemplate(ctx, &v1.SubmitTemplateRequest{Name: tpl.GetName(), Etag: tpl.GetEtag()})
	requireOK(t, err)
	publish := &v1.PublishTemplateRequest{
		Name: tpl.GetName(), Etag: tpl.GetEtag(),
		CandidateDigest: tpl.GetCandidateDigest(),
	}
	_, err = f.PublishTemplate(ctx, publish)
	require.ErrorIs(t, err, biz.ErrApproval)
	tpl, err = f.PublishTemplate(review, publish)
	requireOK(t, err)
	r, err := f.CreateNotificationRoute(ctx,
		&v1.CreateNotificationRouteRequest{NotificationRoute: &v1.NotificationRoute{
			DisplayName: "邮件提醒", Category: alarmCategory, DefaultLocale: "zh-CN",
			Sources: []eventv1.NotificationSource{alarmSource},
			Bindings: []*v1.Binding{{
				Channel: ch.GetName(), ChannelRevision: ch.GetRevision(), Template: tpl.GetName(),
				TemplateRevision: tpl.GetRevision(),
				Selectors:        []*v1.Selector{sel},
			}},
		}})
	requireOK(t, err)
	r, err = f.SubmitNotificationRoute(ctx, &v1.SubmitNotificationRouteRequest{Name: r.
		GetName(), Etag: r.GetEtag()})
	requireOK(t, err)
	request := &v1.PublishNotificationRouteRequest{
		Name: r.GetName(), Etag: r.GetEtag(),
		CandidateDigest: r.GetCandidateDigest(),
	}
	_, err = f.PublishNotificationRoute(ctx, request)
	require.ErrorIs(t, err, biz.ErrApproval)
	r, err = f.PublishNotificationRoute(review, request)
	requireOK(t, err)
	require.False(t, r.GetDeliveryCapable())
	return r
}

func (f *flow) rotate(t *testing.T, ch *v1.Channel) *v1.Channel {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	review := user(t.Context(), f.tenant, f.reviewer)
	request := &v1.RotateChannelSecretRequest{
		Name: ch.GetName(), Etag: ch.GetEtag(),
		Endpoint: &v1.DispatchEndpoint{
			Protocol: &v1.DispatchEndpoint_Smtp{Smtp: &v1.SmtpEndpoint{
				Host:   "mail.example.test",
				Sender: "notify@example.test", Username: "different", Password: rand.Text(),
			}},
		},
	}
	_, err := f.RotateChannelSecret(ctx, request)
	require.Error(t, err)
	request.GetEndpoint().GetSmtp().Username = "sender"
	r, err := f.RotateChannelSecret(ctx, request)
	requireOK(t, err)
	r, err = f.SubmitChannel(ctx, &v1.SubmitChannelRequest{Name: r.GetName(), Etag: r.GetEtag()})
	requireOK(t, err)
	_, err = f.TestChannel(ctx, &v1.TestChannelRequest{Name: r.GetName(), Etag: r.GetEtag()})
	requireOK(t, err)
	r, err = f.PublishChannel(review, &v1.PublishChannelRequest{
		Name: r.GetName(),
		Etag: r.GetEtag(), CandidateDigest: r.GetCandidateDigest(),
	})
	requireOK(t, err)
	require.Greater(t, r.GetRevision(), ch.GetRevision())
	return r
}

func rotationFlow(t *testing.T, f *flow) {
	ch := f.smtp(t)
	c := f.acceptedContact(t, ch)
	sel := &v1.Selector{Target: &v1.Selector_Contact{Contact: &v1.ContactReference{Contact: c.
		GetName(), Revision: c.GetRevision()}}}
	route := f.mailRoute(t, ch, sel)
	req := f.request(route)
	f.accept(t, req)
	f.drain(t, 1)
	f.drain(t, 1)
	job := f.lastJob(t, "BUSINESS")
	require.Equal(t, "收到 1 条新提醒", job.Content.Text)
	first := f.permit(t, job)
	r := f.rotate(t, ch)
	err := f.store.Tx(t.Context(), f.tenant, func(ctx context.Context) error {
		return f.system.CheckCredential(ctx, job.Ref, first.CredentialRevision)
	})
	require.ErrorIs(t, err, biz.ErrDenied)
	second := f.permit(t, job)
	require.Greater(t, second.CredentialRevision, first.CredentialRevision)
	require.True(t, first.Endpoint.Password != second.Endpoint.Password)
	f.settle(t, job)
	ctx := user(t.Context(), f.tenant, f.owner)
	sent, err := f.GetNotification(ctx, &v1.GetNotificationRequest{Name: "notifications/" + req.
		GetNotificationId()})
	requireOK(t, err)
	require.Equal(t, int32(1), sent.GetCounts().GetAccepted())
	_, err = f.DisableChannel(ctx, &v1.DisableChannelRequest{
		Name:     r.GetName(),
		Revision: r.GetRevision(), Etag: r.GetEtag(),
	})
	requireOK(t, err)
	p, err := f.system.Authorize(t.Context(), job.Ref)
	requireOK(t, err)
	require.False(t, p.Allowed)
}
