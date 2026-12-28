//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/durationpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/notify/conf"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/data/adapter"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
)

// 本地生成密钥与回证。测试不启动出口适配器，不解析渠道域名。
func dispatchTestKey() []byte {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return b
}

func signedChannel(t *testing.T, f *flow, key []byte) *v1.Channel {
	t.Helper()
	editor := user(t.Context(), f.tenant, f.owner)
	review := user(t.Context(), f.tenant, f.reviewer)
	ch, err := f.CreateChannel(editor, &v1.CreateChannelRequest{RequestId: uuid.NewString(), Channel: &v1.Channel{
		DisplayName: "签收回证", ChannelType: v1.ChannelType_CHANNEL_TYPE_WEBHOOK, RequireReceipt: true,
		Endpoint: &v1.DispatchEndpoint{Protocol: &v1.DispatchEndpoint_Webhook{Webhook: &v1.WebhookEndpoint{
			Url: "https://notify.example.test/receive", QueryUrl: "https://notify.example.test/query",
			SigningKey: dispatchTestKey(), ReceiptKey: key,
		}}},
	}})
	requireOK(t, err)
	ch, err = f.SubmitChannel(editor, &v1.SubmitChannelRequest{Name: ch.GetName(), Etag: ch.GetEtag()})
	requireOK(t, err)
	probe, err := f.TestChannel(editor, &v1.TestChannelRequest{
		Name: ch.GetName(), Etag: ch.GetEtag(), RequestId: uuid.NewString(),
	})
	requireOK(t, err)
	require.Equal(t, "CONNECTED", probe.GetResult())
	ch, err = f.PublishChannel(review, &v1.PublishChannelRequest{
		Name: ch.GetName(), Etag: ch.GetEtag(), CandidateDigest: ch.GetCandidateDigest(),
	})
	requireOK(t, err)
	require.True(t, ch.GetDeliveryCapable())
	return ch
}

func signedRoute(t *testing.T, f *flow, ch *v1.Channel, window time.Duration) *v1.NotificationRoute {
	t.Helper()
	editor := user(t.Context(), f.tenant, f.owner)
	review := user(t.Context(), f.tenant, f.reviewer)
	tpl, err := f.CreateTemplate(editor, &v1.CreateTemplateRequest{Template: &v1.Template{
		DisplayName: "签收模板", Category: alarmCategory, DefaultLocale: "zh-CN",
		Variables: []*v1.Variable{
			{Key: "count", Type: v1.VariableType_VARIABLE_TYPE_INTEGER, Required: true, Minimum: 1, Maximum: 1000},
			{Key: "severity", Type: v1.VariableType_VARIABLE_TYPE_INTEGER, Required: true, Minimum: 1, Maximum: 5},
		},
		Localizations: []*v1.Localization{{Locale: "zh-CN", Webhook: &v1.TextVariant{
			Title: "等级告警", Body: "共 {{count}} 条提醒", Summary: "共 {{member_count}} 条通知",
		}}},
	}})
	requireOK(t, err)
	tpl, err = f.SubmitTemplate(editor, &v1.SubmitTemplateRequest{Name: tpl.GetName(), Etag: tpl.GetEtag()})
	requireOK(t, err)
	tpl, err = f.PublishTemplate(review, &v1.PublishTemplateRequest{
		Name: tpl.GetName(), Etag: tpl.GetEtag(), CandidateDigest: tpl.GetCandidateDigest(),
	})
	requireOK(t, err)
	route := &v1.NotificationRoute{
		DisplayName: "外部签收", Category: alarmCategory, DefaultLocale: "zh-CN",
		Sources: []eventv1.NotificationSource{alarmSource},
		Bindings: []*v1.Binding{{
			Channel: ch.GetName(), ChannelRevision: ch.GetRevision(),
			Template: tpl.GetName(), TemplateRevision: tpl.GetRevision(),
			Selectors: []*v1.Selector{{Target: &v1.Selector_Endpoint{Endpoint: true}}},
		}},
	}
	if window != 0 {
		route.MergeWindow = durationpb.New(window)
	}
	r, err := f.CreateNotificationRoute(editor, &v1.CreateNotificationRouteRequest{NotificationRoute: route})
	requireOK(t, err)
	r, err = f.SubmitNotificationRoute(editor, &v1.SubmitNotificationRouteRequest{Name: r.GetName(), Etag: r.GetEtag()})
	requireOK(t, err)
	r, err = f.PublishNotificationRoute(review, &v1.PublishNotificationRouteRequest{
		Name: r.GetName(), Etag: r.GetEtag(), CandidateDigest: r.GetCandidateDigest(),
	})
	requireOK(t, err)
	require.True(t, r.GetDeliveryCapable())
	return r
}

// 对照另一个 API 实例复核时刻的来源状态，只撤销指定通知，仍使用真实的业务授权与结算。
type dispatchSource struct {
	*flow
	revokedID uuid.UUID
}

func (s dispatchSource) Source(ctx context.Context, t uuid.UUID, in *biz.Intent) (biz.Evidence, error) {
	p, err := s.flow.Source(ctx, t, in)
	if in.ID == s.revokedID {
		p.Authorized = false
	}
	return p, err
}

func dispatchWithHooks(t *testing.T, f *flow, revoked uuid.UUID, clk clock.Clock) *delivery {
	t.Helper()
	ring, err := crypto.NewKeyring(1, map[uint32][]byte{1: dispatchTestKey()})
	requireOK(t, err)
	env, err := crypto.NewEnvelope(crypto.NewLocalKMS(ring), crypto.NewMemoryDEKStore(), f.clock, crypto.DefaultEnvelopeConfig())
	requireOK(t, err)
	gate, err := (rollout.Config{Internal: f.tenant.String(), External: f.tenant.String()}).Compile("test")
	requireOK(t, err)
	key, err := f.store.LoadPrivacyKey(t.Context(), f.activationKey, "")
	requireOK(t, err)
	m := observe.New(prometheus.NewRegistry())
	second := biz.New(f.store, dispatchSource{flow: f, revokedID: revoked}, f.clock, idgen.V7{}, key, f, m, 1, gate)
	r, err := newDelivery(f.business, f.platform, env, clk, idgen.V7{}, key, second, m,
		conf.DefaultDeliveryConfig(), gate, "dispatch-test")
	requireOK(t, err)
	f.system.SetQueue(r.Queue)
	second.SetQueue(r.Queue)
	return r
}

func claimDispatch(t *testing.T, d *delivery) (dispatch.Claim, dispatch.Token) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var g errgroup.Group
	g.Go(func() error { return d.Worker.Run(ctx) })
	defer func() {
		cancel()
		requireOK(t, g.Wait())
	}()
	var offer dispatch.Offer
	require.Eventually(t, func() bool {
		var err error
		offer, err = d.Worker.Offer(ctx)
		return err == nil && offer.JobID != ""
	}, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, dispatch.Send, offer.Operation)
	token := dispatch.Token{TenantID: offer.TenantID, Proof: dispatchTestKey()}
	sum := sha256.Sum256(token.Proof)
	return dispatch.Claim{Lease: offer.Lease, ProofHash: sum[:], RequestID: uuid.NewString()}, token
}

func signedObservation(t *testing.T, f *flow, d *delivery, key []byte) dispatch.Report {
	t.Helper()
	claim, token := claimDispatch(t, d)
	grant, err := d.Worker.Arm(t.Context(), claim)
	requireOK(t, err)
	token.AttemptID = grant.AttemptID
	mat, err := d.Worker.Material(t.Context(), token)
	requireOK(t, err)
	require.Empty(t, mat.Endpoint.ReceiptKey)
	sum, err := adapter.WebhookDigest(mat)
	requireOK(t, err)
	now := f.clock.Now()
	body, err := dispatch.Encode(map[string]any{
		"messageId": mat.DispatchID, "requestSha256": sum, "state": "COMMITTED", "version": 1,
		"receiptId": "durable", "committedAt": now,
	})
	requireOK(t, err)
	return dispatch.Report{
		Token: token, RequestID: uuid.NewString(), Operation: dispatch.Send, Observation: dispatch.Observation{
			StartedAt: now, ObservedAt: now, Result: dispatch.Accepted, Evidence: dispatch.Evidence{
				TargetKey: mat.TargetKey, Kind: "HTTP_ACCEPTED",
				ReceiptBody: body, ReceiptSignature: egress.Sign(key, now, body),
			},
		},
	}
}

func TestDispatchSettlement(t *testing.T) {
	pg, err := testutil.StartPostgres(t.Context())
	requireOK(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	t.Run("冲突证据保留送达", func(t *testing.T) { disputeFlow(t, setupFlow(t, pg)) })
	t.Run("单人撤权冻结整组", func(t *testing.T) { invalidatedFlow(t, setupFlow(t, pg)) })
}

func disputeFlow(t *testing.T, f *flow) {
	key := dispatchTestKey()
	r := f.request(signedRoute(t, f, signedChannel(t, f, key), 0))
	d := dispatchWithHooks(t, f, uuid.Nil, f.clock)
	f.accept(t, r)
	f.drain(t, 1)
	f.drain(t, 1)
	o := signedObservation(t, f, d, key)
	out, err := d.Worker.Report(t.Context(), o)
	requireOK(t, err)
	require.Equal(t, dispatch.Delivered, out.Result)
	before := f.result(t, r)
	require.Equal(t, int32(1), before.GetCounts().GetDelivered())
	f.clock.Advance(time.Second)
	o.RequestID, o.Result = uuid.NewString(), dispatch.Rejected
	o.Evidence = dispatch.Evidence{Reason: "TEMPORARY", TargetKey: o.Evidence.TargetKey}
	for range 2 {
		out, err = d.Worker.Report(t.Context(), o)
		requireOK(t, err)
		require.True(t, out.Disputed)
		require.Equal(t, dispatch.Delivered, out.Result)
	}
	after := f.result(t, r)
	require.Equal(t, before.GetRevision()+1, after.GetRevision())
	require.Equal(t, "DISPUTED", after.GetReason())
	require.Equal(t, v1.NotificationState_NOTIFICATION_STATE_DELIVERED, after.GetState())
	require.Equal(t, int32(1), after.GetCounts().GetDelivered())
	require.Zero(t, after.GetCounts().GetRetryable())
	_, err = f.RetryNotification(internal(t.Context(), "alarm"), &v1.RetryNotificationRequest{
		TenantId: r.GetTenantId(), NotificationId: r.GetNotificationId(), ActionId: r.GetActionId(),
		RequestId: uuid.NewString(), ExpectedRevision: after.GetRevision(),
	})
	require.ErrorIs(t, err, biz.ErrRetry)
	items, err := f.store.Targets(t.Context(), f.tenant, uuid.MustParse(r.GetNotificationId()), biz.Page{Limit: 2})
	requireOK(t, err)
	require.Len(t, items, 1)
	require.Equal(t, "DISPUTED", items[0].EvidenceKind)
	require.True(t, items[0].DeliveredAt.Equal(o.ObservedAt))
	ctx := user(t.Context(), f.tenant, f.owner)
	list, err := f.ListDeliveries(ctx, &v1.ListDeliveriesRequest{Parent: "notifications/" + r.GetNotificationId()})
	requireOK(t, err)
	require.Len(t, list.GetDeliveries(), 1)
	item := list.GetDeliveries()[0]
	require.Equal(t, "DISPUTED", item.GetReason())
	require.Equal(t, v1.NotificationState_NOTIFICATION_STATE_DELIVERED, item.GetState())
	attempts, err := f.ListAttempts(ctx, &v1.ListAttemptsRequest{Parent: item.GetName()})
	requireOK(t, err)
	require.Len(t, attempts.GetAttempts(), 1)
	a := attempts.GetAttempts()[0]
	require.Equal(t, "DISPUTED", a.GetEvidenceKind())
	require.Equal(t, "DELIVERED", a.GetResult())
	require.Equal(t, item.GetName()+"/attempts/"+o.AttemptID, a.GetName())
	f.deny = "alarm:alarm:read"
	_, err = f.ListAttempts(ctx, &v1.ListAttemptsRequest{Parent: item.GetName()})
	require.ErrorIs(t, err, biz.ErrNotFound)
}

func invalidatedFlow(t *testing.T, f *flow) {
	route := signedRoute(t, f, signedChannel(t, f, dispatchTestKey()), 5*time.Second)
	revoked, other := f.request(route), f.request(route)
	d := dispatchWithHooks(t, f, uuid.MustParse(revoked.GetNotificationId()), f.clock)
	f.accept(t, revoked)
	f.accept(t, other)
	f.drain(t, 2)
	f.clock.Advance(5 * time.Second)
	f.drain(t, 1)
	claim, _ := claimDispatch(t, d)
	grant, err := d.Worker.Arm(t.Context(), claim)
	require.Error(t, err)
	require.Empty(t, grant)
	ctx := user(t.Context(), f.tenant, f.owner)
	for _, tc := range []struct{ id, reason string }{
		{revoked.GetNotificationId(), "SOURCE_REVOKED"},
		{other.GetNotificationId(), "GROUP_INVALIDATED"},
	} {
		list, err := f.ListDeliveries(ctx, &v1.ListDeliveriesRequest{Parent: "notifications/" + tc.id})
		requireOK(t, err)
		require.Len(t, list.GetDeliveries(), 1)
		item := list.GetDeliveries()[0]
		require.Equal(t, tc.reason, item.GetReason())
		require.Equal(t, v1.NotificationState_NOTIFICATION_STATE_SUPPRESSED, item.GetState())
		require.False(t, item.GetRetryable())
		attempts, err := f.ListAttempts(ctx, &v1.ListAttemptsRequest{Parent: item.GetName()})
		requireOK(t, err)
		require.Empty(t, attempts.GetAttempts())
	}
}
