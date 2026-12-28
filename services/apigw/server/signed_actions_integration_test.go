//go:build integration

package server

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/conf"
)

const (
	appAddr      = "198.51.100.29"
	groupName    = "ruleSubscriptions/" + sampleID + "/groups/" + sampleID
	triggerPath  = "/api/v1/rules/" + sampleID + ":triggerWebhook"
	sourceID     = "36090cef-0af3-4f19-9a53-4ab75ec65c12"
	webhookBody  = `{"sourceEventId":"` + sourceID + `","inputJson":"{\"sample\":42}"}`
	webhookRaw   = `{"sample":42}`
	ticketValue  = "ticket-marker-for-integration"
	receiptValue = "receipt-marker-for-integration"
)

type signedRules struct {
	rulev1.UnimplementedRuleServiceServer
	rulev1.UnimplementedSubscriptionServiceServer
	recorder
}

func (s *signedRules) TriggerRuleWebhook(ctx context.Context, r *rulev1.TriggerRuleWebhookRequest,
) (*rulev1.TriggerRuleWebhookResponse, error) {
	s.record(ctx, rulev1.RuleService_TriggerRuleWebhook_FullMethodName)
	if r.GetName() != "rules/"+sampleID || r.GetSourceEventId() != sourceID || r.GetInputJson() != webhookRaw {
		return nil, status.Error(codes.InvalidArgument, "路径或正文改变")
	}
	return &rulev1.TriggerRuleWebhookResponse{ExecutionId: sampleID}, nil
}

func (s *signedRules) IssueSubscriptionGroupTicket(ctx context.Context, r *rulev1.IssueSubscriptionGroupTicketRequest,
) (*rulev1.IssueSubscriptionGroupTicketResponse, error) {
	s.record(ctx, rulev1.SubscriptionService_IssueSubscriptionGroupTicket_FullMethodName)
	if r.GetName() != groupName {
		return nil, status.Error(codes.InvalidArgument, "消费组改变")
	}
	return &rulev1.IssueSubscriptionGroupTicketResponse{Ticket: ticketValue}, nil
}

func (s *signedRules) PullSubscriptionMessages(ctx context.Context, r *rulev1.PullSubscriptionMessagesRequest,
) (*rulev1.PullSubscriptionMessagesResponse, error) {
	s.record(ctx, rulev1.SubscriptionService_PullSubscriptionMessages_FullMethodName)
	if r.GetName() != groupName {
		return nil, status.Error(codes.InvalidArgument, "消费组改变")
	}
	return &rulev1.PullSubscriptionMessagesResponse{
		Messages: []*rulev1.SubscriptionDelivery{{ReceiptToken: receiptValue, Payload: []byte(webhookRaw)}},
	}, nil
}

func signedRuleEnv(t *testing.T) (*t3Env, *signedRules, string) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	backend, server := &signedRules{}, grpc.NewServer()
	rulev1.RegisterRuleServiceServer(server, backend)
	rulev1.RegisterSubscriptionServiceServer(server, backend)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)
	e := startT3WithOptions(t, t2Options{
		listeners: map[string]*bufconn.Listener{"rule": lis},
		mutate: func(c *conf.Config) {
			c.Gateway.TrustedProxies = []string{"127.0.0.1/32"}
			c.AKSK.Window = 10 * time.Minute // 旧入口可放宽，签名动作上限仍为 5 分钟
		},
	})
	ak := e.newKey(appAddr)
	e.ak.update(func(f *akInternal) {
		f.keys[ak].AccessKeyRef, f.keys[ak].AppRevision = idgen.NewString(), 12
		f.keys[ak].Scopes = []string{"rule:rule:triggerWebhook"}
	})
	return e, backend, ak
}

func (e *t3Env) signAction(t *testing.T, ak, path, raw string, offset time.Duration) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, e.baseURL+path, strings.NewReader(raw))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Forwarded-Proto", "https")
	req.Header.Set("X-Forwarded-For", appAddr)
	s, err := authn.NewAKSKSigner(ak, []byte(akSecretValue), offsetClock{clock.Real(), offset})
	require.NoError(t, err)
	require.NoError(t, s.Sign(req))
	return req
}

func TestSignedRuleWebhook(t *testing.T) {
	t.Parallel()
	e, backend, ak := signedRuleEnv(t)
	req := e.signAction(t, ak, triggerPath, webhookBody, time.Minute)
	r := e.send(t, req)
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Contains(t, r.raw, sampleID)
	c := backend.last(t)
	assert.Equal(t, rulev1.RuleService_TriggerRuleWebhook_FullMethodName, c.method)
	assertWhitelisted(t, c.md)
	assert.Equal(t, []string{appAddr}, c.md.Get(grpcx.HeaderClientIP))
	p, err := e.verifyPrincipalFor(t, c.md, audienceInternal)
	require.NoError(t, err)
	assert.Equal(t, principal.TypeApp, p.Type)
	assert.Equal(t, e.tenant.String(), p.TenantID)
	assert.Equal(t, e.ak.keys[ak].GetAppId(), p.ID)
	assert.Equal(t, e.ak.keys[ak].GetAccessKeyRef(), p.AccessKeyRef)
	assert.Equal(t, int64(12), p.AppRevision)

	retry := req.Clone(t.Context())
	retry.Body = io.NopCloser(strings.NewReader(webhookBody))
	r = e.send(t, retry)
	assert.Equal(t, http.StatusUnauthorized, r.status, r.raw)
	assert.Equal(t, "NONCE_REPLAYED", r.body.Reason)
	assert.Equal(t, 1, backend.count())
	// 相同业务事件可重新签名；带同一网关键时网关只转发第一次。
	for i := range 2 {
		req = e.signAction(t, ak, triggerPath, webhookBody, time.Minute)
		req.Header.Set("Idempotency-Key", "hook-1")
		r = e.send(t, req)
		require.Equal(t, http.StatusOK, r.status, r.raw)
		assert.Equal(t, i == 1, r.header.Get("Idempotent-Replayed") == "true")
	}
	assert.Equal(t, 2, backend.count())
	assert.Equal(t, 1, e.ak.calls(), "后续请求命中 AK 缓存")
	assert.NotContains(t, e.logs.String(), webhookRaw)
	assert.Contains(t, e.metrics(t),
		`iot_http_requests_total{code="200",method="POST",route="/api/v1/rule/*",server="api"} 3`)
	assert.Contains(t, e.logs.String(), "/api/v1/{name=rules/*}:triggerWebhook")
}

func TestSignedRuleDenied(t *testing.T) {
	t.Parallel()
	e, backend, ak := signedRuleEnv(t)
	legacy := e.newKey()
	require.Equal(t, http.StatusOK, e.call(t, legacy, nil).status, "旧密钥结果仍可调用 P2")
	r := e.send(t, e.signAction(t, legacy, triggerPath, webhookBody, time.Minute))
	assert.Equal(t, "SIGNATURE_INVALID", r.body.Reason)
	r = e.send(t, e.signAction(t, ak, triggerPath, webhookBody, 6*time.Minute))
	assert.Equal(t, "SIGNATURE_EXPIRED", r.body.Reason)
	r = e.do(t, http.MethodPost, triggerPath, webhookBody, e.auth(t, newIdent(e.tenant)))
	assert.Equal(t, http.StatusForbidden, r.status, r.raw)
	for _, tc := range []struct {
		name, reason string
		edit         func(*http.Request)
	}{
		{"明文", "SIGNATURE_INVALID", func(r *http.Request) { r.Header.Del("X-Forwarded-Proto") }},
		{"修改路径", "SIGNATURE_INVALID", func(r *http.Request) { r.URL.Path = strings.Replace(r.URL.Path, sampleID, idgen.NewString(), 1) }},
		{"修改正文", "SIGNATURE_INVALID", func(r *http.Request) {
			r.Body = io.NopCloser(strings.NewReader(strings.Replace(webhookBody, "42", "43", 1)))
		}},
		{"额外签名", "SIGNATURE_INVALID", func(r *http.Request) { r.Header.Add(authn.HeaderNonce, r.Header.Get(authn.HeaderNonce)) }},
		{"混用凭据", "UNAUTHENTICATED", func(r *http.Request) { r.Header.Set("Authorization", "Bearer other") }},
		{"伪造主体", "SIGNATURE_INVALID", func(r *http.Request) { r.Header.Set("Grpc-Metadata-X-Iot-Principal", "fake") }},
		{"伪造引用", "SIGNATURE_INVALID", func(r *http.Request) { r.Header.Set("X-Iot-Access-Key-Ref", sampleID) }},
		{"代租户", "TENANT_MISMATCH", func(r *http.Request) { r.Header.Set("X-Tenant-Id", sampleID) }},
		{"来源不符", "APP_IP_DENIED", func(r *http.Request) { r.Header.Set("X-Forwarded-For", "192.0.2.9") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := e.signAction(t, ak, triggerPath, webhookBody, time.Minute)
			tc.edit(req)
			r := e.send(t, req)
			assert.Equal(t, tc.reason, r.body.Reason, r.raw)
		})
	}
	r = e.send(t, e.signAction(t, ak, triggerPath, webhookBody+" {}", time.Minute))
	assert.Equal(t, http.StatusBadRequest, r.status, r.raw)
	assert.Zero(t, backend.count())
}

func TestSubscriptionSecretsNotReplayed(t *testing.T) {
	t.Parallel()
	e, backend, ak := signedRuleEnv(t)
	for action, marker := range map[string]string{"issueTicket": ticketValue, "pull": receiptValue} {
		path := "/api/v1/" + groupName + ":" + action
		post := func() reply {
			req := e.signAction(t, ak, path, "{}", time.Minute)
			req.Header.Set("Idempotency-Key", "k-"+action)
			return e.send(t, req)
		}
		first := post()
		require.Equal(t, http.StatusOK, first.status, first.raw)
		assert.Equal(t, "no-store", first.header.Get("Cache-Control"))
		assert.Contains(t, first.raw, marker)
		assert.InDelta(t, 5, backend.last(t).deadline.Seconds(), 1)
		retry := post()
		assert.Equal(t, http.StatusConflict, retry.status, retry.raw)
		assert.Equal(t, "completed_not_replayable", detail(retry, "idempotency_state"))
		assert.NotContains(t, retry.raw, marker)
	}
	assert.Equal(t, 2, backend.count())
	ctx := t.Context()
	keys, err := e.rdb.Keys(ctx, "iot:apigw:idem:*").Result()
	require.NoError(t, err)
	require.NotEmpty(t, keys)
	for _, marker := range []string{ticketValue, receiptValue} {
		assert.NotContains(t, e.logs.String(), marker)
		for _, k := range keys {
			rec, err := e.rdb.HGetAll(ctx, k).Result()
			require.NoError(t, err)
			assert.Equal(t, "0", rec["replayable"])
			assert.NotContains(t, rec, "body")
			for _, field := range rec {
				assert.NotContains(t, field, marker)
			}
		}
	}
}
