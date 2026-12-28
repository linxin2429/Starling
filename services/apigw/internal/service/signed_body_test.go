package service

import (
	"context"
	"encoding/json/jsontext"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

const (
	triggerRPC  = rulev1.RuleService_TriggerRuleWebhook_FullMethodName
	issueRPC    = rulev1.SubscriptionService_IssueSubscriptionGroupTicket_FullMethodName
	sourceEvent = "36090cef-0af3-4f19-9a53-4ab75ec65c12"
	validSigned = `{"sourceEventId":"` + sourceEvent + `","inputJson":"{}"}`
)

func TestCheckSignedBody(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, rpc, body, query string
		valid                  bool
	}{
		{"完整 Webhook", triggerRPC, validSigned, "", true},
		{"下划线字段", triggerRPC, `{"source_event_id":"` + sourceEvent + `","input_json":"{}"}`, "", true},
		{"缺正文", triggerRPC, "", "", false},
		{"缺事件 ID", triggerRPC, `{"inputJson":"{}"}`, "", false},
		{"空对象", triggerRPC, "{}", "", false},
		{"夹带第二值", triggerRPC, validSigned + " {}", "", false},
		{"混用重复字段", triggerRPC, `{"input_json":"{}",` + validSigned[1:], "", false},
		{"路径不一致", triggerRPC, `{"name":"rules/other",` + validSigned[1:], "", false},
		{"未声明字段", triggerRPC, `{"tenantId":"t1",` + validSigned[1:], "", false},
		{"带查询串", triggerRPC, validSigned, "tenantId=other", false},
		{"空签票请求", issueRPC, "", "", true},
		{"明确路径", issueRPC, `{"name":"resources/1"}`, "", true},
		{"签票伪造应用", issueRPC, `{"appId":"forged"}`, "", false},
		{"签票重复键", issueRPC, `{"name":"resources/1","name":"resources/1"}`, "", false},
		{"拉取上限", rulev1.SubscriptionService_PullSubscriptionMessages_FullMethodName, `{"maxMessages":8}`, "", true},
		{
			"确认禁止扩租", rulev1.SubscriptionService_AckSubscriptionMessages_FullMethodName,
			`{"receipts":[{"extension":"5s"}]}`, "", false,
		},
		{
			"否认重投时长", rulev1.SubscriptionService_NackSubscriptionMessages_FullMethodName,
			`{"receipts":[{"retryDelay":"5s"}]}`, "", true,
		},
		{
			"扩租时长", rulev1.SubscriptionService_ExtendSubscriptionLeases_FullMethodName,
			`{"receipts":[{"extension":"5s"}]}`, "", true,
		},
		{"非签名动作", "/other", "plain", "query=value", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(tc.body))
			r.URL.RawQuery = tc.query
			err := checkSignedBody(r, tc.rpc, "resources/1")
			if !tc.valid {
				require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
				return
			}
			require.NoError(t, err)
			raw, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			assert.Equal(t, tc.body, string(raw))
		})
	}
}

func TestSignedActionBeforeReplay(t *testing.T) {
	t.Parallel()
	users, err := biz.NewAuthenticator(fakeVerifier{}, passGuard{})
	require.NoError(t, err)
	a := &authenticator{cfg: GatewayConfig{
		Users: users, AccessKeys: fakeAccessKeys{}, Limiter: fakeLimiter{}, Metrics: &fakeMetrics{}, Clock: clock.Real(),
	}}
	route := biz.Route{RequiredType: principal.TypeApp, RequireAppIdentity: true, RPC: issueRPC}
	ctx := context.WithValue(t.Context(), matchedRouteKey{}, route)
	for _, tc := range []struct {
		name, body string
		user       bool
		status     int
	}{
		{"已登录用户不能回放应用签票", "{}", true, http.StatusForbidden},
		{"签票组名称不一致", `{"name":"groups/other"}`, false, http.StatusBadRequest},
		{"一致的请求进入幂等层", `{"name":"groups/1"}`, false, http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/issue", strings.NewReader(tc.body))
			if tc.user {
				r.Header.Set("Authorization", "Bearer good")
			} else {
				r.Header.Set("X-Iot-AccessKey", "ak1")
				r.Header.Set("X-Iot-Signature", "ok")
			}
			w := httptest.NewRecorder()
			seen := false
			a.middleware(func(w http.ResponseWriter, r *http.Request, _ map[string]string) {
				seen = true
				got, ok := AuthResultFrom(r.Context())
				require.True(t, ok)
				require.Equal(t, principal.TypeApp, got.Principal.Type)
				w.WriteHeader(http.StatusNoContent)
			})(w, r, map[string]string{"name": "groups/1"})
			assert.Equal(t, tc.status, w.Code)
			assert.Equal(t, tc.status == http.StatusNoContent, seen)
			assert.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		})
	}
}

func TestWebhookPayload(t *testing.T) {
	t.Parallel()
	nested := func(n int) string { return `{"v":` + strings.Repeat("[", n-1) + strings.Repeat("]", n-1) + "}" }
	for _, tc := range []struct {
		name, input, request string
		valid                bool
	}{
		{"单一对象", ` {"v":true} `, sourceEvent, true},
		{"合法嵌套", nested(16), "", true},
		{"嵌套过深", nested(17), "", false},
		{"非法 UTF-8", "{\"x\":\"\xff\"}", "", false},
		{"重复键", `{"v":{"x":0,"x":1}}`, "", false},
		{"数组", `[{"v":true}]`, "", false},
		{"未闭合", `{"v":`, "", false},
		{"多余内容", "{} {}", "", false},
		{"刚好上限", "{}" + strings.Repeat(" ", 65534), "", true},
		{"超过上限", "{}" + strings.Repeat(" ", 65535), "", false},
		{"错误请求 ID", "{}", "0182381d-3e2c-73e6-9600-012345678912", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &rulev1.TriggerRuleWebhookRequest{SourceEventId: sourceEvent, InputJson: tc.input, RequestId: tc.request}
			assert.Equal(t, tc.valid, validWebhook(req))
		})
	}
}

func FuzzSignedWebhook(f *testing.F) {
	f.Add(validSigned, `{"v":0}`)
	f.Add(`{} {}`, `{"x":0,"x":0}`)
	f.Add("", "[")
	f.Fuzz(func(t *testing.T, raw, input string) {
		req := &rulev1.TriggerRuleWebhookRequest{SourceEventId: sourceEvent, InputJson: input}
		if validWebhook(req) {
			v := jsontext.Value(input)
			require.True(t, v.IsValid())
			require.Equal(t, jsontext.Kind('{'), v.Kind())
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(raw))
		if checkSignedBody(r, triggerRPC, "rules/1") != nil {
			return
		}
		got, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, raw, string(got))
		require.NoError(t, protojson.Unmarshal(got, req))
		require.True(t, validWebhook(req))
	})
}
