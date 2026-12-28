package subscriptionclient

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func testGroup() string {
	return "ruleSubscriptions/" + idgen.NewString() + "/groups/" + idgen.NewString()
}

func testClient(t *testing.T, h http.HandlerFunc) *Client {
	t.Helper()
	s := httptest.NewTLSServer(h)
	t.Cleanup(s.Close)
	roots := x509.NewCertPool()
	roots.AddCert(s.Certificate())
	signer, err := authn.NewAKSKSigner("app", []byte(crypto.RandomToken(32)), clock.Real())
	require.NoError(t, err)
	c, err := New(s.URL, "wss"+strings.TrimPrefix(s.URL, "https"), roots, signer)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c
}

func TestEndpoints(t *testing.T) {
	c := testClient(t, func(http.ResponseWriter, *http.Request) { t.Error("非法参数不得发出请求") })
	roots := x509.NewCertPool()
	for _, tc := range []struct{ api, ws string }{
		{"http://local", "wss://local"},
		{"https://local", "ws://local"},
		{"https://local", "wss://different"},
		{"https://user@local", "wss://local"},
		{"https://local", "wss://local?ticket=x"},
		{"https://local/", "wss://local/path"},
		{"https://local#", "wss://local"},
	} {
		_, err := New(tc.api, tc.ws, roots, c.signer)
		require.ErrorIs(t, err, errEndpoint)
	}
	_, err := New("https://local", "wss://local", nil, c.signer)
	require.ErrorIs(t, err, errEndpoint)
	_, err = New("https://local", "wss://local", roots, nil)
	require.ErrorIs(t, err, errEndpoint)
	_, _, err = c.Open(t.Context(), testGroup()+"?ticket=x", crypto.RandomToken(32))
	require.ErrorIs(t, err, errRequest)
	_, _, err = c.Open(t.Context(), testGroup(), "invalid")
	require.ErrorIs(t, err, errRequest)
	in := &rulev1.IssueSubscriptionGroupTicketRequest{}
	out := &rulev1.IssueSubscriptionGroupTicketResponse{}
	for _, bad := range []string{"rules/../other", testGroup() + ":pull?x=1", "/api/v1/" + testGroup() + ":issueTicket"} {
		require.ErrorIs(t, c.Post(t.Context(), bad, in, out), errRequest)
	}
}

func TestHTTPS(t *testing.T) {
	group, ticket := testGroup(), crypto.RandomToken(32)
	var calls int
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/api/v1/"+group+":issueTicket", r.URL.Path)
		assert.Empty(t, r.URL.RawQuery)
		assert.Equal(t, "app", r.Header.Get(authn.HeaderAccessKey))
		assert.NotEmpty(t, r.Header.Get(authn.HeaderNonce))
		assert.NotEmpty(t, r.Header.Get(authn.HeaderSignature))
		assert.NotNil(t, r.TLS)
		switch calls {
		case 1:
			_, err := w.Write([]byte(`{"ticket":"` + ticket + `","groupRevision":"3"}`))
			assert.NoError(t, err)
		case 2:
			w.WriteHeader(http.StatusConflict)
			_, err := w.Write([]byte(`{"reason":"CONFLICT","message":"` + ticket + `"}`))
			assert.NoError(t, err)
		default:
			http.Redirect(w, r, "/blocked", http.StatusTemporaryRedirect)
		}
	})
	in := &rulev1.IssueSubscriptionGroupTicketRequest{RequestId: uuid.NewV4().String()}
	out := &rulev1.IssueSubscriptionGroupTicketResponse{}
	require.NoError(t, c.Post(t.Context(), group+":issueTicket", in, out))
	require.True(t, ticket == out.GetTicket())
	require.EqualValues(t, 3, out.GetGroupRevision())
	err := c.Post(t.Context(), group+":issueTicket", in, out)
	failure, ok := errors.AsType[*Failure](err)
	require.True(t, ok)
	require.Equal(t, http.StatusConflict, failure.Code)
	require.Equal(t, "CONFLICT", failure.Reason)
	require.NotContains(t, err.Error(), ticket)
	require.ErrorIs(t, c.Post(t.Context(), group+":issueTicket", in, out), errResponse)
	require.Equal(t, 3, calls)
}

func TestResponseSafety(t *testing.T) {
	out := &rulev1.PullSubscriptionMessagesResponse{}
	for _, tc := range []struct {
		code int
		body string
	}{
		{http.StatusForbidden, `{"reason":"not an enum"}`},
		{http.StatusBadRequest, `{"message":"bad"}`},
		{http.StatusOK, `{"messages":"not an array"}`},
		{http.StatusOK, strings.Repeat(" ", responseLimit+1)},
	} {
		require.ErrorIs(t, response(tc.code, []byte(tc.body), out), errResponse)
	}
}

func accept(t *testing.T, w http.ResponseWriter, r *http.Request) *websocket.Conn {
	t.Helper()
	assert.Empty(t, r.URL.RawQuery)
	assert.Empty(t, r.Header.Get("Origin"))
	assert.Empty(t, r.Header.Get("Cookie"))
	assert.Empty(t, r.Header.Get(authn.HeaderSignature))
	assert.Empty(t, r.Header.Get("Sec-WebSocket-Extensions"))
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{subprotocol}})
	if !assert.NoError(t, err) {
		return nil
	}
	return c
}

func next(ctx context.Context, t *testing.T, c *websocket.Conn) *rulev1.ClientFrame {
	t.Helper()
	kind, raw, err := c.Read(ctx)
	if !assert.NoError(t, err) {
		return nil
	}
	assert.Equal(t, websocket.MessageText, kind)
	var frame rulev1.ClientFrame
	assert.True(t, protojson.Unmarshal(raw, &frame) == nil)
	return &frame
}

func TestSession(t *testing.T) {
	group, ticket := testGroup(), crypto.RandomToken(32)
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/ws/v1/"+group, r.URL.Path)
		conn := accept(t, w, r)
		if conn == nil {
			return
		}
		defer conn.CloseNow()
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		open := next(ctx, t, conn)
		assert.True(t, ticket == open.GetOpen().GetTicket())
		assert.Empty(t, open.GetRequestId())
		assert.NoError(t, conn.Write(ctx, websocket.MessageText, []byte(`{"ready":{"groupRevision":"3","generation":"1"}}`)))
		pull := next(ctx, t, conn)
		assert.EqualValues(t, 3, pull.GetPull().GetMaxMessages())
		assert.Regexp(t, requestPattern, pull.GetRequestId())
		msg := `{"requestId":"` + pull.GetRequestId() + `","messages":{"generation":"1","tail":"12"}}`
		assert.NoError(t, conn.Write(ctx, websocket.MessageText, []byte(msg)))
		ack := next(ctx, t, conn)
		assert.NotNil(t, ack.GetAck())
		result := `{"requestId":"` + ack.GetRequestId() + `","result":{"committed":"12"}}`
		assert.NoError(t, conn.Write(ctx, websocket.MessageText, []byte(result)))
		assert.NoError(t, conn.Close(websocket.StatusPolicyViolation, ticket))
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	session, ready, err := c.Open(ctx, group, ticket)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, session.Close()) })
	require.EqualValues(t, 3, ready.GetGroupRevision())
	req := &rulev1.ClientFrame{Operation: &rulev1.ClientFrame_Pull_{Pull: &rulev1.ClientFrame_Pull{MaxMessages: 3}}}
	frame, err := session.Call(ctx, req)
	require.NoError(t, err)
	require.Empty(t, req.GetRequestId())
	require.EqualValues(t, 12, frame.GetMessages().GetTail())
	frame, err = session.Call(ctx, &rulev1.ClientFrame{RequestId: uuid.NewV4().String(), Operation: &rulev1.ClientFrame_Ack_{Ack: &rulev1.ClientFrame_Ack{Generation: 1}}})
	require.NoError(t, err)
	require.EqualValues(t, 12, frame.GetResult().GetCommitted())
	err = session.WaitClosed(ctx)
	closed, ok := errors.AsType[*Closed](err)
	require.True(t, ok)
	require.Equal(t, websocket.StatusPolicyViolation, closed.Code)
	require.NotContains(t, err.Error(), ticket)
	require.NoError(t, session.Close(), "撤权关闭后的清理必须可以重复调用")
}

func TestWebhookNonce(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		reason string
	}{
		{"rejected", http.StatusUnauthorized, "NONCE_REPLAYED"},
		{"second_success", http.StatusOK, ""},
		{"other_reason", http.StatusUnauthorized, "TOKEN_EXPIRED"},
		{"other_code", http.StatusForbidden, "NONCE_REPLAYED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule, execution := "rules/"+idgen.NewString(), idgen.NewString()
			var mu sync.Mutex
			var firstNonce, firstSignature, firstBody string
			resp := []byte(`{"executionId":"` + execution + `"}`)
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				assert.Equal(t, "/api/v1/"+rule+":triggerWebhook", r.URL.Path)
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				nonce, sig := r.Header.Get(authn.HeaderNonce), r.Header.Get(authn.HeaderSignature)
				assert.True(t, nonce != "" && sig != "" && len(body) > 0)
				if firstNonce == "" {
					firstNonce, firstSignature, firstBody = nonce, sig, string(body)
					_, err = w.Write(resp)
					assert.NoError(t, err)
					return
				}
				assert.True(t, firstNonce == nonce && firstSignature == sig && firstBody == string(body))
				if tc.status != http.StatusOK {
					w.WriteHeader(tc.status)
					_, err = w.Write([]byte(`{"reason":"` + tc.reason + `"}`))
				} else {
					_, err = w.Write(resp)
				}
				assert.NoError(t, err)
			})
			req := &rulev1.TriggerRuleWebhookRequest{SourceEventId: uuid.NewV4().String(), InputJson: "{}"}
			reply, err := c.CheckWebhookNonce(t.Context(), rule, req)
			if tc.name == "rejected" {
				require.NoError(t, err)
				require.Equal(t, execution, reply.GetExecutionId())
			} else {
				require.Error(t, err)
				require.Nil(t, reply)
			}
		})
	}
}

func TestWebhookRestrictedToInput(t *testing.T) {
	c := testClient(t, func(_ http.ResponseWriter, _ *http.Request) { t.Error("请求路径不应通过") })
	_, err := c.CheckWebhookNonce(t.Context(), "rules/"+idgen.NewString(), nil)
	require.ErrorIs(t, err, errRequest)
	_, err = c.CheckWebhookNonce(t.Context(), testGroup(), &rulev1.TriggerRuleWebhookRequest{})
	require.ErrorIs(t, err, errRequest)
}
