package subscriptionclient

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/crypto"
)

func TestRejectHandshake(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind websocket.MessageType
		raw  string
	}{
		{"二进制", websocket.MessageBinary, `{"ready":{}}`},
		{"首帧未就绪", websocket.MessageText, `{"result":{}}`},
		{"未知字段", websocket.MessageText, `{"ready":{"extra":1}}`},
		{"未协商子协议", 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				if tc.kind == 0 {
					conn, err := websocket.Accept(w, r, nil)
					if assert.NoError(t, err) {
						defer conn.CloseNow()
					}
					return
				}
				conn := accept(t, w, r)
				if conn == nil {
					return
				}
				defer conn.CloseNow()
				ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
				defer cancel()
				next(ctx, t, conn)
				assert.NoError(t, conn.Write(ctx, tc.kind, []byte(tc.raw)))
			})
			_, _, err := c.Open(t.Context(), testGroup(), crypto.RandomToken(32))
			require.ErrorIs(t, err, errFrame)
		})
	}
}

func TestCanceled(t *testing.T) {
	c := testClient(t, func(http.ResponseWriter, *http.Request) { t.Error("已取消的请求不得抵达") })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	group := testGroup()
	_, _, err := c.Open(ctx, group, crypto.RandomToken(32))
	require.ErrorIs(t, err, context.Canceled)
	err = c.Post(ctx, group+":issueTicket", &rulev1.IssueSubscriptionGroupTicketRequest{}, &rulev1.IssueSubscriptionGroupTicketResponse{})
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, transportError(context.Canceled), context.Canceled)
}

func TestInvalidClientFrame(t *testing.T) {
	for _, frame := range []*rulev1.ClientFrame{
		nil,
		{Operation: &rulev1.ClientFrame_Open_{Open: &rulev1.ClientFrame_Open{Ticket: crypto.RandomToken(32)}}},
		{RequestId: uuid.NewV7().String(), Operation: &rulev1.ClientFrame_Pull_{Pull: &rulev1.ClientFrame_Pull{}}},
		{Operation: &rulev1.ClientFrame_Ack_{Ack: &rulev1.ClientFrame_Ack{Receipts: []*rulev1.SubscriptionReceipt{
			{ReceiptToken: strings.Repeat("x", 32<<10)},
		}}}},
	} {
		_, err := new(Session).Call(t.Context(), frame)
		require.ErrorIs(t, err, errRequest)
	}
}

func TestReplyCorrelation(t *testing.T) {
	req := &rulev1.ClientFrame{
		RequestId: uuid.NewV4().String(), Operation: &rulev1.ClientFrame_Pull_{Pull: &rulev1.ClientFrame_Pull{MaxMessages: 1}},
	}
	prefix := `{"requestId":"` + req.GetRequestId() + `",`
	for _, raw := range []string{
		`{"messages":{}}`, prefix + `"ready":{}}`, prefix + `"messages":{},"messages":{}}`,
		prefix + `"messages":{}}{}`, prefix + `"error":{"reason":"untrusted contact address"}}`,
	} {
		_, err := decode([]byte(raw), req)
		require.ErrorIs(t, err, errFrame)
	}
	_, err := decode([]byte(prefix+`"error":{"code":7,"reason":"PERMISSION_DENIED","message":"private"}}`), req)
	failure, ok := errors.AsType[*Failure](err)
	require.True(t, ok)
	require.Equal(t, "PERMISSION_DENIED", failure.Reason)
	require.NotContains(t, err.Error(), "private")
}

func FuzzSubscriptionFrame(f *testing.F) {
	const id = "00000000-0000-4000-8000-000000000099"
	f.Add([]byte(`{"requestId":"` + id + `","messages":{"tail":"1"}}`))
	f.Add([]byte(`{"requestId":"` + id + `","error":{"reason":"PERMISSION_DENIED"}}`))
	f.Add([]byte(`{}{}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		req := &rulev1.ClientFrame{RequestId: id, Operation: &rulev1.ClientFrame_Pull_{Pull: &rulev1.ClientFrame_Pull{}}}
		frame, err := decode(raw, req)
		if err == nil {
			require.Equal(t, id, frame.GetRequestId())
			require.NotNil(t, frame.GetMessages())
		}
	})
}
