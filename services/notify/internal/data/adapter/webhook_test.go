package adapter

import (
	"bytes"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func signedReceipt(t *testing.T, m biz.Material, key []byte) *egress.Response {
	t.Helper()
	digest, err := WebhookDigest(m)
	require.NoError(t, err)
	body, err := biz.Encode(receipt{
		Version: 1, State: "COMMITTED", MessageID: m.DispatchID, RequestDigest: digest,
		ReceiptID: "receipt-unit", CommittedAt: sampleTime(),
	})
	require.NoError(t, err)
	r := response(string(body))
	r.Header.Set(receiptHeader, egress.Sign(key, sampleTime(), body))
	return r
}

func TestSignedReceipt(t *testing.T) {
	t.Parallel()
	key := bytes.Repeat([]byte{3}, 32)
	for _, op := range []biz.Operation{biz.Send, biz.Query} {
		m := makeMaterial(biz.Webhook, op)
		r := signedReceipt(t, m, key)
		out, calls := dispatchReply(t, m, r)
		require.Len(t, calls, 1)
		if op == biz.Send {
			require.Equal(t, biz.Accepted, out.Result)
			require.Equal(t, "HTTP_ACCEPTED", out.Evidence.Kind)
			require.Equal(t, m.Endpoint.URL, calls[0].URL)
			require.Contains(t, string(calls[0].Body), "登录查看")
			digest, err := WebhookDigest(m)
			require.NoError(t, err)
			require.Equal(t, digest, hashHex(calls[0].Body))
		} else {
			require.Equal(t, biz.Pending, out.Result)
			require.Equal(t, m.Endpoint.QueryURL, calls[0].URL)
			require.Len(t, decodeBody(t, calls[0].Body), 3)
			require.NotContains(t, string(calls[0].Body), "登录查看")
		}
		require.Equal(t, m.DispatchID, calls[0].MessageID)
		require.Equal(t, m.DispatchID, decodeBody(t, calls[0].Body)["messageId"])
		require.Equal(t, m.Endpoint.SigningKey, calls[0].Secret)
		require.Empty(t, m.Endpoint.ReceiptKey)
		digest, ok := VerifyReceipt(m, out, key)
		require.True(t, ok)
		require.Equal(t, hashHex([]byte("receipt-unit")), digest)
		_, ok = VerifyReceipt(m, out, m.Endpoint.SigningKey)
		require.False(t, ok)
		out.ObservedAt = sampleTime().Add(6 * time.Minute)
		_, ok = VerifyReceipt(m, out, key)
		require.False(t, ok)
	}
}

func TestWebhookReceiptRejects(t *testing.T) {
	t.Parallel()
	key := bytes.Repeat([]byte{3}, 32)
	m := makeMaterial(biz.Webhook, biz.Send)
	digest, err := WebhookDigest(m)
	require.NoError(t, err)
	for _, edit := range []func(r *egress.Response){
		func(r *egress.Response) { r.Header.Add(receiptHeader, r.Header.Get(receiptHeader)) },
		func(r *egress.Response) { r.Header.Set(receiptHeader, r.Header.Get(receiptHeader)+",v1=00") },
		func(r *egress.Response) { r.Header.Set("Content-Type", "text/html") },
		func(r *egress.Response) { r.StatusCode = http.StatusAccepted },
		func(r *egress.Response) { r.Body = bytes.Repeat([]byte("a"), maxReceipt+1) },
		func(r *egress.Response) { r.Body = nil },
	} {
		r := signedReceipt(t, m, key)
		edit(r)
		o, _ := dispatchReply(t, m, r)
		require.Equal(t, biz.Accepted, o.Result)
		_, ok := VerifyReceipt(m, o, key)
		require.False(t, ok)
	}
	for _, replace := range [][2]string{
		{"COMMITTED", "PENDING"},
		{m.DispatchID, "other"},
		{digest, strings.Repeat("0", 64)},
		{"receipt-unit", ""},
		{`"version":1`, `"version":1,"version":1`},
		{`"version":1`, `"version":1,"next":"https://wrong"`},
		{"2026-12-27T02:05:03Z", "2026-12-27T01:01:01Z"},
		{"2026-12-27T02:05:03Z", "2026-12-27T10:01:01Z"},
	} {
		r := signedReceipt(t, m, key)
		r.Body = bytes.ReplaceAll(r.Body, []byte(replace[0]), []byte(replace[1]))
		r.Header.Set(receiptHeader, egress.Sign(key, sampleTime(), r.Body))
		o, _ := dispatchReply(t, m, r)
		_, ok := VerifyReceipt(m, o, key)
		require.False(t, ok, replace)
	}
	m.SignedReceipt = false
	o, _ := dispatchReply(t, m, &egress.Response{StatusCode: 202})
	require.Equal(t, biz.Accepted, o.Result)
	require.Empty(t, o.Evidence.ReceiptBody)
	o, _ = dispatchReply(t, makeMaterial(biz.Webhook, biz.Query), &egress.Response{StatusCode: 404})
	require.Equal(t, biz.Pending, o.Result)
}

func FuzzWebhookReceipt(f *testing.F) {
	f.Add([]byte(`{"version":1,"state":"COMMITTED"}`))
	f.Add([]byte(`{"version":1,"version":1}`))
	f.Fuzz(func(t *testing.T, p []byte) {
		m := makeMaterial(biz.Webhook, biz.Send)
		key := bytes.Repeat([]byte{3}, 32)
		o := biz.Observation{
			StartedAt: sampleTime(), ObservedAt: sampleTime(),
			Evidence: biz.Evidence{ReceiptBody: p, ReceiptSignature: egress.Sign(key, sampleTime(), p)},
		}
		_, ok := VerifyReceipt(m, o, key)
		require.False(t, ok)
	})
}
