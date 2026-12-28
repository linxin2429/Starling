package adapter

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

type webhookMessage struct {
	Version    int       `json:"version"`
	MessageID  string    `json:"messageId"`
	Category   string    `json:"category"`
	Event      string    `json:"event"`
	Severity   int       `json:"severity"`
	Count      int       `json:"count"`
	OccurredAt time.Time `json:"occurredAt"`
	Text       string    `json:"text"`
	ExpiresAt  time.Time `json:"expiresAt"`
}

type webhookQuery struct {
	Version       int    `json:"version"`
	MessageID     string `json:"messageId"`
	RequestDigest string `json:"requestSha256"`
}

type receipt struct {
	Version       int       `json:"version"`
	MessageID     string    `json:"messageId"`
	RequestDigest string    `json:"requestSha256"`
	State         string    `json:"state"`
	ReceiptID     string    `json:"receiptId"`
	CommittedAt   time.Time `json:"committedAt"`
}

const (
	receiptHeader = "X-Iot-Receipt-Signature"
	maxReceipt    = 16 << 10
)

func encodeMessage(m biz.Material) ([]byte, error) {
	return biz.Encode(webhookMessage{
		Version: 1, MessageID: m.DispatchID, Category: m.Content.Category, Event: m.Content.Event,
		Severity: m.Content.Severity, Count: m.Content.Count, OccurredAt: m.Content.OccurredAt.UTC(),
		Text: m.Content.Text, ExpiresAt: m.Deadline.UTC(),
	})
}

// WebhookDigest 按实际发送编码计算固定摘要。查证沿用原始摘要，禁止用查证体重算。
func WebhookDigest(m biz.Material) (string, error) {
	if m.Operation == biz.Query {
		return m.Lookup.RequestDigest, nil
	}
	raw, err := encodeMessage(m)
	if err != nil {
		return "", err
	}
	return hashHex(raw), nil
}

func (a *Adapter) webhook(ctx context.Context, op *attempt) biz.Observation {
	request := egress.Request{
		URL: op.Endpoint.URL, Header: mediaHeader(),
		MessageID: op.DispatchID, Secret: op.Endpoint.SigningKey,
	}
	var err error
	if op.Operation == biz.Query {
		request.URL = op.Endpoint.QueryURL
		request.Body, err = biz.Encode(webhookQuery{
			Version:   1,
			MessageID: op.DispatchID, RequestDigest: op.Lookup.RequestDigest,
		})
	} else {
		request.Body, err = encodeMessage(op.Material)
	}
	if err != nil {
		return problem(biz.NotSent, "INVALID_MATERIAL")
	}
	resp, err := a.wire.send(ctx, op, request)
	if err != nil {
		return op.failure(err)
	}
	return inspectReceipt(op, resp)
}

func inspectReceipt(op *attempt, r *egress.Response) biz.Observation {
	if op.Operation == biz.Query && r.StatusCode == http.StatusNotFound {
		return problem(biz.Pending, "NOT_FOUND")
	}
	if r.StatusCode < 200 || r.StatusCode >= 300 {
		return badHTTP(op, r)
	}
	o := success(biz.Accepted, "HTTP_ACCEPTED", "")
	if op.Operation == biz.Query {
		o = problem(biz.Pending, "NO_RECEIPT")
	}
	if !op.SignedReceipt {
		return o
	}
	h := r.Header.Values(receiptHeader)
	if r.StatusCode != http.StatusOK || len(h) != 1 || len(h[0]) > 256 || !jsonMedia(r.Header) ||
		len(r.Body) > maxReceipt || len(r.Body) == 0 {
		o.Evidence.Reason = "RECEIPT_INVALID"
		return o
	}
	// 原始签收字节交回 API；出口不持有响应密钥，无资格直接声明送达。
	o.Evidence.ReceiptSignature = h[0]
	o.Evidence.ReceiptBody = r.Body
	return o
}

// VerifyReceipt 仅供 API 结算端使用。绑定原物理发送、首次写入、实际投递字节、签约端点密钥和签收时刻。
// 仅在全部通过后给出可持久化的回证摘要，拒绝方不暴露原始签收。
func VerifyReceipt(m biz.Material, o biz.Observation, key []byte) (string, bool) {
	sig, body := o.Evidence.ReceiptSignature, o.Evidence.ReceiptBody
	if !m.SignedReceipt || len(key) < 32 || len(body) > maxReceipt || len(sig) > 256 ||
		!strings.HasPrefix(sig, "t=") || strings.Count(sig, ",") != 1 || !strings.Contains(sig, ",v1=") {
		return "", false
	}
	const skew = egress.DefaultSignatureTolerance
	if egress.VerifySignature(sig, key, body, o.ObservedAt, skew) != nil {
		return "", false
	}
	var r receipt
	if json.Unmarshal(body, &r, json.RejectUnknownMembers(true)) != nil {
		return "", false
	}
	return r.verify(m, o)
}

func (r receipt) verify(m biz.Material, o biz.Observation) (string, bool) {
	const skew = egress.DefaultSignatureTolerance
	digest, err := WebhookDigest(m)
	if err != nil || r.Version != 1 || r.MessageID != m.DispatchID || r.State != "COMMITTED" ||
		r.RequestDigest != digest || !reference(r.ReceiptID) {
		return "", false
	}
	start := o.StartedAt
	if m.Operation == biz.Query {
		start = m.Lookup.StartedAt
	}
	if start.IsZero() || r.CommittedAt.Before(start.Add(-skew)) || r.CommittedAt.After(o.ObservedAt.Add(skew)) {
		return "", false
	}
	return hashHex([]byte(r.ReceiptID)), true
}
