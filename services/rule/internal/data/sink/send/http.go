package send

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

type operation struct {
	method, path, contentType string
	body                      []byte
}

func (a *attempt) http(ctx context.Context) biz.Outcome {
	op, err := operationFor(a.m)
	if err != nil {
		return outcome(biz.Rejected, "ENCODING")
	}
	req, err := a.request(ctx, op)
	if err != nil {
		return outcome(biz.PolicyBlocked, "REQUEST")
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return a.failure(err)
	}
	data, err := io.ReadAll(resp.Body)
	closeErr := resp.Body.Close()
	if err := errors.Join(err, closeErr); err != nil {
		return a.failure(err)
	}
	if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
		a.pass(auth)
	}
	return classify(a.m, resp.StatusCode, resp.Header, data, a.clock.Now())
}

func operationFor(m *biz.Material) (operation, error) {
	d := &m.Config
	switch d.Protocol {
	case biz.Webhook:
		if m.Purpose == biz.ProbeOnly {
			return operation{method: http.MethodHead, path: d.Path}, nil
		}
		return operation{http.MethodPost, d.Path, "application/json", m.Payload}, nil
	case biz.S3:
		return objectOp(m), nil
	case biz.Elastic:
		return elasticOp(m)
	case biz.ClickHouse:
		return clickOp(m)
	case biz.Influx:
		return influxOp(m), nil
	case biz.TDengine:
		return tdOp(m)
	default:
		return operation{}, biz.ErrEndpoint
	}
}

func (a *attempt) request(ctx context.Context, op operation) (*http.Request, error) {
	m := a.m
	req, err := http.NewRequestWithContext(ctx, op.method, "https://"+m.Config.Host+op.path, bytes.NewReader(op.body))
	if err != nil {
		return nil, biz.ErrEndpoint
	}
	if req.URL.Host != m.Config.Host || req.URL.User != nil || req.URL.Fragment != "" {
		return nil, biz.ErrEndpoint
	}
	req.Header.Set("Accept-Encoding", "identity")
	if op.contentType != "" {
		req.Header.Set("Content-Type", op.contentType)
	}
	req.GetBody = nil
	if req.ContentLength > 0 {
		req.Body = &guardedBody{ReadCloser: req.Body, check: func() error { return a.check(ctx) }}
	}
	if m.Config.Protocol == biz.S3 {
		if err := signObject(ctx, req, m, op.body, a.clock.Now()); err != nil {
			return nil, err
		}
		return req, nil
	}
	if m.ActionID != "" {
		req.Header.Set(egress.HeaderMessageID, m.ActionID)
	}
	req.Header.Set(egress.HeaderSignature, egress.Sign(m.Credential.SigningKey, a.clock.Now(), op.body))
	switch m.Credential.Scheme {
	case "account":
		req.SetBasicAuth(m.Credential.Login, string(m.Credential.Secret))
	case "token":
		scheme := "Bearer "
		if m.Config.Protocol == biz.Influx {
			scheme = "Token "
		}
		req.Header.Set("Authorization", scheme+string(m.Credential.Secret))
	}
	return req, nil
}

type guardedBody struct {
	io.ReadCloser
	check func() error
}

func (b *guardedBody) Read(p []byte) (int, error) {
	if err := b.check(); err != nil {
		return 0, err
	}
	return b.ReadCloser.Read(p)
}

func classify(m *biz.Material, code int, h http.Header, body []byte, now time.Time) biz.Outcome {
	if enc := h.Values("Content-Encoding"); len(enc) > 1 || len(enc) == 1 && !strings.EqualFold(enc[0], "identity") {
		return outcome(biz.Ambiguous, "ENCODING_UNEXPECTED")
	}
	if code < 200 || code > 299 {
		return httpError(m, code, h, now)
	}
	switch m.Config.Protocol {
	case biz.Webhook:
		return biz.Result(biz.Confirmed, "HTTP_ACCEPTED", []byte(strconv.Itoa(code)))
	case biz.Elastic:
		o := elasticResult(m, code, body)
		if o.Kind == biz.Retryable {
			o.RetryAfter = retryAfter(h.Get("Retry-After"), now)
		}
		return o
	case biz.S3:
		return objectResult(m, code, h)
	case biz.Influx:
		return influxResult(m, code, body)
	case biz.TDengine:
		return tdResult(m, code, body)
	case biz.ClickHouse:
		return clickResult(m, code, h, body)
	default:
		return outcome(biz.Rejected, "UNKNOWN_PROTOCOL")
	}
}

func httpError(m *biz.Material, code int, h http.Header, now time.Time) biz.Outcome {
	switch {
	case code == 401 || code == 403:
		return outcome(biz.PolicyBlocked, "AUTHENTICATION")
	case code == 404 && m.Purpose == biz.Query:
		return outcome(biz.Absent, "NOT_FOUND")
	case m.Config.Protocol == biz.S3 && (code == 409 || code == 412):
		return outcome(biz.Ambiguous, "CONDITION_FAILED")
	case code >= 300 && code < 400:
		return outcome(biz.PolicyBlocked, "REDIRECT")
	default:
		return temporary(code, h, now)
	}
}

func temporary(code int, h http.Header, now time.Time) biz.Outcome {
	switch {
	case code == 408 || code == 429 || code >= 500:
		return biz.Outcome{
			Kind: biz.Ambiguous, Reason: "HTTP_UNCERTAIN", Fault: code != 429,
			RetryAfter: retryAfter(h.Get("Retry-After"), now),
		}
	case code >= 400 && code < 500:
		return outcome(biz.Rejected, "REQUEST_REJECTED")
	default:
		return outcome(biz.Ambiguous, "HTTP_INVALID")
	}
}

func retryAfter(raw string, now time.Time) time.Duration {
	if n, err := strconv.ParseUint(raw, 10, 32); err == nil {
		return min(24*time.Hour, time.Duration(n)*time.Second)
	}
	when, err := http.ParseTime(raw)
	if err != nil {
		return 0
	}
	return min(24*time.Hour, max(0, when.Sub(now)))
}

func digest(m *biz.Material) string { return hex.EncodeToString(m.Digest[:]) }

func compare(m *biz.Material, remote string) biz.Outcome {
	if remote == digest(m) {
		return biz.Result(biz.Confirmed, "MATCHED", []byte(remote))
	}
	return outcome(biz.Conflict, "DIGEST_MISMATCH")
}
