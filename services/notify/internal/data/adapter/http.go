package adapter

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func hashHex(raw []byte) string {
	h := sha256.Sum256(raw)
	return hex.EncodeToString(h[:])
}

func mac(key []byte, s string) []byte {
	h := hmac.New(sha256.New, key)
	_, _ = h.Write([]byte(s))
	return h.Sum(nil)
}

func reference(s string) bool {
	return s != "" && len(s) <= 256 && s == strings.TrimSpace(s) && utf8.ValidString(s) &&
		!strings.ContainsFunc(s, unicode.IsControl)
}

func jsonMedia(h http.Header) bool {
	vs := h.Values("Content-Type")
	if len(vs) != 1 {
		return false
	}
	mt, params, err := mime.ParseMediaType(vs[0])
	charset := params["charset"]
	return err == nil && mt == "application/json" && (charset == "" || strings.EqualFold(charset, "UTF-8"))
}

func mediaHeader() http.Header {
	return http.Header{"Content-Type": {"application/json"}}
}

// postJSON 仅处理单次请求，业务状态码须由具体协议再做判定。
func (a *Adapter) postJSON(ctx context.Context, op *attempt, r egress.Request, v any) (biz.Observation, bool) {
	resp, err := a.wire.send(ctx, op, r)
	if err != nil {
		return op.failure(err), false
	}
	if resp.StatusCode != http.StatusOK {
		return badHTTP(op, resp), false
	}
	if !jsonMedia(resp.Header) || len(resp.Body) > 65536 || !shallowJSON(resp.Body) ||
		json.Unmarshal(resp.Body, v) != nil {
		return unconfirmed(op), false
	}
	return biz.Observation{}, true
}

func unconfirmed(op *attempt) biz.Observation {
	if op.Operation == biz.Query {
		return problem(biz.Pending, "PROTOCOL")
	}
	return problem(biz.Unknown, "PROTOCOL")
}

func badHTTP(op *attempt, resp *egress.Response) biz.Observation {
	switch {
	case resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusUnauthorized:
		return problem(biz.Rejected, "IDENTITY")
	case resp.StatusCode == http.StatusTooManyRequests:
		o := problem(biz.Rejected, "RATE_LIMIT")
		o.Evidence.RetryAfterSeconds = retryAfter(resp.Header.Get("Retry-After"), op.clk.Now())
		return o
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		return problem(biz.Rejected, "REDIRECT")
	case resp.StatusCode == 400 || resp.StatusCode == 404 || resp.StatusCode == 405 ||
		resp.StatusCode == 413 || resp.StatusCode == 415 || resp.StatusCode == 422:
		return problem(biz.Rejected, "REQUEST")
	case resp.StatusCode >= 500:
		if op.Operation == biz.Query {
			return problem(biz.Pending, "SERVICE")
		}
		return problem(biz.Unknown, "SERVICE")
	default:
		return unconfirmed(op)
	}
}

func retryAfter(raw string, now time.Time) int {
	if sec, err := strconv.ParseUint(raw, 10, 31); err == nil {
		return min(int(sec), 86400)
	}
	if until, err := http.ParseTime(raw); err == nil && until.After(now) {
		return min(86400, 1+int(until.Sub(now)/time.Second))
	}
	return 0
}

// 对上游可扩展对象也限制未知字段的嵌套，避免用无关扩展耗尽解析资源。
func shallowJSON(p []byte) bool {
	d := jsontext.NewDecoder(bytes.NewReader(p))
	for {
		_, err := d.ReadToken()
		if err != nil {
			return errors.Is(err, io.EOF)
		}
		if d.StackDepth() > 16 {
			return false
		}
	}
}
