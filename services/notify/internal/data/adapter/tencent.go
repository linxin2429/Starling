package adapter

import (
	"context"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

type tencentReply struct {
	Response struct {
		Error         *struct{ Code string }
		SendStatusSet []struct {
			PhoneNumber, Code, SerialNo string
		}
		PullSmsSendStatusSet []tencentReceipt
	}
}

type tencentReceipt struct {
	PhoneNumber, SerialNo, ReportStatus string
	UserReceiveTime                     int64
}

func tencentRequest(m biz.Material, action string, payload any, now time.Time) (egress.Request, error) {
	const (
		algorithm = "TC3-HMAC-SHA256"
		headers   = "content-type;host;x-tc-action"
	)
	body, err := biz.Encode(payload)
	if err != nil {
		return egress.Request{}, err
	}
	h := mediaHeader()
	date := now.UTC().Format(time.DateOnly)
	stamp := strconv.FormatInt(now.Unix(), 10)
	scope := date + "/sms/tc3_request"
	canonical := "POST\n/\n\ncontent-type:application/json\nhost:" + m.Host + "\nx-tc-action:" +
		strings.ToLower(action) + "\n\n" + headers + "\n" + hashHex(body)
	toSign := algorithm + "\n" + stamp + "\n" + scope + "\n" + hashHex([]byte(canonical))
	day := mac([]byte("TC3"+m.Endpoint.SecretKey), date)
	signingKey := mac(mac(day, "sms"), "tc3_request")
	sig := hex.EncodeToString(mac(signingKey, toSign))
	h.Set("Authorization", algorithm+" Credential="+m.Endpoint.SecretID+"/"+scope+
		", SignedHeaders="+headers+", Signature="+sig)
	h.Set("X-TC-Action", action)
	h.Set("X-TC-Version", "2021-01-11")
	h.Set("X-TC-Timestamp", stamp)
	h.Set("X-TC-Region", m.Endpoint.Region)
	return egress.Request{Method: http.MethodPost, URL: "https://" + m.Host + "/", Body: body, Header: h}, nil
}

func (a *Adapter) tencentCall(ctx context.Context, op *attempt, action string, payload any,
) (*tencentReply, biz.Observation) {
	r, err := tencentRequest(op.Material, action, payload, a.clk.Now())
	if err != nil {
		return nil, problem(biz.NotSent, "INVALID_MATERIAL")
	}
	var reply tencentReply
	if out, ok := a.postJSON(ctx, op, r, &reply); !ok {
		return nil, out
	}
	if failure := reply.Response.Error; failure != nil {
		return nil, tencentError(op, failure.Code)
	}
	return &reply, biz.Observation{}
}

func tencentError(op *attempt, code string) biz.Observation {
	switch {
	case strings.HasPrefix(code, "AuthFailure."):
		return problem(biz.Rejected, "IDENTITY")
	case strings.HasPrefix(code, "LimitExceeded."), code == "RequestLimitExceeded":
		return problem(biz.Rejected, "RATE_LIMIT")
	case strings.HasPrefix(code, "InvalidParameter."), strings.HasPrefix(code, "InvalidParameterValue."),
		strings.HasPrefix(code, "FailedOperation.Sign"), strings.HasPrefix(code, "FailedOperation.Template"):
		return problem(biz.Rejected, "REQUEST")
	default:
		return unconfirmed(op)
	}
}

func (a *Adapter) tencent(ctx context.Context, op *attempt) biz.Observation {
	if op.Operation == biz.Query {
		return a.tencentQuery(ctx, op)
	}
	params := make([]string, len(op.Content.Parameters))
	for i, v := range op.Content.Parameters {
		params[i] = v.Value
	}
	payload := map[string]any{
		"PhoneNumberSet": []string{op.Content.Destination}, "SmsSdkAppId": op.Endpoint.SDKAppID,
		"SignName": op.Endpoint.SignName, "TemplateId": op.Content.TemplateID, "TemplateParamSet": params,
		"SessionContext": tracking(op.AttemptID),
	}
	reply, out := a.tencentCall(ctx, op, "SendSms", payload)
	if reply == nil {
		return out
	}
	set := reply.Response.SendStatusSet
	if len(set) != 1 || set[0].PhoneNumber != op.Content.Destination {
		return unconfirmed(op)
	}
	if set[0].Code != "Ok" {
		return tencentError(op, set[0].Code)
	}
	if !reference(set[0].SerialNo) {
		return unconfirmed(op)
	}
	return success(biz.Accepted, "SMS_ACCEPTED", set[0].SerialNo)
}

// 一份只读许可内至多五次查询，满页按秒二分；任一分片缺失或无法细分时不猜测结论。
func (a *Adapter) tencentQuery(ctx context.Context, op *attempt) biz.Observation {
	type interval struct{ start, end int64 }
	q := op.Lookup
	spans := []interval{{q.StartedAt.Unix() - 300, a.clk.Now().Unix()}}
	var match *tencentReceipt
	for n := 0; len(spans) > 0; n++ {
		if n >= MaxLookupRequests(op.Material) {
			return problem(biz.Pending, "TRUNCATED")
		}
		w := spans[0]
		spans = spans[1:]
		args := map[string]any{
			"PhoneNumber": q.Destination, "SmsSdkAppId": op.Endpoint.SDKAppID,
			"BeginTime": w.start, "EndTime": w.end, "Offset": 0, "Limit": 100,
		}
		reply, out := a.tencentCall(ctx, op, "PullSmsSendStatusByPhoneNumber", args)
		if reply == nil {
			return out
		}
		items := reply.Response.PullSmsSendStatusSet
		if len(items) >= 100 {
			if w.start >= w.end {
				return problem(biz.Pending, "TRUNCATED")
			}
			mid := w.start + (w.end-w.start)/2
			spans = append(spans, interval{w.start, mid}, interval{mid + 1, w.end})
			continue
		}
		var ok bool
		match, ok = matchTencent(q, items, match)
		if !ok {
			return unconfirmed(op)
		}
	}
	if match == nil {
		return problem(biz.Pending, "NOT_FOUND")
	}
	return tencentStatus(op, *match)
}

func matchTencent(q biz.QueryKey, items []tencentReceipt, found *tencentReceipt) (*tencentReceipt, bool) {
	for _, v := range items {
		if v.SerialNo != q.ProviderRef {
			continue
		}
		if found != nil || v.PhoneNumber != q.Destination {
			return nil, false
		}
		found = &v
	}
	return found, true
}

func tencentStatus(op *attempt, r tencentReceipt) biz.Observation {
	var result biz.Result
	switch r.ReportStatus {
	case "SUCCESS":
		result = biz.Delivered
	case "FAIL":
		result = biz.Failed
	default:
		return unconfirmed(op)
	}
	out := success(result, "SMS_REPORT", r.SerialNo)
	if r.UserReceiveTime > 0 {
		out.Evidence.ProviderTime = time.Unix(r.UserReceiveTime, 0).UTC()
	}
	return out
}
