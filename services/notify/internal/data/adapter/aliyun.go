package adapter

import (
	"context"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

type aliReply struct {
	Code    string
	BizID   string `json:"BizId"`
	CallID  string `json:"CallId"`
	Data    jsontext.Value
	Details struct {
		Items []aliSMSReport `json:"SmsSendDetailDTO"`
	} `json:"SmsSendDetailDTOs"`
}

type aliSMSReport struct {
	Phone       string `json:"PhoneNum"`
	Template    string `json:"TemplateCode"`
	Tracking    string `json:"OutId"`
	Status      int    `json:"SendStatus"`
	Reason      string `json:"ErrCode"`
	ReceiveDate string
}

type voiceReport struct {
	State     jsontext.Value `json:"state"`
	Duration  int            `json:"duration"`
	Callee    string         `json:"callee"`
	StartDate string         `json:"startDate"`
	Created   string         `json:"gmtCreate"`
	CallID    string         `json:"callId"`
}

// 每轮签名用独立随机数。按 ACS3 规则对查询参数排序并使用 RFC 3986 编码。
func aliyunRequest(m biz.Material, action string, params url.Values, now time.Time, nonce string) egress.Request {
	const algorithm = "ACS3-HMAC-SHA256"
	const signed = "host;x-acs-action;x-acs-content-sha256;x-acs-date;x-acs-signature-nonce;x-acs-version"
	query := strings.ReplaceAll(params.Encode(), "+", "%20")
	hash := hashHex(nil)
	date := now.UTC().Format(time.RFC3339)
	h := http.Header{}
	h.Set("X-Acs-Action", action)
	h.Set("X-Acs-Date", date)
	h.Set("X-Acs-Signature-Nonce", nonce)
	h.Set("X-Acs-Version", "2017-05-25")
	h.Set("X-Acs-Content-Sha256", hash)
	h.Set("Accept", "application/json")
	canonical := "POST\n/\n" + query + "\nhost:" + m.Host + "\n"
	for k := range strings.SplitSeq(strings.TrimPrefix(signed, "host;"), ";") {
		canonical += k + ":" + h.Get(k) + "\n"
	}
	canonical += "\n" + signed + "\n" + hash
	toSign := algorithm + "\n" + hashHex([]byte(canonical))
	sig := hex.EncodeToString(mac([]byte(m.Endpoint.AccessKeySecret), toSign))
	h.Set("Authorization", algorithm+" Credential="+m.Endpoint.AccessKeyID+",SignedHeaders="+signed+",Signature="+sig)
	return egress.Request{Method: http.MethodPost, URL: "https://" + m.Host + "/?" + query, Header: h}
}

// 语音外部流水码最多 15 字符。它只用于精确匹配，不能充当幂等键。
func tracking(id string) string {
	return hashHex([]byte(id))[:15]
}

func aliyunSend(m biz.Material) (string, url.Values, error) {
	values := make(map[string]string, len(m.Content.Parameters))
	for _, v := range m.Content.Parameters {
		values[v.Name] = v.Value
	}
	p, err := biz.Encode(values)
	if err != nil {
		return "", nil, err
	}
	params := url.Values{"OutId": {tracking(m.AttemptID)}}
	phone := strings.TrimPrefix(m.Content.Destination, "+86")
	if m.Channel == biz.AliSMS {
		params.Set("PhoneNumbers", phone)
		params.Set("TemplateCode", m.Content.TemplateID)
		params.Set("SignName", m.Endpoint.SignName)
		params.Set("TemplateParam", string(p))
		return "SendSms", params, nil
	}
	params.Set("CalledNumber", phone)
	if m.Endpoint.Caller != "" {
		params.Set("CalledShowNumber", m.Endpoint.Caller)
	}
	params.Set("TtsCode", m.Content.TemplateID)
	params.Set("TtsParam", string(p))
	params.Set("PlayTimes", "1")
	return "SingleCallByTts", params, nil
}

func aliyunQuery(m biz.Material, day time.Time) (string, url.Values) {
	q := m.Lookup
	if m.Channel == biz.AliVoice {
		return "QueryCallDetailByCallId", url.Values{
			"CallId": {q.ProviderRef}, "ProdId": {"11000000300006"},
			"QueryDate": {strconv.FormatInt(day.UnixMilli(), 10)},
		}
	}
	return "QuerySendDetails", url.Values{
		"PhoneNumber": {strings.TrimPrefix(q.Destination, "+86")}, "BizId": {q.ProviderRef},
		"SendDate": {day.Format("20060102")}, "PageSize": {"50"}, "CurrentPage": {"1"},
	}
}

func chinaZone() *time.Location {
	return time.FixedZone("UTC+08", 8*3600)
}

// 以发送日为准。允许厂商时钟和网关接收跨越午夜，另检查相邻的候选日。
func occurrenceDays(sent time.Time) []time.Time {
	t := sent.In(chinaZone())
	start := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location())
	out := []time.Time{start}
	switch {
	case t.Before(start.Add(5 * time.Minute)):
		out = append(out, start.Add(-24*time.Hour))
	case !t.Before(start.Add(24*time.Hour - 5*time.Minute)):
		out = append(out, start.Add(24*time.Hour))
	}
	return out
}

func (a *Adapter) aliyun(ctx context.Context, op *attempt) biz.Observation {
	if op.Operation == biz.Send {
		action, params, err := aliyunSend(op.Material)
		if err != nil {
			return problem(biz.NotSent, "INVALID_MATERIAL")
		}
		return a.aliCall(ctx, op, action, params)
	}
	for _, day := range occurrenceDays(op.Lookup.StartedAt) {
		action, params := aliyunQuery(op.Material, day)
		out := a.aliCall(ctx, op, action, params)
		if out.Evidence.Reason != "NOT_FOUND" {
			return out
		}
	}
	return problem(biz.Pending, "NOT_FOUND")
}

func (a *Adapter) aliCall(ctx context.Context, op *attempt, action string, params url.Values) biz.Observation {
	request := aliyunRequest(op.Material, action, params, a.clk.Now(), uuid.NewV4().String())
	var r aliReply
	if o, ok := a.postJSON(ctx, op, request, &r); !ok {
		return o
	}
	if r.Code != "OK" {
		return aliError(op, r.Code)
	}
	if op.Operation == biz.Query {
		if op.Channel == biz.AliVoice {
			return checkVoice(op, r.Data)
		}
		return checkSMS(op, r.Details.Items)
	}
	if op.Channel == biz.AliVoice && reference(r.CallID) {
		return success(biz.Accepted, "VOICE_ACCEPTED", r.CallID)
	}
	if op.Channel == biz.AliSMS && reference(r.BizID) {
		return success(biz.Accepted, "SMS_ACCEPTED", r.BizID)
	}
	return unconfirmed(op)
}

func aliError(op *attempt, code string) biz.Observation {
	switch code {
	case "isv.BUSINESS_LIMIT_CONTROL", "Throttling", "Throttling.User", "Throttling.Api":
		return problem(biz.Rejected, "RATE_LIMIT")
	case "SignatureDoesNotMatch", "InvalidAccessKeyId.NotFound", "Forbidden.RAM":
		return problem(biz.Rejected, "IDENTITY")
	case "isv.MOBILE_NUMBER_ILLEGAL", "isv.SMS_TEMPLATE_ILLEGAL", "isv.SMS_SIGNATURE_ILLEGAL",
		"isv.TEMPLATE_MISSING_PARAMETERS", "InvalidParameter", "InvalidParameterValue":
		return problem(biz.Rejected, "REQUEST")
	default:
		return unconfirmed(op)
	}
}

func checkSMS(op *attempt, items []aliSMSReport) biz.Observation {
	if len(items) == 0 {
		return problem(biz.Pending, "NOT_FOUND")
	}
	q := op.Lookup
	r := items[0]
	if len(items) != 1 || r.Tracking != tracking(q.AttemptID) || r.Template != q.TemplateID ||
		r.Phone != strings.TrimPrefix(q.Destination, "+86") {
		return unconfirmed(op)
	}
	var o biz.Observation
	switch {
	case r.Status == 3 && r.Reason == "DELIVERED":
		o = success(biz.Delivered, "SMS_REPORT", q.ProviderRef)
	case r.Status == 2 && r.Reason != "DELIVERED":
		o = success(biz.Failed, "SMS_REPORT", q.ProviderRef)
	case r.Status == 1:
		return problem(biz.Pending, "WAITING")
	default:
		return unconfirmed(op)
	}
	if r.ReceiveDate != "" {
		at, err := time.ParseInLocation(time.DateTime, r.ReceiveDate, chinaZone())
		if err != nil {
			return unconfirmed(op)
		}
		o.Evidence.ProviderTime = at.UTC()
	}
	return o
}

func checkVoice(op *attempt, raw jsontext.Value) biz.Observation {
	if len(raw) == 0 || string(raw) == "null" || string(raw) == `""` {
		return problem(biz.Pending, "NOT_FOUND")
	}
	if raw[0] == '"' {
		var data string
		if json.Unmarshal(raw, &data) != nil {
			return unconfirmed(op)
		}
		raw = jsontext.Value(data)
	}
	var r voiceReport
	if !shallowJSON(raw) || json.Unmarshal(raw, &r) != nil || !r.matches(op.Lookup) {
		return unconfirmed(op)
	}
	switch string(r.State) {
	case "200000", `"200000"`:
		if r.Duration > 0 {
			return success(biz.Delivered, "VOICE_PLAYED", op.Lookup.ProviderRef)
		}
	case "200001", `"200001"`, "200003", `"200003"`:
		return success(biz.Failed, "VOICE_REPORT", op.Lookup.ProviderRef)
	}
	return unconfirmed(op)
}

func (r voiceReport) matches(q biz.QueryKey) bool {
	if r.Callee != strings.TrimPrefix(q.Destination, "+86") || r.CallID != "" && r.CallID != q.ProviderRef {
		return false
	}
	raw := r.StartDate
	if raw == "" {
		raw = r.Created
	}
	at, err := time.ParseInLocation(time.DateTime, raw, chinaZone())
	return err == nil && at.Sub(q.StartedAt).Abs() <= 5*time.Minute
}
