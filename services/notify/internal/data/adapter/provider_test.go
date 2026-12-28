package adapter

import (
	"encoding/json/v2"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// 固定时刻、短期测试凭据和独立实现生成的向量，同时覆盖查询编码、作用域与两种机器人签名。
func TestSigningVectors(t *testing.T) {
	t.Parallel()
	ali := aliyunRequest(makeMaterial(biz.AliSMS, biz.Send), "SendSms", url.Values{"Key": {"cold room"}}, sampleTime(), "nonce-1")
	require.Contains(t, ali.URL, "Key=cold%20room")
	require.True(t, strings.HasSuffix(ali.Header.Get("Authorization"), "7fe72a2ab7b318bcb7ad32fce941594fbcece3ec20fec5329d9a0bf068fcdaf8"))
	tc, err := tencentRequest(makeMaterial(biz.TencentSMS, biz.Send), "SendSms", map[string]string{"Key": "cold room"}, sampleTime())
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(tc.Header.Get("Authorization"), "e7c77cc8936c78e325e8efcd9c06b7395f0fd730cf4b1330b4029f3acbce763e"))
	ding, err := robotRequest(makeMaterial(biz.DingTalk, biz.Send), sampleTime())
	require.NoError(t, err)
	u, err := url.Parse(ding.URL)
	require.NoError(t, err)
	require.Equal(t, "AoHSWLuQrwEIncfaJYtjusPdJoAJ6yyf23wwSqWMR4s=", u.Query().Get("sign"))
	fs, err := robotRequest(makeMaterial(biz.Feishu, biz.Send), sampleTime())
	require.NoError(t, err)
	require.Equal(t, "2DXNLdSvo3KT7YyR1YNOp0iqLhnehYS7Gpqo7ddGRX4=", decodeBody(t, fs.Body)["sign"])
}

func TestAliyunSend(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		c        biz.Channel
		response string
		want     biz.Result
	}{
		{biz.AliSMS, `{"Code":"OK","BizId":"7654"}`, biz.Accepted},
		{biz.AliVoice, `{"Code":"OK","CallId":"234^test"}`, biz.Accepted},
		{biz.AliSMS, `{"Code":"OK","CallId":"234^test"}`, biz.Unknown},
		{biz.AliSMS, `{"Code":"OK","BizId":"   "}`, biz.Unknown},
		{biz.AliVoice, `{"Code":"OK"}`, biz.Unknown},
		{biz.AliVoice, `{"Code":"InvalidParameter"}`, biz.Rejected},
		{biz.AliSMS, `{"Code":"isv.BUSINESS_LIMIT_CONTROL"}`, biz.Rejected},
		{biz.AliSMS, `{"Code":"SignatureDoesNotMatch"}`, biz.Rejected},
		{biz.AliSMS, `{"Code":"InternalError"}`, biz.Unknown},
	} {
		m := makeMaterial(tc.c, biz.Send)
		out, calls := dispatchReply(t, m, response(tc.response))
		require.Equal(t, tc.want, out.Result)
		require.Len(t, calls, 1)
		u, err := url.Parse(calls[0].URL)
		require.NoError(t, err)
		require.Equal(t, m.Host, u.Hostname())
		q := u.Query()
		require.Equal(t, tracking(m.AttemptID), q.Get("OutId"))
		require.Len(t, q.Get("OutId"), 15)
		require.Equal(t, "2017-05-25", calls[0].Header.Get("X-Acs-Version"))
		if tc.c == biz.AliSMS {
			require.Equal(t, "SendSms", calls[0].Header.Get("X-Acs-Action"))
			require.Equal(t, "13900000000", q.Get("PhoneNumbers"))
			require.JSONEq(t, `{"alarm":"cold room","count":"3"}`, q.Get("TemplateParam"))
			require.Equal(t, "星", q.Get("SignName"))
		} else {
			require.Equal(t, "SingleCallByTts", calls[0].Header.Get("X-Acs-Action"))
			require.Equal(t, "1", q.Get("PlayTimes"))
			require.Equal(t, "10000", q.Get("CalledShowNumber"))
			require.Equal(t, "13900000000", q.Get("CalledNumber"))
			require.JSONEq(t, `{"alarm":"cold room","count":"3"}`, q.Get("TtsParam"))
		}
	}
}

func TestAliyunSMSQuery(t *testing.T) {
	t.Parallel()
	m := makeMaterial(biz.AliSMS, biz.Query)
	for _, tc := range []struct {
		status                        int
		reason, phone, tmpl, tracking string
		want                          biz.Result
	}{
		{3, "DELIVERED", "13900000000", "1234", tracking(m.Lookup.AttemptID), biz.Delivered},
		{2, "UNDELIVERABLE", "13900000000", "1234", tracking(m.Lookup.AttemptID), biz.Failed},
		{1, "PENDING", "13900000000", "1234", tracking(m.Lookup.AttemptID), biz.Pending},
		{3, "UNKNOWN", "13900000000", "1234", tracking(m.Lookup.AttemptID), biz.Pending},
		{2, "DELIVERED", "13900000000", "1234", tracking(m.Lookup.AttemptID), biz.Pending},
		{3, "DELIVERED", "13900000001", "1234", tracking(m.Lookup.AttemptID), biz.Pending},
		{3, "DELIVERED", "13900000000", "1235", tracking(m.Lookup.AttemptID), biz.Pending},
		{3, "DELIVERED", "13900000000", "1234", "different", biz.Pending},
	} {
		raw := fmt.Sprintf(`{"Code":"OK","SmsSendDetailDTOs":{"SmsSendDetailDTO":[{"ErrCode":%q,"OutId":%q,"TemplateCode":%q,"SendStatus":%d,"PhoneNum":%q,"ReceiveDate":"2026-12-27 09:05:33"}]}}`,
			tc.reason, tc.tracking, tc.tmpl, tc.status, tc.phone)
		out, calls := dispatchReply(t, m, response(raw))
		require.Equal(t, tc.want, out.Result)
		require.Len(t, calls, 1)
		u, err := url.Parse(calls[0].URL)
		require.NoError(t, err)
		require.Equal(t, "QuerySendDetails", calls[0].Header.Get("X-Acs-Action"))
		require.Equal(t, m.Lookup.ProviderRef, u.Query().Get("BizId"))
		require.Equal(t, "20261227", u.Query().Get("SendDate"))
		require.Empty(t, u.Query().Get("TemplateParam"))
		if out.Result == biz.Delivered {
			require.Equal(t, m.Lookup.ProviderRef, out.Evidence.ProviderRef)
			require.Equal(t, m.Lookup.StartedAt.Add(30*time.Second), out.Evidence.ProviderTime)
		}
	}
}

func TestAliyunVoiceQuery(t *testing.T) {
	t.Parallel()
	m := makeMaterial(biz.AliVoice, biz.Query)
	for _, tc := range []struct {
		state      string
		duration   int
		callee, at string
		want       biz.Result
	}{
		{"200000", 10, "13900000000", "2026-12-27 09:05:05", biz.Delivered},
		{`"200000"`, 20, "13900000000", "2026-12-27 09:05:05", biz.Delivered},
		{"200001", 1, "13900000000", "2026-12-27 09:05:05", biz.Failed},
		{"200003", 0, "13900000000", "2026-12-27 09:05:05", biz.Failed},
		{"200000", 0, "13900000000", "2026-12-27 09:05:05", biz.Pending},
		{"200000", 11, "13900000001", "2026-12-27 09:05:05", biz.Pending},
		{"200000", 11, "13900000000", "2026-12-27 15:05:05", biz.Pending},
	} {
		data := fmt.Sprintf(`{"state":%s,"duration":%d,"callee":%q,"gmtCreate":%q}`, tc.state, tc.duration, tc.callee, tc.at)
		for _, form := range []string{data, strconv.Quote(data)} {
			reply := response(`{"Code":"OK","Data":` + form + `}`)
			o, calls := dispatchReply(t, m, reply)
			require.Equal(t, tc.want, o.Result, data)
			require.Len(t, calls, 1)
			u, err := url.Parse(calls[0].URL)
			require.NoError(t, err)
			require.Equal(t, "QueryCallDetailByCallId", calls[0].Header.Get("X-Acs-Action"))
			require.Equal(t, "11000000300006", u.Query().Get("ProdId"))
			require.Equal(t, m.Lookup.ProviderRef, u.Query().Get("CallId"))
			require.NotEmpty(t, u.Query().Get("QueryDate"))
		}
	}
	for _, delta := range []int{-1, 1} {
		m.Lookup.StartedAt = time.Date(2026, 12, 27, 0, 0, delta, 0, chinaZone())
		out, calls := dispatchReply(t, m, response(`{"Code":"OK","Data":null}`), response(`{"Code":"OK","Data":""}`))
		require.Equal(t, biz.Pending, out.Result)
		require.Len(t, calls, 2)
		require.NotEqual(t, calls[0].URL, calls[1].URL)
	}
}

func TestTencentSend(t *testing.T) {
	t.Parallel()
	m := makeMaterial(biz.TencentSMS, biz.Send)
	for _, tc := range []struct {
		body string
		want biz.Result
	}{
		{`{"SendStatusSet":[{"Code":"Ok","SerialNo":"5000:123","PhoneNumber":"+8613900000000"}]}`, biz.Accepted},
		{`{"SendStatusSet":[{"Code":"OK","SerialNo":"5000:123","PhoneNumber":"+8613900000000"}]}`, biz.Unknown},
		{`{"SendStatusSet":[{"Code":"Ok","PhoneNumber":"+8613900000000"}]}`, biz.Unknown},
		{`{"SendStatusSet":[{"Code":"Ok","SerialNo":"5000:123","PhoneNumber":"+8613900000001"}]}`, biz.Unknown},
		{`{"SendStatusSet":[{},{}]}`, biz.Unknown},
		{`{"Error":{"Code":"AuthFailure.SignatureFailure"}}`, biz.Rejected},
		{`{"Error":{"Code":"InvalidParameterValue.TemplateId"}}`, biz.Rejected},
		{`{"Error":{"Code":"RequestLimitExceeded"}}`, biz.Rejected},
	} {
		out, calls := dispatchReply(t, m, response(`{"Response":`+tc.body+`}`))
		require.Equal(t, tc.want, out.Result)
		require.Len(t, calls, 1)
		require.Equal(t, "ap-guangzhou", calls[0].Header.Get("X-TC-Region"))
		require.Equal(t, "2021-01-11", calls[0].Header.Get("X-TC-Version"))
		body := decodeBody(t, calls[0].Body)
		require.Equal(t, []any{"cold room", "3"}, body["TemplateParamSet"])
		require.Equal(t, []any{m.Content.Destination}, body["PhoneNumberSet"])
		require.Equal(t, "1234", body["TemplateId"])
	}
}

func TestTencentQuery(t *testing.T) {
	t.Parallel()
	m := makeMaterial(biz.TencentSMS, biz.Query)
	report := func(items ...tencentReceipt) *egress.Response {
		p, err := json.Marshal(items)
		require.NoError(t, err)
		return response(`{"Response":{"PullSmsSendStatusSet":` + string(p) + `}}`)
	}
	item := tencentReceipt{PhoneNumber: m.Lookup.Destination, SerialNo: m.Lookup.ProviderRef, ReportStatus: "SUCCESS", UserReceiveTime: m.Lookup.StartedAt.Add(time.Minute).Unix()}
	failed, other, mismatch := item, item, item
	failed.ReportStatus = "FAIL"
	other.SerialNo = "wrong"
	mismatch.PhoneNumber = "+8613900000001"
	full := report(make([]tencentReceipt, 100)...)
	for _, tc := range []struct {
		want      biz.Result
		responses []*egress.Response
	}{
		{biz.Delivered, []*egress.Response{report(other, item)}},
		{biz.Failed, []*egress.Response{report(failed)}},
		{biz.Pending, []*egress.Response{report(other)}},
		{biz.Pending, []*egress.Response{report(mismatch)}},
		{biz.Pending, []*egress.Response{report(item, failed)}},
		{biz.Delivered, []*egress.Response{full, report(), report(item)}},
		{biz.Pending, []*egress.Response{full, full, full, full, full}},
	} {
		out, calls := dispatchReply(t, m, tc.responses...)
		require.Equal(t, tc.want, out.Result)
		require.Len(t, calls, len(tc.responses))
		for _, r := range calls {
			require.Equal(t, "PullSmsSendStatusByPhoneNumber", r.Header.Get("X-TC-Action"))
			body := decodeBody(t, r.Body)
			require.Equal(t, float64(100), body["Limit"])
			require.Equal(t, float64(0), body["Offset"])
			require.Equal(t, m.Lookup.Destination, body["PhoneNumber"])
			require.NotContains(t, body, "TemplateParamSet")
		}
	}
}
