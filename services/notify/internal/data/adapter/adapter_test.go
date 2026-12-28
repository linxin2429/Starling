package adapter

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/linxin2429/Starling/pkg/rollout"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/notify/conf"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func sampleTime() time.Time {
	return time.Date(2026, 12, 27, 2, 5, 3, 0, time.UTC)
}

func makeMaterial(c biz.Channel, operation biz.Operation) biz.Material {
	now := sampleTime()
	m := biz.Material{
		TenantID: idgen.New().String(), AttemptID: idgen.New().String(), DispatchID: idgen.New().String(),
		Operation: operation, Channel: c, PolicyRevision: 1, CredentialRevision: 1, StartBefore: now.Add(time.Second),
		Deadline: now.Add(time.Hour), TargetKey: bytes.Repeat([]byte{4}, 32),
	}
	e := biz.Endpoint{}
	content := biz.Content{
		Title: "冷柜提醒", Text: "等级 2，共 3 件，请登录查看。", Category: "ALARM", Severity: 2,
		Event: "RAISE", Count: 3, OccurredAt: now.Add(-3 * time.Second),
	}
	q := biz.QueryKey{AttemptID: idgen.New().String(), StartedAt: now.Add(-time.Hour), ProviderRef: "provider-123"}
	switch c {
	case biz.AliSMS, biz.TencentSMS, biz.AliVoice:
		content.Destination = "+8613900000000"
		content.Parameters = []biz.Parameter{{Name: "alarm", Value: "cold room"}, {Name: "count", Value: "3"}}
		content.TemplateID = "1234"
		content.SMSUnits = 1
		q.Destination = content.Destination
		q.TemplateID = content.TemplateID
		if c == biz.TencentSMS {
			e = biz.Endpoint{SDKAppID: "14000001", Region: "ap-guangzhou", SecretID: "unit", SecretKey: "test-key", SignName: "星"}
		} else {
			e = biz.Endpoint{AccountID: "unit", AccessKeyID: "unit", AccessKeySecret: "test-key", SignName: "星"}
			if c == biz.AliVoice {
				e.SignName = ""
				e.Caller = "10000"
			}
		}
	case biz.SMTP:
		content.Destination = "x@example.com"
		e = biz.Endpoint{Host: "smtp.example.com", Sender: "sender@example.com", Username: "sender", Password: "test-key"}
	case biz.DingTalk, biz.Feishu, biz.WeCom:
		e.Token = "unit"
		if c != biz.WeCom {
			e.SigningKey = []byte("test-key")
		}
	case biz.Webhook:
		q.ProviderRef = ""
		q.RequestDigest = strings.Repeat("a", 64)
		e = biz.Endpoint{
			URL: "https://api.example.com/v1/send", QueryURL: "https://api.example.com/v1/receipt",
			SigningKey: bytes.Repeat([]byte{2}, 32), ReceiptKey: bytes.Repeat([]byte{3}, 32),
		}
	}
	m.Project(e, content, q)
	return m
}

type fakeWire struct {
	sends               []egress.Request
	responses           []*egress.Response
	openConn            net.Conn
	openErr, errorAfter error
	beforeSend          func()
}

func (f *fakeWire) open(_ context.Context, _ *attempt) (net.Conn, error) {
	return f.openConn, f.openErr
}

func (f *fakeWire) send(_ context.Context, op *attempt, r egress.Request) (*egress.Response, error) {
	if f.beforeSend != nil {
		f.beforeSend()
	}
	if err := op.begin(); err != nil {
		return nil, err
	}
	f.sends = append(f.sends, r)
	if f.errorAfter != nil {
		return nil, f.errorAfter
	}
	if len(f.responses) == 0 {
		return nil, io.EOF
	}
	next := f.responses[0]
	f.responses = f.responses[1:]
	return next, nil
}

func response(raw string) *egress.Response {
	return &egress.Response{StatusCode: 200, Body: []byte(raw), Header: mediaHeader()}
}

func adapterFor(t *testing.T, m biz.Material, w network) *Adapter {
	t.Helper()
	cfg := conf.DefaultEgressConfig()
	cfg.EnabledChannels = []string{string(m.Channel)}
	cfg.Targets = []egress.Target{{Host: m.Host, Port: m.Port, CIDRs: []string{"64.0.0.1"}}}
	a, err := New(cfg, clock.NewFake(sampleTime()), nil, testGate(t))
	require.NoError(t, err)
	t.Cleanup(a.Close)
	if w != nil {
		a.wire = w
	}
	return a
}

func dispatchReply(t *testing.T, m biz.Material, reply ...*egress.Response) (biz.Observation, []egress.Request) {
	t.Helper()
	w := &fakeWire{responses: reply}
	a := adapterFor(t, m, w)
	o := a.Execute(t.Context(), m)
	require.True(t, m.Matches(o.Evidence))
	return o, w.sends
}

func decodeBody(t *testing.T, p []byte) map[string]any {
	t.Helper()
	var v map[string]any
	require.NoError(t, json.Unmarshal(p, &v))
	return v
}

func TestDisabledAndExpired(t *testing.T) {
	t.Parallel()
	cfg := conf.DefaultEgressConfig()
	a, err := New(cfg, clock.NewFake(sampleTime()), nil, testGate(t))
	require.NoError(t, err)
	a.Close()
	m := makeMaterial(biz.Feishu, biz.Send)
	require.Equal(t, "POLICY", a.Execute(t.Context(), m).Evidence.Reason)
	cfg.MaxRedirects = 1
	_, err = New(cfg, clock.NewFake(sampleTime()), nil, testGate(t))
	require.Error(t, err)
	m.StartBefore = sampleTime()
	require.Equal(t, "EXPIRED", a.Execute(t.Context(), m).Evidence.Reason)
	m = makeMaterial(biz.Feishu, biz.Send)
	f := &fakeWire{}
	a = adapterFor(t, m, f)
	m.PolicyRevision++
	require.Equal(t, "POLICY", a.Execute(t.Context(), m).Evidence.Reason)
	m.PolicyRevision--
	f.beforeSend = func() { a.clk.(*clock.Fake).Advance(time.Second) }
	o := a.Execute(t.Context(), m)
	require.Equal(t, biz.NotSent, o.Result)
	require.Empty(t, f.sends)
	require.Zero(t, o.StartedAt)
}

func TestExposureAndTimeout(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err    error
		reason string
	}{
		{egress.ErrBlocked, "POLICY"},
		{egress.ErrNoPermit, "EXPIRED"},
		{context.Canceled, "EXPIRED"},
		{egress.ErrResponseTooLarge, "PROTOCOL"},
		{&tls.CertificateVerificationError{}, "IDENTITY"},
		{x509.HostnameError{}, "IDENTITY"},
		{io.ErrUnexpectedEOF, "TRANSPORT"},
	} {
		require.Equal(t, tc.reason, classify(tc.err))
	}
	m := makeMaterial(biz.Feishu, biz.Send)
	w := &fakeWire{errorAfter: io.EOF}
	a := adapterFor(t, m, w)
	o := a.Execute(t.Context(), m)
	require.Equal(t, biz.Unknown, o.Result)
	require.Equal(t, sampleTime(), o.StartedAt)
	require.Len(t, w.sends, 1)
	op := &attempt{Material: m, clk: a.clk, gate: a.gate}
	require.NoError(t, op.check())
	require.NoError(t, op.begin())
	require.ErrorIs(t, op.begin(), egress.ErrNoPermit)
	a.clk.(*clock.Fake).Advance(time.Second)
	require.ErrorIs(t, op.check(), egress.ErrNoPermit)
	m = makeMaterial(biz.Webhook, biz.Query)
	o, _ = dispatchReply(t, m)
	require.Equal(t, biz.Pending, o.Result)
}

func TestSenderBlocksDisallowedHostBeforeNetwork(t *testing.T) {
	t.Parallel()
	m := makeMaterial(biz.Webhook, biz.Send)
	a := adapterFor(t, m, nil)
	m.Endpoint.URL = "https://other.example.org/message"
	m.Host = "other.example.org"
	o := a.Execute(t.Context(), m)
	require.Equal(t, biz.NotSent, o.Result)
	require.Equal(t, "POLICY", o.Evidence.Reason)
	m.Operation = biz.Probe
	m.Project(m.Endpoint, biz.Content{}, biz.QueryKey{})
	o = a.Execute(t.Context(), m)
	require.Equal(t, biz.NotSent, o.Result)
	require.Equal(t, "POLICY", o.Evidence.Reason)
	op := &attempt{Material: m, clk: a.clk, gate: a.gate}
	op.StartBefore = a.clk.Now()
	_, err := a.wire.open(t.Context(), op)
	require.ErrorIs(t, err, egress.ErrNoPermit)
	_, err = a.wire.send(t.Context(), op, egress.Request{})
	require.ErrorIs(t, err, egress.ErrNoPermit)
}

func TestRobotProtocols(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind   biz.Channel
		body   string
		want   biz.Result
		reason string
	}{
		{biz.DingTalk, `{"errcode":0}`, biz.Accepted, ""},
		{biz.DingTalk, `{"errcode":"0"}`, biz.Accepted, ""},
		{biz.DingTalk, `{"errcode":310000,"errmsg":"keyword not in content"}`, biz.Rejected, "KEYWORD"},
		{biz.DingTalk, `{"errcode":310000,"errmsg":"sign error"}`, biz.Rejected, "IDENTITY"},
		{biz.DingTalk, `{"errcode":130101}`, biz.Rejected, "RATE_LIMIT"},
		{biz.DingTalk, `{"errcode":null}`, biz.Unknown, "PROTOCOL"},
		{biz.Feishu, `{"code":0}`, biz.Accepted, ""},
		{biz.Feishu, `{"code":19021}`, biz.Rejected, "IDENTITY"},
		{biz.Feishu, `{"code":19024}`, biz.Rejected, "KEYWORD"},
		{biz.Feishu, `{"StatusCode":0}`, biz.Unknown, "PROTOCOL"},
		{biz.WeCom, `{"errcode":0}`, biz.Accepted, ""},
		{biz.WeCom, `{"errcode":42}`, biz.Rejected, "REQUEST"},
		{biz.WeCom, `{"errcode":"0"}`, biz.Unknown, "PROTOCOL"},
		{biz.WeCom, `{}`, biz.Unknown, "PROTOCOL"},
		{biz.WeCom, `{"errcode":0,"errcode":1}`, biz.Unknown, "PROTOCOL"},
	} {
		m := makeMaterial(tc.kind, biz.Send)
		o, sent := dispatchReply(t, m, response(tc.body))
		require.Equal(t, tc.want, o.Result, tc.body)
		require.Equal(t, tc.reason, o.Evidence.Reason)
		require.Len(t, sent, 1)
		r := sent[0]
		u, err := url.Parse(r.URL)
		require.NoError(t, err)
		require.Equal(t, m.Host, u.Host)
		require.Equal(t, mediaHeader(), r.Header)
		require.Empty(t, r.Secret)
		require.NotContains(t, string(r.Body), "@all")
		body := decodeBody(t, r.Body)
		switch tc.kind {
		case biz.Feishu:
			require.Equal(t, "/open-apis/bot/v2/hook/unit", u.Path)
			require.Equal(t, strconv.FormatInt(sampleTime().Unix(), 10), body["timestamp"])
			require.NotEmpty(t, body["sign"])
			require.Equal(t, "text", body["msg_type"])
		case biz.WeCom:
			require.Equal(t, "unit", u.Query().Get("key"))
			require.Equal(t, "text", body["msgtype"])
		case biz.DingTalk:
			require.Equal(t, "unit", u.Query().Get("access_token"))
			require.Equal(t, strconv.FormatInt(sampleTime().UnixMilli(), 10), u.Query().Get("timestamp"))
			require.NotEmpty(t, u.Query().Get("sign"))
		default:
			t.Fatal("无效测试分支")
		}
	}
}

func TestHTTPBoundaries(t *testing.T) {
	t.Parallel()
	m := makeMaterial(biz.WeCom, biz.Send)
	for _, tc := range []struct {
		code   int
		result biz.Result
	}{
		{201, biz.Unknown}, {301, biz.Rejected}, {403, biz.Rejected}, {429, biz.Rejected}, {400, biz.Rejected}, {502, biz.Unknown},
	} {
		r := response(`{"errcode":0}`)
		r.StatusCode = tc.code
		r.Header.Set("Retry-After", "5")
		o, calls := dispatchReply(t, m, r)
		require.Len(t, calls, 1)
		require.Equal(t, tc.result, o.Result)
		if tc.code == 429 {
			require.Equal(t, 5, o.Evidence.RetryAfterSeconds)
		}
	}
	r := response(`{"errcode":0}`)
	r.Header.Set("Content-Type", "application/octet-stream")
	o, _ := dispatchReply(t, m, r)
	require.Equal(t, biz.Unknown, o.Result)
	r.Header.Add("Content-Type", "application/json")
	require.False(t, jsonMedia(r.Header))
	r.Header.Set("Content-Type", "application/json; charset=utf-8")
	require.True(t, jsonMedia(r.Header))
	require.Equal(t, 0, retryAfter("", sampleTime()))
	require.Positive(t, retryAfter(sampleTime().Add(time.Minute).Format(http.TimeFormat), sampleTime()))
	require.False(t, shallowJSON([]byte(strings.Repeat("[", 20))))
	m = makeMaterial(biz.Webhook, biz.Query)
	o, _ = dispatchReply(t, m, &egress.Response{StatusCode: 500})
	require.Equal(t, biz.Pending, o.Result)
}

func FuzzProviderReply(f *testing.F) {
	for _, s := range []string{`{"errcode":0}`, `{"Code":"OK"}`, `{"Response":{}}`, `{"Data":{"state":"200000"}}`, `null`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > 65536 {
			return
		}
		op := &attempt{Material: makeMaterial(biz.AliVoice, biz.Query)}
		out := checkVoice(op, []byte(raw))
		require.NotEmpty(t, out.Result)
		var b robotReply
		if json.Unmarshal([]byte(raw), &b) == nil {
			o := robotResult(&attempt{Material: makeMaterial(biz.DingTalk, biz.Send)}, &b)
			if o.Result == biz.Accepted {
				require.Contains(t, []string{"0", `"0"`}, string(b.ErrCode))
			}
		}
	})
}

func testGate(t *testing.T) rollout.Gate {
	t.Helper()
	gate, err := rollout.Config{Internal: "*", External: "*"}.Compile("test")
	require.NoError(t, err)
	return gate
}

func TestOutletRollout(t *testing.T) {
	t.Parallel()
	m := makeMaterial(biz.Webhook, biz.Send)
	other := makeMaterial(biz.Webhook, biz.Send)
	gate, err := rollout.Config{Internal: m.TenantID + "," + other.TenantID, External: m.TenantID}.Compile("prod")
	require.NoError(t, err)
	wire := &fakeWire{responses: []*egress.Response{response("{}")}}
	a := adapterFor(t, m, wire)
	a.gate = gate
	require.True(t, biz.Send.AllowedBy(gate, m.TenantID))
	require.False(t, biz.Send.AllowedBy(gate, other.TenantID))
	require.False(t, biz.Probe.AllowedBy(gate, other.TenantID))
	out := a.Execute(t.Context(), other)
	require.Equal(t, biz.NotSent, out.Result)
	require.Empty(t, wire.sends)
	op := &attempt{Material: other, gate: gate, clk: a.clk}
	require.ErrorIs(t, op.check(), egress.ErrNoPermit)
	require.ErrorIs(t, op.begin(), egress.ErrNoPermit)
	require.Nil(t, op.first.Load())
	require.Equal(t, biz.Accepted, a.Execute(t.Context(), m).Result)
	require.Len(t, wire.sends, 1)
	query := makeMaterial(biz.Webhook, biz.Query)
	a.gate = rollout.Gate{}
	require.Equal(t, biz.Pending, a.Execute(t.Context(), query).Result)
	require.Len(t, wire.sends, 2)
}
