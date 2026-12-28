package dispatch

import (
	"bytes"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func testInstant() time.Time { return time.Date(2026, 12, 27, 11, 24, 36, 0, time.UTC) }

func testJob(c Channel) Job {
	now := testInstant()
	j := Job{
		Ref: Ref{
			TenantID: idgen.New().String(), DispatchID: idgen.New().String(), ObjectID: idgen.New().String(),
			ChannelID: idgen.New().String(), ChannelRevision: 1, PolicyRevision: 2, Channel: c,
			Purpose: "BUSINESS", Operation: Send, MemberCount: 1, ExpiresAt: now.Add(time.Hour),
		},
		DueAt: now,
		Content: Content{
			Title: "测试", Text: "值班响应", Category: "ALARM", Event: "RAISE", Count: 1, Severity: 3, OccurredAt: now,
		},
	}
	switch c {
	case Webhook:
		j.Endpoint = Endpoint{
			URL: "https://api.example.org/notify", QueryURL: "https://api.example.org/receipt",
			SigningKey: bytes.Repeat([]byte{2}, 32), ReceiptKey: bytes.Repeat([]byte{3}, 32),
		}
	case SMTP:
		j.Endpoint = Endpoint{
			Host: "smtp.example.org", Sender: "mail@example.org", Username: "mail", Password: uuid.NewV4().String(),
		}
		j.Content.Destination = "case@example.org"
	case AliSMS, AliVoice, TencentSMS:
		j.Content.Destination = "+8613800000000"
		j.Content.TemplateID = "123"
		j.Content.Parameters = []Parameter{{Name: "count", Value: "1"}}
		j.Content.SMSUnits = 1
		j.Endpoint = Endpoint{AccountID: "unit", AccessKeyID: "unit", AccessKeySecret: uuid.NewV4().String(), SignName: "测试"}
		if c == AliVoice {
			j.Endpoint.SignName = ""
		}
		if c == TencentSMS {
			j.Endpoint = Endpoint{
				SDKAppID: "1001", SecretID: "unit", SecretKey: uuid.NewV4().String(),
				SignName: "测试", Region: "ap-shanghai",
			}
		}
	case DingTalk, Feishu, WeCom:
		j.Endpoint.Token = "token"
		if c != WeCom {
			j.Endpoint.SigningKey = []byte("unit")
		}
	}
	return j
}

func testMaterial(j Job, op Operation) Material {
	m := Material{
		TenantID: j.TenantID, DispatchID: j.DispatchID, AttemptID: idgen.New().String(), TargetKey: make([]byte, 32),
		Channel: j.Channel, Operation: op, PolicyRevision: j.PolicyRevision, CredentialRevision: 1,
		StartBefore: j.DueAt.Add(time.Second), Deadline: j.ExpiresAt,
	}
	q := QueryKey{AttemptID: idgen.New().String(), StartedAt: j.DueAt.Add(-time.Hour)}
	if j.Channel == Webhook {
		q.RequestDigest = strings.Repeat("e", 64)
	} else {
		q.ProviderRef = "provider"
		q.Destination = j.Content.Destination
		q.TemplateID = j.Content.TemplateID
	}
	m.Project(j.Endpoint, j.Content, q)
	return m
}

func TestProtocolProjection(t *testing.T) {
	t.Parallel()
	for _, c := range Channels() {
		t.Run(string(c), func(t *testing.T) {
			j := testJob(c)
			require.NoError(t, j.Check())
			require.True(t, j.Endpoint.SameIdentity(c, j.Endpoint))
			require.False(t, j.Endpoint.SameIdentity(c, Endpoint{}))
			for _, op := range []Operation{Send, Probe, Query} {
				m := testMaterial(j, op)
				if op == Query && !c.DeliveryCapable(j.Endpoint) {
					require.Error(t, m.Check(j.DueAt))
					continue
				}
				require.NoError(t, m.Check(j.DueAt))
				require.Empty(t, m.Endpoint.ReceiptKey)
				if op != Send {
					require.Empty(t, m.Content)
				}
				if op == Probe {
					require.Empty(t, m.Endpoint)
				}
				wire, err := Encode(m)
				require.NoError(t, err)
				var reread Material
				require.NoError(t, Decode(wire, &reread))
				require.NoError(t, reread.Check(j.DueAt))
				require.Error(t, reread.Check(j.DueAt.Add(time.Second)))
				require.True(t, m.Matches(Evidence{TargetKey: reread.TargetKey}))
				require.False(t, m.Matches(Evidence{}))
				reread.Endpoint.ReceiptKey = []byte("unexpected")
				require.Error(t, reread.Check(j.DueAt))
			}
		})
	}
}

func TestEndpointNormalization(t *testing.T) {
	t.Parallel()
	for _, x := range []struct {
		kind      Channel
		raw, want string
	}{
		{SMTP, "Owner+Test@Example.Com", "Owner+Test@example.com"},
		{SMTP, "x@example.org, y@example.org", ""},
		{SMTP, "A <x@example.org>", ""},
		{SMTP, "x\n@a.example.org", ""},
		{SMTP, "x@127.0.0.1", ""},
		{SMTP, "x@invalid.-label.com", ""},
		{SMTP, "用户@example.org", ""},
		{SMTP, "x@例子.测试", ""},
		{AliSMS, "+8613900000000", "+8613900000000"},
		{AliVoice, "13900000000", ""},
		{TencentSMS, "+14155555555", ""},
		{DingTalk, "x@example.org", ""},
	} {
		v, err := NormalizeAddress(x.kind, x.raw)
		require.Equal(t, x.want, v)
		require.Equal(t, x.want == "", err != nil)
	}
	e := testJob(Webhook).Endpoint
	for _, invalidURL := range []string{
		"http://api.example.org/q", "https://user@api.example.org/q", "https://127.0.0.1/x",
		"https://api.example.org:8080/q", "https://api.example.org/q?secret=key", "https://api.example.org/q#frag",
		"https://api.example.org/%20", "https://api.example.org/./x", "https://api.example.org//x",
		"https://other.example.org/q", e.URL,
	} {
		test := e
		test.QueryURL = invalidURL
		require.Error(t, test.Validate(Webhook), invalidURL)
	}
	copyKey := e
	copyKey.ReceiptKey = copyKey.SigningKey
	require.Error(t, copyKey.Validate(Webhook))
	e.QueryURL, e.ReceiptKey = "", nil
	require.NoError(t, e.Validate(Webhook))
	require.False(t, Webhook.DeliveryCapable(e))
	require.Empty(t, e.Identity("INVALID"))
	require.Error(t, e.Validate("INVALID"))
	require.False(t, e.singleProtocol("INVALID"))
}

func TestJobValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind   Channel
		mutate func(*Job)
	}{
		{SMTP, func(j *Job) { j.TenantID = "not-an-id" }},
		{SMTP, func(j *Job) { j.ChannelRevision = 0 }},
		{Webhook, func(j *Job) { j.MemberCount = 51 }},
		{Webhook, func(j *Job) { j.Content.Count = 0 }},
		{Webhook, func(j *Job) { j.Content.Category = "a@b" }},
		{Webhook, func(j *Job) { j.Endpoint.Password = "bad" }},
		{DingTalk, func(j *Job) { j.Content.Destination = "unexpected" }},
		{DingTalk, func(j *Job) { j.Content.Text = "@all" }},
		{Feishu, func(j *Job) { j.Content.Title = "x\nBcc:z" }},
		{WeCom, func(j *Job) { j.Content.Text = strings.Repeat("中", 700) }},
		{AliSMS, func(j *Job) { j.Content.SMSUnits = 0 }},
		{AliSMS, func(j *Job) { j.Content.TemplateID = "bad\nid" }},
		{AliVoice, func(j *Job) { j.Content.Parameters = append(j.Content.Parameters, j.Content.Parameters[0]) }},
		{AliVoice, func(j *Job) { j.Endpoint.SignName = "not-allowed" }},
		{TencentSMS, func(j *Job) { j.Content.Destination = "+86123" }},
		{TencentSMS, func(j *Job) { j.Endpoint.SecretID = "bad\n" }},
		{SMTP, func(j *Job) { j.Purpose = "PROBE"; j.Operation = Probe }},
		{Webhook, func(j *Job) { j.Operation = Query }},
		{Webhook, func(j *Job) { j.Purpose = "VERIFY" }},
		{Webhook, func(j *Job) { j.Purpose = "OTHER" }},
	} {
		j := testJob(tc.kind)
		tc.mutate(&j)
		require.Error(t, j.Check())
	}
	j := testJob(AliSMS)
	j.Purpose = "VERIFY"
	require.NoError(t, j.Check())
	j.Purpose, j.Operation, j.Content = "PROBE", Probe, Content{}
	require.NoError(t, j.Check())
}

func TestMaterialRejection(t *testing.T) {
	t.Parallel()
	j := testJob(AliSMS)
	for _, mutate := range []func(*Material){
		func(m *Material) { m.TenantID = "bad" },
		func(m *Material) { m.TargetKey = nil },
		func(m *Material) { m.Host = "unauthorized.example.org" },
		func(m *Material) { m.Lookup.AttemptID = "bad" },
		func(m *Material) { m.Lookup.Destination = "bad" },
		func(m *Material) { m.Lookup.ProviderRef = "" },
		func(m *Material) { m.Content.Title = "secret" },
		func(m *Material) { m.Endpoint.SignName = "unnecessary" },
		func(m *Material) { m.Operation = Send },
		func(m *Material) { m.Operation = "OTHER" },
	} {
		m := testMaterial(j, Query)
		mutate(&m)
		require.Error(t, m.Check(testInstant()))
	}
	for _, raw := range []string{"", "{}{}", `{"A":1}`, `{"Host":"one","Host":"two"}`} {
		require.Error(t, Decode([]byte(raw), &Material{}))
	}
	_, err := Encode(strings.Repeat("x", 65536))
	require.Error(t, err)
}
