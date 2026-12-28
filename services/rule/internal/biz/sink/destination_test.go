package sink

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/json/v2"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func sample(protocol string) Destination {
	d := Destination{
		Protocol: protocol, Host: "receiver.example.org", Port: PortFor(protocol), VerificationID: "release",
		Path: "/v1/data", Topic: "cold", VHost: "/", Exchange: "events", RoutingKey: "device.temp",
		Stream: "LOG", Subject: "evt.report", Prefix: "freezer", Database: "archive", Table: "cold",
		Index: "alerts", Org: "operations", Bucket: "records", Measurement: "temperature", Region: "test-1",
		ProbeKey: "freezer/probe", SchemaRevision: 8,
		Projection: []Projection{{SourcePath: "sensors.temp", OutputName: "temperature", ScalarType: "DOUBLE"}},
	}
	if protocol == S3 {
		d.DedupMode = Conditional
		d.DedupRetention = EvidenceWindow
	}
	d.Normalize()
	return d
}

func routeFor(d Destination) Route {
	return Route{Group: "north", Revision: 4, PolicyRevision: 9, Endpoints: []Endpoint{{
		Host: d.Host, Protocol: d.Protocol, Port: d.Port, Verified: true, VerificationID: d.VerificationID,
		CIDRs: []string{"198.51.100.0/24"}, Resources: []string{d.Resource()},
		DedupMode: d.DedupMode, DedupRetention: d.DedupRetention,
	}}}
}

func credential() Credential {
	c := Credential{SigningKey: make([]byte, 32)}
	_, _ = rand.Read(c.SigningKey)
	return c
}

func TestProtocolAdmission(t *testing.T) {
	for _, test := range []struct {
		protocol, key, scheme string
		port, batch           int
		query                 bool
	}{
		{Webhook, "/v1/data", "", 443, 1, false},
		{Kafka, "cold", "certificate", 9093, 64, false},
		{Rabbit, "/:events:device.temp", "account", 5671, 32, false},
		{MQTT, "cold", "account", 8883, 16, false},
		{NATS, "LOG:evt.report", "account", 4222, 32, false},
		{Redis, "freezer", "account", 6380, 32, true},
		{Postgres, "archive.cold", "account", 5432, 32, true},
		{MySQL, "archive.cold", "account", 3306, 32, true},
		{TDengine, "archive.cold", "account", 443, 1, true},
		{ClickHouse, "archive.cold", "account", 443, 64, false},
		{Elastic, "alerts", "token", 443, 64, true},
		{Influx, "operations/records/temperature", "token", 443, 1, false},
		{S3, "test-1/records/freezer:freezer/probe", "access_key", 443, 1, true},
	} {
		t.Run(test.protocol, func(t *testing.T) {
			d := sample(test.protocol)
			require.Equal(t, test.key, d.Resource())
			require.Equal(t, test.port, d.Port)
			require.Equal(t, test.query, d.Queryable())
			d.BatchSize = test.batch
			r := routeFor(d)
			_, err := r.Match(&d, false)
			require.NoError(t, err)
			c := credential()
			c.Scheme = test.scheme
			if test.scheme != "" {
				c.Login = "sender"
				c.Secret = []byte(base64.RawURLEncoding.EncodeToString(c.SigningKey))
				c.Chain = []byte("public")
			}
			require.True(t, c.ValidFor(d.Protocol))
			require.False(t, c.ValidFor("ftp"))
			key := c.SigningKey
			c.Clear()
			require.Equal(t, make([]byte, 32), key)
			require.False(t, c.ValidFor(d.Protocol))
			d.BatchSize++
			require.ErrorIs(t, d.Validate(), ErrEndpoint)
		})
	}
}

func TestRestrictedTarget(t *testing.T) {
	for _, path := range []string{
		"//outside", "/x?secret", "/x#part", "/a/./secret",
		"/%2e%2e/token", "/x\r\n", "/../x",
	} {
		d := sample(Webhook)
		d.Path = path
		require.ErrorIs(t, d.Validate(), ErrEndpoint)
	}
	for _, subject := range []string{"_INBOX.e", "$JS.API", ">", "ev..data", "ev.*", "ev.>"} {
		d := sample(NATS)
		d.Subject = subject
		require.ErrorIs(t, d.Validate(), ErrEndpoint)
	}
	d := sample(Kafka)
	r := routeFor(d)
	r.Endpoints[0].Verified = false
	_, err := r.Match(&d, true)
	require.NoError(t, err)
	_, err = r.Match(&d, false)
	require.ErrorIs(t, err, ErrUnverified)
	r.Endpoints[0].Verified = true
	d.Brokers = []string{"unlisted.example.org"}
	_, err = r.Match(&d, false)
	require.ErrorIs(t, err, ErrEndpoint)
	second := r.Endpoints[0]
	second.Host = d.Brokers[0]
	r.Endpoints = append(r.Endpoints, second)
	items, err := r.Match(&d, false)
	require.NoError(t, err)
	require.Len(t, items, 2)
	d.Brokers = append(d.Brokers, d.Brokers[0])
	_, err = r.Match(&d, false)
	require.ErrorIs(t, err, ErrEndpoint)
}

func TestDeliveryLimits(t *testing.T) {
	bad := []func(*Destination){
		func(d *Destination) { d.Port = 80 },
		func(d *Destination) { d.RateLimit = 26 },
		func(d *Destination) { d.BatchWait = 11 * time.Millisecond },
		func(d *Destination) { d.RequestTimeout = 6 * time.Second },
		func(d *Destination) { d.Serial = true },
		func(d *Destination) { d.MaxInflight = 9 },
		func(d *Destination) { d.DedupMode = Conditional },
		func(d *Destination) { d.DedupMode = Receiver },
		func(d *Destination) { d.DedupMode = "UNPROVEN" },
		func(d *Destination) { d.SchemaRevision = 0 },
		func(d *Destination) { d.TLSProfile = "insecure" },
	}
	for _, change := range bad {
		d := sample(Webhook)
		change(&d)
		require.ErrorIs(t, d.Validate(), ErrEndpoint)
	}
	d := sample(Webhook)
	d.Serial, d.MaxInflight = true, 0
	d.DedupMode, d.DedupRetention = Receiver, EvidenceWindow
	d.Normalize()
	require.NoError(t, d.Validate())
}

func TestProjectionIsExactAndRestricted(t *testing.T) {
	d := sample(Webhook)
	d.Projection[0].Precision = new(int32(2))
	d.Projection = append(d.Projection,
		Projection{SourcePath: "number", OutputName: "n", ScalarType: "INT64"},
		Projection{SourcePath: "raw", OutputName: "data", ScalarType: "BYTES"},
		Projection{
			SourcePath: "alive", OutputName: "ok", ScalarType: "BOOL",
			MissingPolicy: "DEFAULT", DefaultJSON: "false",
		},
		Projection{SourcePath: "meta", OutputName: "extra", ScalarType: "STRING", MissingPolicy: "OMIT"},
	)
	require.NoError(t, d.Validate())
	raw := []byte(`{"temperature":8.00,"n":9223372036854775807,"data":"YQ==","secret":"must-not-escape"}`)
	first, err := d.Project(raw, Content{MessageID: "fixed"})
	require.NoError(t, err)
	second, err := d.Project(raw, Content{MessageID: "fixed"})
	require.NoError(t, err)
	require.Equal(t, first, second)
	require.Contains(t, string(first), "9223372036854775807")
	require.Contains(t, string(first), `"ok":false`)
	require.NotContains(t, string(first), "secret")
	require.NotContains(t, string(first), "extra")
	var check Content
	require.NoError(t, json.Unmarshal(first, &check))
	require.Len(t, check.Fields, 4)
	_, err = d.Project([]byte(`{"sensors":{"temp":8.00},"n":1,"data":"YQ=="}`), Content{})
	require.ErrorIs(t, err, ErrEndpoint)
	for _, v := range []string{"8.119", "8.1e-3", `"8"`, "[]", "1e400", "null"} {
		_, err = d.Project(bytes.Replace(raw, []byte("8.00"), []byte(v), 1), Content{})
		require.ErrorIs(t, err, ErrEndpoint)
	}
	for _, v := range []string{`1.5`, `true`, `9223372036854775808`} {
		_, err = d.Project(bytes.Replace(raw, []byte("9223372036854775807"), []byte(v), 1), Content{})
		require.ErrorIs(t, err, ErrEndpoint)
	}
	_, err = d.Project(bytes.Replace(raw, []byte("YQ=="), []byte("YQ"), 1), Content{})
	require.ErrorIs(t, err, ErrEndpoint)
}

func TestRejectAmbiguousProjection(t *testing.T) {
	d := sample(Webhook)
	tests := []func(*Projection){
		func(p *Projection) { p.ScalarType = "SQL" },
		func(p *Projection) { p.OutputName = "target_ID" },
		func(p *Projection) { p.SourcePath = "payload.password" },
		func(p *Projection) { p.MissingPolicy = "DEFAULT"; p.DefaultJSON = "true" },
		func(p *Projection) { p.MissingPolicy = "SKIP" },
		func(p *Projection) { p.DefaultJSON = "0" },
		func(p *Projection) { p.Precision = new(int32(-1)) },
		func(p *Projection) { p.SourcePath = "*" },
	}
	for _, change := range tests {
		c := d.Projection[0]
		change(&c)
		require.Error(t, validateProjection([]Projection{c}))
	}
	require.Error(t, validateProjection(nil))
	require.Error(t, validateProjection(append(d.Projection, d.Projection[0])))
	d.Projection[0].ScalarType = "STRING"
	_, err := d.Project([]byte(`{"temperature":"`+strings.Repeat("a", MaxPayload)+`"}`), Content{})
	require.Error(t, err)
}

// FuzzProjection 覆盖重复字段、异常编码、深层路径和不受控内容泄露。
func FuzzProjection(f *testing.F) {
	f.Add([]byte(`{"temperature":10,"secret":"hidden"}`))
	f.Add([]byte(`{"temperature":10,"temperature":false}`))
	f.Add([]byte(`{"sensors":"bad"}`))
	d := sample(Webhook)
	f.Fuzz(func(t *testing.T, v []byte) {
		b, err := d.Project(v, Content{})
		if err != nil {
			return
		}
		var c Content
		require.NoError(t, json.Unmarshal(b, &c))
		require.Len(t, c.Fields, 1)
		require.Contains(t, c.Fields, "temperature")
		require.LessOrEqual(t, len(b), MaxPayload)
	})
}

func TestCannotSelfApproveDeduplication(t *testing.T) {
	d := sample(Webhook)
	r := routeFor(d)
	d.DedupMode, d.DedupRetention = Receiver, EvidenceWindow
	_, err := r.Match(&d, false)
	require.ErrorIs(t, err, ErrUnverified)
	r.Endpoints[0].DedupMode = Receiver
	r.Endpoints[0].DedupRetention = EvidenceWindow
	_, err = r.Match(&d, false)
	require.NoError(t, err)
	d.DedupRetention += time.Hour
	_, err = r.Match(&d, false)
	require.ErrorIs(t, err, ErrUnverified)
	d.DedupMode, d.DedupRetention = NoDedup, 0
	_, err = r.Match(&d, false)
	require.NoError(t, err)
}
