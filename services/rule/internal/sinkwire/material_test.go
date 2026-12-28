package sinkwire

import (
	"crypto/rand"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func TestTypedProtocols(t *testing.T) {
	for _, protocol := range []string{
		biz.Webhook, biz.Rabbit, biz.Kafka, biz.MQTT, biz.NATS, biz.Redis, biz.Postgres,
		biz.MySQL, biz.TDengine, biz.ClickHouse, biz.Influx, biz.Elastic, biz.S3,
	} {
		d := biz.Destination{
			Protocol: protocol, Host: "endpoint.example.org", Port: biz.PortFor(protocol), VerificationID: "approval",
			Serial: true, Path: "/log", Topic: "reports", VHost: "/", Exchange: "events", RoutingKey: "cooler.events",
			Stream: "LOGS", Subject: "device.events", Prefix: "vault", Database: "archive", Table: "events",
			Index: "events", Org: "ops", Bucket: "records", Measurement: "temp", Region: "test-1",
			ProbeKey: "vault/probe", SchemaRevision: 1, Brokers: []string{"broker.example.org"},
			Projection: []biz.Projection{{
				SourcePath: "reading", OutputName: "temperature", ScalarType: "DOUBLE",
				MissingPolicy: "OMIT", Precision: new(int32(1)),
			}},
		}
		d.Normalize()
		got := Destination(ToDestination(&d))
		require.Equal(t, d.Protocol, got.Protocol)
		require.Equal(t, d.Resource(), got.Resource())
		require.Equal(t, d.RequestTimeout, got.RequestTimeout)
		require.Equal(t, d.Projection, got.Projection)
		require.True(t, got.Serial)
		if protocol == biz.Kafka {
			require.Equal(t, d.Brokers, got.Brokers)
		}
	}
	require.Nil(t, ToDestination(nil))
	require.Nil(t, Destination(nil))
	require.Nil(t, Destination(&v1.SinkDestination{DeliveryOrder: 99}))
	require.Nil(t, Destination(&v1.SinkDestination{Projection: []*v1.SinkProjection{nil}}))
	require.Zero(t, bound(-1))
	require.Zero(t, bound(99999))
	require.Empty(t, optional("STATE_UNSPECIFIED", "STATE_"))
}

func TestSeparateCredentialCopies(t *testing.T) {
	for _, scheme := range []string{"account", "token", "access_key", "certificate", ""} {
		c := biz.Credential{Scheme: scheme, SigningKey: []byte(rand.Text() + rand.Text())}
		switch scheme {
		case "account", "access_key":
			c.Login, c.Secret = "sender", []byte(rand.Text())
		case "token":
			c.Secret = []byte(rand.Text())
		case "certificate":
			c.Chain, c.Secret = []byte("public"), []byte(rand.Text())
		}
		v := toCredential(&c)
		got := Credential(v)
		require.Equal(t, c, *got)
		got.Clear()
		require.Equal(t, c.SigningKey, v.GetSigningKey())
		c.Clear()
		require.NotEqual(t, make([]byte, len(v.GetSigningKey())), v.GetSigningKey())
	}
	require.Nil(t, Credential(nil))
}

func TestOneTimeMaterial(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	for _, purpose := range []string{biz.ProbeOnly, biz.Send, biz.Query} {
		d := biz.Destination{Protocol: biz.Kafka, Host: "broker.example.org", Topic: "reports", Port: 9093}
		d.Normalize()
		m := &biz.Material{
			TenantID: idgen.NewString(), TargetID: idgen.NewString(), ActionID: idgen.NewString(), Purpose: purpose,
			Config: d, Revision: 1, Policy: 2, PermitUntil: now.Add(time.Second), Deadline: now.Add(time.Minute),
			Authorization: sha256.Sum256([]byte("proof")), CredentialVersion: 4,
			Credential: biz.Credential{Scheme: "account", Login: "sender", Secret: []byte(rand.Text())},
		}
		if purpose != biz.ProbeOnly {
			m.EventTime, m.WriteTime = now, now
			m.Digest = sha256.Sum256([]byte("data"))
			m.Size = 4
		}
		if purpose == biz.Send {
			m.PartitionKey = sha256.Sum256([]byte("key"))
			m.Payload = []byte("data")
		}
		v := Response(m)
		require.Nil(t, v.GetCredential())
		require.NotNil(t, v.GetTransportIdentity())
		got, err := Material(m.TenantID, v)
		require.NoError(t, err)
		require.Equal(t, m, got)
		m.Clear()
		require.NotEmpty(t, got.Credential.Secret)
		if purpose == biz.Send {
			v.PartitionKey = nil
			_, err = Material(got.TenantID, v)
			require.ErrorIs(t, err, biz.ErrDenied)
		} else {
			require.Empty(t, v.GetPartitionKey())
			require.Empty(t, v.GetPayload())
		}
		got.Clear()
	}
	_, err := Material("tenant", nil)
	require.ErrorIs(t, err, biz.ErrDenied)
}

func TestTransportCannotObtainSigningSecret(t *testing.T) {
	for _, test := range []struct{ protocol, scheme string }{
		{biz.Redis, "account"}, {biz.Kafka, "certificate"}, {biz.S3, "access_key"},
	} {
		t.Run(test.protocol, func(t *testing.T) {
			key := []byte(rand.Text() + rand.Text())
			c := biz.Credential{Scheme: test.scheme, SigningKey: key, Login: "sink", Secret: []byte(rand.Text())}
			if test.scheme == "certificate" {
				c.Login = ""
				c.Chain = []byte("test")
			}
			d := biz.Destination{Protocol: test.protocol, Host: "target.example.org"}
			require.False(t, c.TransportFor(&d))
			r := Response(&biz.Material{Purpose: biz.ProbeOnly, Config: d, Credential: c})
			require.Nil(t, r.GetCredential())
			got := identity(&d, r)
			require.NotNil(t, got)
			require.Empty(t, got.SigningKey)
			require.True(t, got.TransportFor(&d))
			require.Equal(t, c.Secret, got.Secret)
			got.Clear()
			require.NotEmpty(t, c.Secret)
			r.Credential = toCredential(&c)
			require.Nil(t, identity(&d, r))
			require.Nil(t, identity(&biz.Destination{Protocol: biz.Webhook}, r))
			r.TransportIdentity = nil
			require.NotNil(t, identity(&biz.Destination{Protocol: biz.Webhook}, r))
		})
	}
	require.Nil(t, identity(&biz.Destination{Protocol: biz.S3}, &v1.AuthorizeSinkAttemptResponse{}))
}
