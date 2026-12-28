package conf

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func TestSinkBindings(t *testing.T) {
	a, b := idgen.NewString(), idgen.NewString()
	s := defaultSink()
	routes, err := s.Registry("eval")
	require.NoError(t, err)
	require.Empty(t, routes)
	require.Error(t, s.validate("sink"))
	s.Bindings = "default=" + a + ";blue=" + b
	routes, err = s.Registry("eval")
	require.NoError(t, err)
	require.Equal(t, "default", routes[a].Group)
	require.Equal(t, "blue", routes[b].Group)
	require.Empty(t, routes[a].Endpoints)
	require.Error(t, s.validate("sink"))
	s.Routes = []SinkRoute{
		{Group: "default", Tenants: []string{a}, RouteRevision: 1, PolicyRevision: 2},
		{Group: "blue", Tenants: []string{b}, RouteRevision: 1, PolicyRevision: 2},
	}
	require.NoError(t, s.validate("eval"))
	s.Bindings = "default=" + b + ";blue=" + a
	require.Error(t, s.validate("eval"))
	s.Bindings = "default=" + a
	require.Error(t, s.validate("eval"))
	s.Routes = nil
	s.Tenants = []string{a}
	require.NoError(t, s.validate("sink"))
	s.Bindings = "blue=" + a
	require.Error(t, s.validate("sink"))
	for _, raw := range []string{
		"missing", "=" + a, "default=", "app=" + a, "confirmed=" + a,
		"blue=bad-id", "blue=" + a + ";red=" + a, "blue=" + a + ";blue=" + b,
	} {
		s := defaultSink()
		s.Bindings = raw
		require.Error(t, s.validate("eval"), raw)
	}
}

func TestSinkEndpointProtection(t *testing.T) {
	a, b := idgen.NewString(), idgen.NewString()
	s := defaultSink()
	s.Tenants = []string{a, b}
	s.Slots = 3
	ep := SinkEndpoint{
		Protocol: biz.Webhook, Host: "receiver.example.org", Port: 443, CIDRs: []string{"198.51.100.0/24"},
		Resources: []string{"/cold"},
	}
	s.Endpoints = []SinkEndpoint{ep}
	routes, err := s.Registry("sink")
	require.NoError(t, err)
	require.Equal(t, 3, routes[a].Slots+routes[b].Slots)
	require.False(t, routes[a].Endpoints[0].Verified)
	ep.Verified = true
	_, err = ep.endpoint(nil)
	require.Error(t, err)
	ep.VerificationID = "release"
	_, err = ep.endpoint(nil)
	require.NoError(t, err)
	s.Endpoints = []SinkEndpoint{ep, ep}
	require.Error(t, s.validate("sink"))
	s.Endpoints = nil
	s.Slots = 1
	require.Error(t, s.validate("sink"))
	s.Slots = 257
	require.Error(t, s.validate("sink"))
	s.Routes = []SinkRoute{s.SinkRoute}
	require.Error(t, s.validate("eval"))
	require.Error(t, s.validate("sink"))
	ep.Host = "127.0.0.1"
	_, err = ep.endpoint(nil)
	require.Error(t, err)
	ep.Port = 80
	_, err = ep.endpoint(nil)
	require.Error(t, err)
}

func TestSinkApprovedRecovery(t *testing.T) {
	s := defaultSink()
	tenant := idgen.NewString()
	s.Tenants = []string{tenant}
	approval := biz.Repair{
		ApprovalID: idgen.NewString(), Inspector: idgen.NewString(), Approver: idgen.NewString(),
		Tenant: tenant, ActionID: idgen.NewString(), Stream: "SINK_default", StreamCreatedNS: 123,
		PublishSeq: 1234, RouteRevision: 1, PolicyRevision: 1,
		WireDigest: strings.Repeat("1", 64), PGDigest: strings.Repeat("2", 64),
		DLQDigest: strings.Repeat("3", 64), MissingDigest: strings.Repeat("4", 64),
		CheckedAtMS: 1, ApprovedAtMS: 2, ExpiresAtMS: 300,
	}
	s.Repairs = []biz.Repair{approval}
	require.Error(t, s.validate("sink"))
	require.NoError(t, s.validate("eval"))
	s.Repairs = append(s.Repairs, approval)
	require.Error(t, s.validate("eval"))
	s.Repairs = make([]biz.Repair, 65)
	require.Error(t, s.validate("eval"))
	e := SinkEndpoint{
		Protocol: biz.S3, Host: "archive.example.org", Port: 443, VerificationID: "review",
		CIDRs: []string{"198.51.100.0/24"}, Resources: []string{"test-1/archive/one:one/probe"}, Verified: true,
	}
	_, err := e.endpoint(nil)
	require.Error(t, err)
	e.DedupMode, e.DedupRetention = biz.Conditional, biz.EvidenceWindow
	_, err = e.endpoint(nil)
	require.NoError(t, err)
	e.DedupRetention--
	_, err = e.endpoint(nil)
	require.Error(t, err)
}
