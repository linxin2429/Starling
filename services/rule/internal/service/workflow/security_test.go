package workflow

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil"
)

func TestTrustedSecurityOrigins(t *testing.T) {
	tenant, cert := uid(), uid()
	for tc, valid := range testutil.SecurityMatrix() {
		p := &eventv1.SecuritySample{
			Kind: eventv1.SecuritySample_Kind(tc.KindID), Scope: eventv1.SecuritySample_Scope(tc.ScopeID),
			SubjectId: tenant, WindowStart: timestamppb.New(now().Add(-5 * time.Minute)),
			WindowEnd: stamp(), Value: new(int64(90)), Complete: true,
		}
		if tc.Kind == "QUOTA_NEAR_LIMIT" {
			p.Limit = new(int64(100))
		}
		if tc.Source == "pki" {
			p.SubjectId = cert
		}
		m := &eventv1.DomainEvent{
			Source: tc.Source, TenantId: tenant, AggregateId: p.SubjectId,
			Actor: &eventv1.Actor{Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, Id: tc.Source},
		}
		require.Equal(t, valid, trustedSample(m, p), tc)
		if !valid {
			continue
		}
		m.TenantId = uid()
		require.Equal(t, tc.Source == "pki", trustedSample(m, p), tc)
		m.TenantId, m.Actor.Id = tenant, "other"
		require.False(t, trustedSample(m, p), tc)
		m.Actor.Id, m.AggregateId = tc.Source, uid()
		require.False(t, trustedSample(m, p), tc)

		c := &capture{}
		s := &Ingress{Engine: c}
		d := domainEvent(t, tc.Source, "security", "sampled", p.SubjectId, tenant, 0, p)
		require.NoError(t, s.security(t.Context(), d), tc)
		require.Equal(t, tc.Source, c.in.SecuritySource)
		require.Equal(t, tc.Scope, c.in.SecurityScope)
		require.Equal(t, tc.Kind, c.in.Envelope.SecurityKind)
		require.Equal(t, p.SubjectId, c.in.Envelope.ObjectID)
		require.Equal(t, p.GetLimit(), c.in.Envelope.Limit)
		d.Header.Set(mq.HeaderSource, "other")
		require.Error(t, s.security(t.Context(), d))
	}
}
