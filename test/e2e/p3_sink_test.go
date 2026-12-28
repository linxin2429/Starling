//go:build e2e

package e2e

import (
	"net/http"
	"testing"
	"uuid"

	"github.com/stretchr/testify/require"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// TestP3SinkPolicy 使用已分配投递分组的本地租户。验证草稿即拒绝未批准的端点，不提交凭据或发起试连。
func TestP3SinkPolicy(t *testing.T) {
	p := newGateway(t).p3Subscriber(t)
	list := func() int32 {
		var page rulev1.ListRuleSinksResponse
		p.call(t, http.MethodGet, "/api/v1/ruleSinks", nil).decodePrivate(t, &page)
		return page.GetTotalSize()
	}
	before := list()
	p.p3Hidden(t, "ruleSinks/"+idgen.NewString(), errorx.ReasonNotFound)
	for _, host := range []string{"unapproved.invalid", "127.0.0.1", "*.invalid"} {
		draft := &rulev1.RuleSink{
			DisplayName: "验收拒绝未审批目标 " + uuid.NewV4().String()[:8],
			Destination: &rulev1.SinkDestination{
				Host: host, Port: 443, SchemaRevision: 1,
				Protocol: &rulev1.SinkDestination_Webhook{Webhook: &rulev1.SinkWebhook{Path: "/safe"}},
				Projection: []*rulev1.SinkProjection{{
					SourcePath: "temp", OutputName: "temp", ScalarType: rulev1.SinkProjection_SCALAR_TYPE_DOUBLE,
					Unit: "℃", MissingPolicy: rulev1.SinkProjection_MISSING_POLICY_REJECT,
				}},
			},
		}
		r := p.call(t, http.MethodPost, "/api/v1/ruleSinks", draft)
		require.Equal(t, http.StatusBadRequest, r.status, r.body.Reason)
		require.Equal(t, "RULE_SINK_ENDPOINT_INVALID", r.body.Reason, host)
	}
	require.Equal(t, before, list())
}
