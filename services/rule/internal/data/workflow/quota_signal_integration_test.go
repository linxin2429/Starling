//go:build integration

package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/testutil"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	ingress "github.com/linxin2429/Starling/services/rule/internal/service/workflow"
)

func quotaSample(t *testing.T, x *rig, scope eventv1.SecuritySample_Scope, end time.Time, value int64) *mq.Delivery {
	t.Helper()
	tenant, err := idgen.Parse(x.tenant)
	require.NoError(t, err)
	at := timestamppb.New(end)
	body, err := anypb.New(&eventv1.SecuritySample{
		Kind: eventv1.SecuritySample_KIND_QUOTA_NEAR_LIMIT, Scope: scope, SubjectId: x.tenant,
		WindowStart: timestamppb.New(end.Add(-5 * time.Minute)), WindowEnd: at,
		Value: new(value), Limit: new(int64(100)), Complete: true,
	})
	require.NoError(t, err)
	mid := idgen.New()
	msg, err := mq.NewBuilder("data", x.clk, idgen.V7{}).Build(t.Context(), &mq.Event{
		Subject: mq.DomainSubject("data", "security", "sampled"), Type: mq.CETypeDataSecuritySampled,
		ID: mid, Time: end, Tenant: tenant,
		Payload: &eventv1.DomainEvent{
			Id: mid.String(), Type: "data.security.sampled", Source: "data", TenantId: x.tenant,
			AggregateType: "security", AggregateId: x.tenant, OccurTime: at, Payload: body,
			Actor: &eventv1.Actor{Id: "data", Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE},
		},
	})
	require.NoError(t, err)
	return &mq.Delivery{Message: mq.Message{Subject: msg.Subject, Header: msg.Header, Data: msg.Data}}
}

// QT-8 才接入采样器。这里用两个独立策略分别验证顺序、反序投递，核对真实持久信号。
func quotaSignalFlow(t *testing.T, x *rig) {
	d := monitor()
	d.Trigger, d.Reads = re.Trigger{Kind: re.Security, SecurityKind: "QUOTA_NEAR_LIMIT"}, nil
	d.Nodes[0].Window = &re.Window{Kind: re.SecurityWindow, OnEnter: "hot", OnExit: "cool"}
	x.compile(t, d)
	for _, tc := range testutil.SecurityOrigins() {
		if tc.Source != "data" {
			continue
		}
		t.Run(tc.Scope, func(t *testing.T) {
			for _, reverse := range []bool{false, true} {
				y := newRig(t, x.db, x.clk)
				y.cat.b.Plan, y.cat.b.Definition, y.cat.b.Parameters = x.cat.b.Plan, d, x.cat.b.Parameters
				y.cat.b.PolicyID, y.cat.b.PolicyRevision = uid(), 1
				y.cat.b.Grant.Permissions = []string{"alarm:policy:manage", "rule:rule:publish"}
				checkQuotaDelivery(t, y, tc, reverse)
			}
		})
	}
}

func checkQuotaDelivery(t *testing.T, x *rig, tc testutil.SecurityOrigin, reverse bool) {
	t.Helper()
	spec := (&ingress.Ingress{Engine: x.engine}).Specs()[3]
	require.Equal(t, "rule-security", spec.Durable)
	end := x.db.now().Truncate(5 * time.Minute)
	scope := eventv1.SecuritySample_Scope(tc.ScopeID)
	high := quotaSample(t, x, scope, end.Add(-10*time.Minute), 90)
	low := quotaSample(t, x, scope, end, 80)
	first, last := high, low
	if reverse {
		first, last = low, high
	}
	// 同一租户的另一个范围在缺测期间仍有样本。目录按消费入口解析的范围选择绑定。
	other := eventv1.SecuritySample_SCOPE_QUOTA_PRODUCTS
	if scope == other {
		other = eventv1.SecuritySample_SCOPE_QUOTA_RULES
	}
	interleaved := quotaSample(t, x, other, end.Add(-5*time.Minute), 85)
	primary, secondary := x.cat.b, x.cat.b
	secondary.PolicyID, secondary.BindingID, secondary.RuleID = uid(), uid(), uid()
	x.cat.checkSelection = func(q wf.Selection) {
		require.Equal(t, "data", q.SecuritySource)
		x.cat.b = primary
		if q.SecurityScope != tc.Scope {
			require.Equal(t, "SCOPE_"+q.SecurityScope, other.String())
			x.cat.b = secondary
		}
	}
	for _, msg := range []*mq.Delivery{first, first, interleaved, last, last, first} {
		require.NoError(t, spec.Handler(t.Context(), msg))
	}
	var rows []struct{ Signal []byte }
	require.NoError(t, x.db.transaction(t.Context(), x.tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw("SELECT signal FROM rule_alarm_signal WHERE tenant_id=? ORDER BY signal_seq", x.tenant).Scan(&rows).Error
	}))
	if reverse {
		require.Empty(t, rows)
		return
	}
	require.Len(t, rows, 2)
	for i, kind := range []alarmv1.SignalKind{alarmv1.SignalKind_SIGNAL_KIND_RAISE, alarmv1.SignalKind_SIGNAL_KIND_CLEAR} {
		var signal alarmv1.AlarmSignal
		require.NoError(t, proto.Unmarshal(rows[i].Signal, &signal))
		require.Equal(t, primary.PolicyID, signal.GetPolicyId())
		require.Equal(t, int64(i+1), signal.GetSignalSeq())
		require.Equal(t, kind, signal.GetSignal())
		obj := signal.GetObject().GetPlatform()
		require.Equal(t, tc.Source, obj.GetSource())
		require.Equal(t, tc.Scope, obj.GetScope())
		require.Equal(t, tc.Kind, obj.GetKind())
		require.Equal(t, x.tenant, obj.GetSubjectId())
	}
}
