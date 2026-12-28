//go:build e2e

package e2e

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// TestP3RuleDiagnostics 对同一设备同时启用限条数和限时两种诊断。
// 第三个事件仍执行延迟动作，借此排除没有执行导致诊断条数保持不变的假阳性。
func TestP3RuleDiagnostics(t *testing.T) {
	g := newGateway(t)
	tenant, owner := g.tenantAdmin(t)
	operator := &iamv1.Role{
		Code: "diag_reader", DisplayName: "查看租户设备", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
		Permissions: []string{"rule:rule:read", "rule:execution:read", "rule:diagnostic:read", "device:device:read"},
	}
	reader := owner.tenantOperator(t, tenant, operator)
	_, other := g.tenantAdmin(t)
	product := p3Product(t, owner, false)
	sensor, client := p3Connect(t, product, owner, "probe")
	r := owner.p3CreateRule(t, p3DiagnosticRule(), &rulev1.RuleBinding{
		DisplayName: "监测温度条件", Product: product.product.GetName(), Devices: []string{sensor.GetName()},
	})
	r.publish(t)
	limited := r.startDiagnostic(t, sensor.GetName(), 1, time.Minute)
	timed := r.startDiagnostic(t, sensor.GetName(), 5, 10*time.Second)

	marker := uuid.NewV4().String()
	post := func(temp float64) {
		t.Helper()
		p3Report(t, client, clock.Real().Now().Truncate(time.Millisecond), device.Properties{"temp": temp, "label": marker})
	}
	post(6.5)
	r.awaitDiagnostic(t, limited, 1)
	r.awaitDiagnostic(t, timed, 1)
	post(7.5)
	r.awaitDiagnostic(t, timed, 2)
	p3At(t, timed.GetExpireTime().AsTime().Add(100*time.Millisecond))
	post(8.5)
	r.checkDelays(t, sensor.GetName(), 3)
	reader = owner.narrowDiagnosticScope(t, tenant, reader, operator, timed)

	var list rulev1.ListRuleDiagnosticsResponse
	owner.call(t, http.MethodGet, "/api/v1/"+r.rule.GetName()+"/diagnostics", nil).decodePrivate(t, &list)
	require.Len(t, list.GetRuleDiagnostics(), 2)
	require.Empty(t, list.GetNextPageToken())
	for _, d := range list.GetRuleDiagnostics() {
		require.Contains(t, []string{limited.GetName(), timed.GetName()}, d.GetName())
		require.Empty(t, d.GetTraces())
	}
	for _, d := range []*rulev1.RuleDiagnostic{limited, timed} {
		reader.p3Hidden(t, d.GetName(), "RULE_NOT_FOUND")
		other.p3Hidden(t, d.GetName(), "RULE_NOT_FOUND")
		reply := owner.call(t, http.MethodGet, "/api/v1/"+d.GetName(), nil)
		require.False(t, strings.Contains(reply.raw, marker), "轨迹不得包含非条件属性的原文")
		var got rulev1.RuleDiagnostic
		reply.decodePrivate(t, &got)
		require.True(t, proto.Equal(d, &got), "达到限额或过期后诊断仍发生变化")
		del := owner.call(t, http.MethodDelete, "/api/v1/"+d.GetName(), nil)
		require.Equal(t, 2, del.status/100, del.body.Reason)
		owner.p3Hidden(t, d.GetName(), "RULE_NOT_FOUND")
	}
	r.remove(t)
}

// 权限码保持不变，只收窄该用户的数据范围。重新登录后核对不可见，排除仅因旧会话过期导致的拒绝。
func (p tenantAPI) narrowDiagnosticScope(t *testing.T, tenant e2eTenant, reader tenantAPI, role *iamv1.Role, d *rulev1.RuleDiagnostic) tenantAPI {
	t.Helper()
	var visible rulev1.RuleDiagnostic
	reader.call(t, http.MethodGet, "/api/v1/"+d.GetName(), nil).decodePrivate(t, &visible)
	require.True(t, proto.Equal(d, &visible))
	account := "users/" + reader.p3User(t)
	var reduced iamv1.Role
	p.p3Post(t, "roles", &iamv1.Role{
		Code: "diag_self", DisplayName: "仅查看本人设备", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
		Permissions: role.GetPermissions(),
	}, &reduced)
	var assigned iamv1.User
	p.p3Post(t, account+":assignRoles", &iamv1.AssignUserRolesRequest{Roles: []string{reduced.GetName()}}, &assigned)
	require.Equal(t, account, assigned.GetName())
	var session iamv1.LoginResponse
	p.g.login(t, tenant.code, role.GetCode(), iamFirstPassword, nil).decodePrivate(t, &session)
	reader.auth = gwBearer(session.GetTokens().GetAccessToken())
	require.Equal(t, account, "users/"+reader.p3User(t))
	return reader
}

func p3DiagnosticRule() *rulev1.Rule {
	spec := p3TemperatureRule(&rulev1.RuleActionNode{
		Effect: &rulev1.RuleActionNode_Delay{Delay: durationpb.New(time.Second)}, Next: "done",
	})
	spec.Kind = rulev1.Rule_KIND_SCENE
	spec.Definition.EntryId = "check"
	spec.Definition.Nodes = append(spec.Definition.Nodes,
		&rulev1.RuleNode{Id: "check", Version: 1, Config: &rulev1.RuleNode_Branch{Branch: &rulev1.RuleBranch{
			Mode: rulev1.RuleBranch_MODE_FIRST, Otherwise: "no",
			Cases: []*rulev1.RuleCase{{Id: "hot", When: "obs.temp > 6.0", Next: "send"}},
		}}},
		&rulev1.RuleNode{Id: "no", Version: 1, Config: &rulev1.RuleNode_Stop{Stop: &rulev1.RuleStop{Reason: "cold"}}},
		&rulev1.RuleNode{Id: "done", Version: 1, Config: &rulev1.RuleNode_Stop{Stop: &rulev1.RuleStop{Reason: "ok"}}},
	)
	return spec
}

func (r *p3Rule) startDiagnostic(t *testing.T, sensor string, limit int32, ttl time.Duration) *rulev1.RuleDiagnostic {
	t.Helper()
	var d rulev1.RuleDiagnostic
	r.owner.p3Post(t, r.rule.GetName()+"/diagnostics", &rulev1.RuleDiagnostic{
		Binding: r.binding.GetName(), Version: r.task.GetVersion(), Device: sensor, Duration: durationpb.New(ttl), Limit: limit,
	}, &d)
	require.Equal(t, sensor, d.GetDevice())
	require.Equal(t, r.binding.GetName(), d.GetBinding())
	require.Equal(t, r.task.GetVersion(), d.GetVersion())
	require.Equal(t, limit, d.GetLimit())
	require.Equal(t, ttl, d.GetExpireTime().AsTime().Sub(d.GetCreateTime().AsTime()))
	require.Empty(t, d.GetTraces())
	return &d
}

func (r *p3Rule) awaitDiagnostic(t *testing.T, d *rulev1.RuleDiagnostic, records int) {
	t.Helper()
	r.owner.p3Await(t, d.GetName(), d, func() bool { return len(d.GetTraces()) >= records })
	require.Len(t, d.GetTraces(), records)
	for _, trace := range d.GetTraces() {
		require.Equal(t, "check/hot", trace.GetPath())
		require.Equal(t, "TRUE", trace.GetState())
	}
}

func (r *p3Rule) checkDelays(t *testing.T, sensor string, count int) {
	t.Helper()
	query := url.Values{"filter": {"rule = \"" + r.rule.GetName() + "\""}}
	var runs rulev1.ListRuleExecutionsResponse
	r.owner.p3Await(t, "ruleExecutions?"+query.Encode(), &runs, func() bool { return len(runs.GetRuleExecutions()) >= count })
	require.Len(t, runs.GetRuleExecutions(), count)
	require.Empty(t, runs.GetNextPageToken())
	actions := map[string]*rulev1.RuleAction{}
	for _, row := range runs.GetRuleExecutions() {
		_, a := r.singleAction(t, row.GetName(), "send")
		actions[p3ID(t, a.GetName())] = a
	}
	require.Len(t, actions, count)
	var waits rulev1.ListRuleWaitsResponse
	r.owner.call(t, http.MethodGet, "/api/v1/"+r.binding.GetName()+"/waits", nil).decodePrivate(t, &waits)
	require.Len(t, waits.GetRuleWaits(), count)
	require.Empty(t, waits.GetNextPageToken())
	fired := map[string]bool{}
	for _, w := range waits.GetRuleWaits() {
		a := actions[w.GetActionId()]
		require.NotNil(t, a)
		delete(actions, w.GetActionId())
		require.Equal(t, "delay", w.GetKind())
		require.Equal(t, "SETTLED", w.GetStatus())
		require.Equal(t, "DEVICE", w.GetObjectType())
		require.Equal(t, p3ID(t, sensor), w.GetObjectId())
		require.Equal(t, a.GetNodeId(), w.GetNodeId())
		require.Equal(t, a.GetDownstreamId(), p3ID(t, w.GetName()))
		require.EqualValues(t, 1, w.GetGeneration())
		require.Equal(t, w.GetGeneration(), a.GetDownstreamRevision())
		require.True(t, proto.Equal(w.GetFireTime(), a.GetCompleteTime()))
		_, err := idgen.Parse(w.GetFireId())
		require.NoError(t, err)
		fired[w.GetFireId()] = true
	}
	require.Len(t, fired, count)
	require.Empty(t, actions)
}
