//go:build e2e

package e2e

import (
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// TestP3TenantRollout 默认验证两个租户的内部延迟动作。专项先只放行专用种子租户，再收回全部授权。
// 第二阶段核对第一个阶段的规则、发布、执行、动作与时序归档，停用操作仍可用于收尾。
func TestP3TenantRollout(t *testing.T) {
	project := os.Getenv("IOT_E2E_P3_ROLLOUT_COHORT")
	proof := os.Getenv("IOT_E2E_P3_ROLLOUT_EVIDENCE")
	if project != "" || proof != "" {
		p3IsolatedProject(t, project)
	}
	g := newGateway(t)
	seed := g.p3Subscriber(t)
	if proof != "" {
		seed.p3AfterRollback(t, proof)
		return
	}
	_, other := g.tenantAdmin(t)
	otherRule := other.p3Delay(t, uuid.NewV4().String())
	otherRule.trial(t)
	if project == "" {
		otherRule.runDelay(t)
		otherRule.remove(t)
	} else {
		otherRule.deniedPublish(t)
		otherRule.drop(t)
	}
	marker := uuid.NewV4().String()
	r := seed.p3Delay(t, marker)
	r.trial(t)
	run, action := r.runDelay(t)
	if project == "" {
		r.remove(t)
		return
	}
	// 专项在下一步收回权限之后才删除。只传递不可用于登录的标识，避免把认证材料跨阶段保存。
	t.Log("P3_ROLLOUT_EVIDENCE=" + strings.Join([]string{
		requireEnv(t, "RULE_SUB_TENANT_ID")["RULE_SUB_TENANT_ID"], marker, p3ID(t, r.rule.GetName()),
		p3ID(t, r.binding.GetName()), p3ID(t, r.task.GetName()), p3ID(t, run.GetName()),
		run.GetInputMid(), p3ID(t, action.GetName()),
	}, ","))
}

func (p tenantAPI) p3Delay(t *testing.T, marker string) *p3Rule {
	t.Helper()
	spec := p3RolloutSpec(marker)
	return p.p3CreateRule(t, spec, &rulev1.RuleBinding{DisplayName: spec.DisplayName})
}

func p3RolloutSpec(marker string) *rulev1.Rule {
	spec := p3Stop(&rulev1.RuleTrigger{Source: &rulev1.RuleTrigger_Manual{Manual: &emptypb.Empty{}}})
	spec.DisplayName = "p3-rollout-" + marker
	spec.Definition.EntryId = "pause"
	spec.Definition.Nodes = append(spec.Definition.Nodes, &rulev1.RuleNode{
		Id: "pause", Version: 1, Config: &rulev1.RuleNode_Action{Action: &rulev1.RuleActionNode{
			Effect: &rulev1.RuleActionNode_Delay{Delay: durationpb.New(time.Second)}, Next: "done",
		}},
	})
	return spec
}

func (r *p3Rule) deniedPublish(t *testing.T) {
	t.Helper()
	response := r.owner.call(t, http.MethodPost, "/api/v1/"+r.rule.GetName()+":publish", &rulev1.PublishRuleRequest{
		Etag: r.rule.GetEtag(), PreviewDigest: r.preview(t), Reason: "核对未放行租户", RequestId: uuid.NewV4().String(),
	})
	require.Equal(t, http.StatusForbidden, response.status, response.body.Reason)
	require.Equal(t, errorx.ReasonPermissionDenied, response.body.Reason)
	var rule rulev1.Rule
	r.owner.call(t, http.MethodGet, "/api/v1/"+r.rule.GetName(), nil).decodePrivate(t, &rule)
	require.Empty(t, rule.GetActiveRelease())
}

func (r *p3Rule) runDelay(t *testing.T) (*rulev1.RuleExecution, *rulev1.RuleAction) {
	t.Helper()
	r.publish(t)
	var accepted rulev1.RuleExecution
	r.owner.p3Post(t, r.rule.GetName()+":run", &rulev1.RunRuleRequest{
		InputJson: "{}", RequestId: uuid.NewV4().String(),
	}, &accepted)
	return r.singleAction(t, accepted.GetName(), "pause")
}

func (p tenantAPI) p3AfterRollback(t *testing.T, proof string) {
	t.Helper()
	ids := strings.Split(proof, ",")
	require.Len(t, ids, 8)
	for _, raw := range ids {
		id, err := idgen.Parse(raw)
		require.NoError(t, err)
		require.Equal(t, raw, id.String())
	}
	require.Equal(t, requireEnv(t, "RULE_SUB_TENANT_ID")["RULE_SUB_TENANT_ID"], ids[0])
	r := &p3Rule{owner: p, rule: &rulev1.Rule{}, binding: &rulev1.RuleBinding{}, task: &rulev1.RulePublishTask{}}
	name := "rules/" + ids[2]
	p.call(t, http.MethodGet, "/api/v1/"+name, nil).decodePrivate(t, r.rule)
	p.call(t, http.MethodGet, "/api/v1/"+name+"/bindings/"+ids[3], nil).decodePrivate(t, r.binding)
	p.call(t, http.MethodGet, "/api/v1/rulePublishTasks/"+ids[4], nil).decodePrivate(t, r.task)
	spec := p3RolloutSpec(ids[1])
	require.Equal(t, spec.GetDisplayName(), r.rule.GetDisplayName())
	require.Equal(t, spec.GetKind(), r.rule.GetKind())
	require.True(t, proto.Equal(spec.GetDefinition(), r.rule.GetDefinition()), "当前草稿与验收用例不符，禁止再次运行")
	require.Equal(t, r.rule.GetDisplayName(), r.binding.GetDisplayName())
	require.True(t, r.binding.GetEnabled())
	require.Equal(t, rulev1.RulePublishTask_STATE_SUCCEEDED, r.task.GetState())
	require.Equal(t, r.rule.GetActiveRelease(), r.task.GetRelease())
	var version rulev1.RuleVersion
	p.call(t, http.MethodGet, "/api/v1/"+r.task.GetVersion(), nil).decodePrivate(t, &version)
	require.True(t, proto.Equal(spec.GetDefinition(), version.GetDefinition()), "已发布版本与验收用例不符，禁止再次运行")
	run, action := r.singleAction(t, "ruleExecutions/"+ids[5], "pause")
	require.Equal(t, ids[6], run.GetInputMid())
	require.Equal(t, ids[7], p3ID(t, action.GetName()))
	r.trial(t)
	response := p.call(t, http.MethodPost, "/api/v1/"+name+":run", &rulev1.RunRuleRequest{
		InputJson: "{}", RequestId: uuid.NewV4().String(),
	})
	require.Equal(t, http.StatusForbidden, response.status, response.body.Reason)
	require.Equal(t, errorx.ReasonPermissionDenied, response.body.Reason)
	query := url.Values{"filter": {"rule = \"" + name + "\""}}
	var list rulev1.ListRuleExecutionsResponse
	p.call(t, http.MethodGet, "/api/v1/ruleExecutions?"+query.Encode(), nil).decodePrivate(t, &list)
	require.Len(t, list.GetRuleExecutions(), 1)
	require.Equal(t, run.GetName(), list.GetRuleExecutions()[0].GetName())
	require.Empty(t, list.GetNextPageToken())
	r.remove(t)
}
