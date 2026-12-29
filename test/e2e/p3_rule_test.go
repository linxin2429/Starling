//go:build e2e

package e2e

import (
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type p3Rule struct {
	owner   tenantAPI
	rule    *rulev1.Rule
	binding *rulev1.RuleBinding
	task    *rulev1.RulePublishTask
}

func p3Stop(trigger *rulev1.RuleTrigger) *rulev1.Rule {
	return &rulev1.Rule{
		DisplayName: "验收入口 " + uuid.NewV4().String()[:8], Kind: rulev1.Rule_KIND_SCENE,
		Definition: &rulev1.RuleDefinition{
			FormatVersion: 1, Trigger: trigger, EntryId: "done",
			Nodes: []*rulev1.RuleNode{{Id: "done", Version: 1, Config: &rulev1.RuleNode_Stop{Stop: &rulev1.RuleStop{Reason: "ok"}}}},
		},
	}
}

func (p tenantAPI) p3CreateRule(t *testing.T, spec *rulev1.Rule, binding *rulev1.RuleBinding) *p3Rule {
	t.Helper()
	r := &p3Rule{owner: p, rule: &rulev1.Rule{}, binding: &rulev1.RuleBinding{}}
	p.p3Post(t, "rules", spec, r.rule)
	require.NotEmpty(t, r.rule.GetEtag())
	p.p3Post(t, r.rule.GetName()+"/bindings", binding, r.binding)
	require.NotEmpty(t, r.binding.GetEtag())
	require.Positive(t, r.binding.GetRevision())
	p.call(t, http.MethodGet, "/api/v1/"+r.rule.GetName(), nil).decodePrivate(t, r.rule)
	return r
}

// validate 等待绑定的设备进入规则范围。设备变更从提交到可见最长 10 秒（规则设计第 6.3 节），显式绑定刚创建的设备时，
// 在此之前会被判为不在范围内。超过上限仍不通过即失败。
func (r *p3Rule) validate(t *testing.T) {
	t.Helper()
	var check rulev1.ValidateRuleResponse
	deadline := clock.Real().Now().Add(10 * time.Second)
	for {
		r.owner.p3Post(t, r.rule.GetName()+":validate", &rulev1.ValidateRuleRequest{Etag: r.rule.GetEtag()}, &check)
		if check.GetValid() || clock.Real().Now().After(deadline) {
			break
		}
		p3At(t, clock.Real().Now().Add(500*time.Millisecond))
	}
	require.True(t, check.GetValid(), "当前定义验证未通过，诊断 %v", check.GetDiagnostics())
}

func (r *p3Rule) preview(t *testing.T) string {
	t.Helper()
	r.validate(t)
	var preview rulev1.PreviewRuleResponse
	r.owner.p3Post(t, r.rule.GetName()+":preview", &rulev1.PreviewRuleRequest{
		Etag: r.rule.GetEtag(), CapabilityDigest: r.rule.GetCapabilityDigest(),
	}, &preview)
	require.True(t, preview.GetValid(), "当前定义预检未通过，诊断 %v", preview.GetDiagnostics())
	require.Len(t, preview.GetPreviewDigest(), 64)
	require.Len(t, preview.GetImpacts(), 1)
	require.Equal(t, r.binding.GetName(), preview.GetImpacts()[0].GetBinding())
	require.Equal(t, r.binding.GetRevision(), preview.GetImpacts()[0].GetRevision())
	return preview.GetPreviewDigest()
}

func (r *p3Rule) trial(t *testing.T) {
	t.Helper()
	at := clock.Real().Now().Truncate(time.Millisecond)
	point := timestamppb.New(at)
	var trial rulev1.TestRuleResponse
	r.owner.p3Post(t, r.rule.GetName()+":test", &rulev1.TestRuleRequest{
		Etag: r.rule.GetEtag(), Samples: []*rulev1.RuleSample{{
			Mid: idgen.NewString(), ArrivalTime: point, ReceiveTime: point, EventTime: point,
		}},
		SimulationInputs: &rulev1.RuleSimulationInputs{EndTime: timestamppb.New(at.Add(2 * time.Second))},
	}, &trial)
	require.Equal(t, "COMPLETE", trial.GetResult().GetStatus(), trial.GetResult().GetReason())
	require.EqualValues(t, 1, trial.GetResult().GetProcessed())
	require.Empty(t, trial.GetResult().GetPending())
}

func (r *p3Rule) awaitTask(t *testing.T, task *rulev1.RulePublishTask) {
	t.Helper()
	require.NotEmpty(t, task.GetName())
	r.owner.p3Await(t, task.GetName(), task, func() bool {
		switch task.GetState() {
		case rulev1.RulePublishTask_STATE_FAILED, rulev1.RulePublishTask_STATE_CANCELED, rulev1.RulePublishTask_STATE_SUCCEEDED:
			return true
		default:
			return false
		}
	})
	require.Equal(t, rulev1.RulePublishTask_STATE_SUCCEEDED, task.GetState(), "任务 %s 返回状态码 %d", task.GetName(), task.GetError().GetCode())
	if ts := task.GetEffectiveTime(); ts != nil {
		require.NoError(t, ts.CheckValid())
		require.WithinDuration(t, clock.Real().Now(), ts.AsTime(), 2*sdkWait, "生效时刻超出验收窗口")
		p3At(t, ts.AsTime())
	}
}

func (r *p3Rule) publish(t *testing.T) {
	t.Helper()
	r.task = &rulev1.RulePublishTask{}
	req := &rulev1.PublishRuleRequest{
		Etag: r.rule.GetEtag(), PreviewDigest: r.preview(t), CapabilityDigest: r.rule.GetCapabilityDigest(),
		Reason: "验证固定版本与绑定修订", RequestId: uuid.NewV4().String(),
	}
	r.owner.p3Post(t, r.rule.GetName()+":publish", req, r.task)
	r.awaitTask(t, r.task)
	require.NotEmpty(t, r.task.GetRelease())
	require.NotEmpty(t, r.task.GetVersion())
	var release rulev1.RuleRelease
	r.owner.p3Await(t, r.task.GetRelease(), &release, func() bool { return release.GetState() == rulev1.RuleRelease_STATE_ACTIVE })
	require.Equal(t, r.task.GetVersion(), release.GetVersion())
	r.owner.p3Await(t, r.rule.GetName(), r.rule, func() bool { return r.rule.GetActiveRelease() == r.task.GetRelease() })
	r.owner.p3Await(t, r.binding.GetName(), r.binding, func() bool { return r.binding.GetEnabled() })
	require.Equal(t, r.binding.GetRevision(), r.binding.GetActiveRevision())
}

func (r *p3Rule) execution(t *testing.T, name string) *rulev1.RuleExecution {
	t.Helper()
	var run rulev1.RuleExecution
	r.owner.p3Await(t, name, &run, func() bool { return run.GetCompleteTime() != nil })
	require.Equal(t, "SUCCEEDED", run.GetStatus(), run.GetReason())
	require.Equal(t, r.rule.GetName(), run.GetRule())
	require.Equal(t, r.binding.GetName(), run.GetBinding())
	require.Equal(t, r.binding.GetActiveRevision(), run.GetBindingRevision())
	require.Equal(t, r.task.GetVersion(), run.GetVersion())
	require.Equal(t, r.task.GetRelease(), run.GetRelease())
	require.Positive(t, run.GetRevision())
	require.NotEmpty(t, run.GetInputMid())
	require.NotEmpty(t, run.GetRootMid())
	return &run
}

func (r *p3Rule) singleAction(t *testing.T, name, node string) (*rulev1.RuleExecution, *rulev1.RuleAction) {
	t.Helper()
	run := r.execution(t, name)
	require.EqualValues(t, 1, run.GetActionCount())
	require.Zero(t, run.GetFailedCount())
	var actions rulev1.ListRuleActionsResponse
	r.owner.call(t, http.MethodGet, "/api/v1/"+name+"/actions", nil).decodePrivate(t, &actions)
	require.Len(t, actions.GetRuleActions(), 1)
	action := actions.GetRuleActions()[0]
	require.Equal(t, node, action.GetNodeId())
	require.Equal(t, "SUCCEEDED", action.GetStatus(), action.GetReason())
	require.NotNil(t, action.GetCompleteTime())
	require.False(t, action.GetRetryable())
	r.archive(t, run)
	return run, action
}

func (r *p3Rule) archive(t *testing.T, run *rulev1.RuleExecution) {
	t.Helper()
	// PG 执行记录保留微秒精度。归档查询按 TDengine 的毫秒边界传入，时间窗两侧各留一秒。
	start := run.GetCreateTime().AsTime().Truncate(time.Millisecond).Add(-time.Second)
	end := run.GetCompleteTime().AsTime().Truncate(time.Millisecond).Add(time.Second)
	// data 拒绝未来窗口。在首次读取前等到半开区间结束，之后的轮询保持相同查询条件。
	p3At(t, end)
	query := url.Values{
		"startTime": {start.Format(time.RFC3339Nano)},
		"endTime":   {end.Format(time.RFC3339Nano)},
	}
	var page rulev1.ListRuleExecutionRecordsResponse
	r.owner.p3Await(t, r.rule.GetName()+"/executionRecords?"+query.Encode(), &page, func() bool {
		for _, record := range page.GetRuleExecutionRecords() {
			if record.GetExecution() != run.GetName() || record.GetRevision() != run.GetRevision() {
				continue
			}
			require.Equal(t, run.GetStatus(), record.GetStatus())
			require.Equal(t, run.GetInputMid(), record.GetInputMid())
			require.Equal(t, run.GetRootMid(), record.GetRootMid())
			require.Equal(t, run.GetBinding(), record.GetBinding())
			require.Equal(t, run.GetVersion(), record.GetVersion())
			return true
		}
		return false
	})
}

func (r *p3Rule) remove(t *testing.T) {
	t.Helper()
	var task rulev1.RulePublishTask
	r.owner.p3Post(t, r.rule.GetName()+":disable", &rulev1.DisableRuleRequest{Etag: r.rule.GetEtag(), Reason: "回收验收绑定", RequestId: uuid.NewV4().String()}, &task)
	r.awaitTask(t, &task)
	r.owner.p3Await(t, r.binding.GetName(), r.binding, func() bool { return !r.binding.GetEnabled() })
	r.drop(t)
}

func (r *p3Rule) drop(t *testing.T) {
	t.Helper()
	drop := func(name, etag string) {
		reply := r.owner.call(t, http.MethodDelete, "/api/v1/"+name+"?etag="+url.QueryEscape(etag), nil)
		require.Equal(t, 2, reply.status/100, "删除 %s，%s", name, reply.body.Reason)
		r.owner.p3Hidden(t, name, "RULE_NOT_FOUND")
	}
	drop(r.binding.GetName(), r.binding.GetEtag())
	r.owner.call(t, http.MethodGet, "/api/v1/"+r.rule.GetName(), nil).decodePrivate(t, r.rule)
	drop(r.rule.GetName(), r.rule.GetEtag())
}

// TestP3RuleRuntimeAdmission 默认检查第二版写入被拒。隔离环境显式启用时只执行无动作的手动图。
func TestP3RuleRuntimeAdmission(t *testing.T) {
	project := os.Getenv("IOT_E2E_P3_ADVANCED_RULES")
	if project != "" {
		p3IsolatedProject(t, project)
	}
	g := newGateway(t)
	_, owner := g.tenantAdmin(t)
	spec := p3Stop(&rulev1.RuleTrigger{Source: &rulev1.RuleTrigger_Manual{Manual: &emptypb.Empty{}}})
	d := spec.GetDefinition()
	spec.Definition = nil
	spec.AdvancedDefinition = &rulev1.AdvancedRuleDefinition{
		FormatVersion: 2, RequiredCapabilities: []string{"runtime/2"},
		EntryId: d.GetEntryId(), Trigger: d.GetTrigger(), Nodes: d.GetNodes(),
	}
	if project == "" {
		denied := owner.call(t, http.MethodPost, "/api/v1/rules", spec)
		require.Equal(t, http.StatusForbidden, denied.status, denied.body.Reason)
		require.Equal(t, errorx.ReasonPermissionDenied, denied.body.Reason)
		return
	}
	r := owner.p3CreateRule(t, spec, &rulev1.RuleBinding{DisplayName: "第二版手动验收"})
	require.Nil(t, r.rule.GetDefinition())
	require.Equal(t, []string{"runtime/2"}, r.rule.GetAdvancedDefinition().GetRequiredCapabilities())
	digest := r.rule.GetCapabilityDigest()
	require.Len(t, digest, 64)
	missing := owner.call(t, http.MethodPost, "/api/v1/"+r.rule.GetName()+":preview",
		&rulev1.PreviewRuleRequest{Etag: r.rule.GetEtag()})
	require.Equal(t, http.StatusConflict, missing.status, missing.body.Reason)
	require.Equal(t, errorx.ReasonConflict, missing.body.Reason)
	r.trial(t)
	r.publish(t)
	var version rulev1.RuleVersion
	owner.call(t, http.MethodGet, "/api/v1/"+r.task.GetVersion(), nil).decodePrivate(t, &version)
	require.Equal(t, digest, version.GetCapabilityDigest())
	require.Nil(t, version.GetDefinition())
	require.Equal(t, "done", version.GetAdvancedDefinition().GetEntryId())
	var run rulev1.RuleExecution
	owner.p3Post(t, r.rule.GetName()+":run", &rulev1.RunRuleRequest{
		InputJson: "{}", RequestId: uuid.NewV4().String(),
	}, &run)
	result := r.execution(t, run.GetName())
	require.Zero(t, result.GetActionCount())
	r.archive(t, result)
	r.remove(t)
}

// TestP3RuleLifecycle 验证草稿并发保护、纯试跑、预览和切换、同请求重试、任务本人可见性及 TD 归档。
func TestP3RuleLifecycle(t *testing.T) {
	g := newGateway(t)
	tenant, owner := g.tenantAdmin(t)
	_, other := g.tenantAdmin(t)
	colleague := owner.tenantOperator(t, tenant, &iamv1.Role{
		Code: "rule_operator", DisplayName: "同租户规则操作员", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
		Permissions: []string{
			"rule:rule:read", "rule:rule:publish", "rule:execution:read",
			"rule:publishTask:read", "rule:publishTask:cancel",
		},
	})
	spec := p3Stop(&rulev1.RuleTrigger{Source: &rulev1.RuleTrigger_Manual{Manual: &emptypb.Empty{}}})
	r := owner.p3CreateRule(t, spec, &rulev1.RuleBinding{DisplayName: "手动"})
	other.p3Hidden(t, r.rule.GetName(), "RULE_NOT_FOUND")
	patch := &rulev1.Rule{DisplayName: "手动验收", Etag: r.rule.GetEtag()}
	target := "/api/v1/" + r.rule.GetName() + "?updateMask=display_name"
	owner.call(t, http.MethodPatch, target, patch).decodePrivate(t, r.rule)
	require.Equal(t, patch.GetDisplayName(), r.rule.GetDisplayName())
	require.NotEqual(t, patch.GetEtag(), r.rule.GetEtag())
	patch.DisplayName = "过期覆盖"
	stale := owner.call(t, http.MethodPatch, target, patch)
	require.Equal(t, http.StatusConflict, stale.status, stale.body.Reason)
	require.Equal(t, errorx.ReasonConflict, stale.body.Reason)
	r.trial(t)
	var before rulev1.ListRuleExecutionsResponse
	owner.call(t, http.MethodGet, "/api/v1/ruleExecutions", nil).decodePrivate(t, &before)
	require.Empty(t, before.GetRuleExecutions(), "试跑不应进入执行账本")
	updates := owner.pushClients(t, p3TaskSubscription())
	unrelated := colleague.pushClients(t, p3TaskSubscription())
	r.publish(t)
	updates.p3TaskSucceeded(t, r.task.GetName())
	colleague.p3Hidden(t, r.task.GetName(), "RULE_NOT_FOUND")
	var tasks rulev1.ListRulePublishTasksResponse
	colleague.call(t, http.MethodGet, "/api/v1/rulePublishTasks", nil).decodePrivate(t, &tasks)
	require.Empty(t, tasks.GetRulePublishTasks())
	require.Empty(t, tasks.GetNextPageToken())
	require.Zero(t, tasks.GetTotalSize())
	cancel := colleague.call(t, http.MethodPost, "/api/v1/"+r.task.GetName()+":cancel", &rulev1.CancelRulePublishTaskRequest{
		RequestId: uuid.NewV4().String(),
	})
	require.Equal(t, http.StatusNotFound, cancel.status, cancel.body.Reason)
	require.Equal(t, "RULE_NOT_FOUND", cancel.body.Reason)
	var version rulev1.RuleVersion
	owner.call(t, http.MethodGet, "/api/v1/"+r.task.GetVersion(), nil).decodePrivate(t, &version)
	require.NotEmpty(t, version.GetDigest())
	require.Equal(t, "done", version.GetDefinition().GetEntryId())
	req := &rulev1.RunRuleRequest{InputJson: "{}", RequestId: uuid.NewV4().String()}
	var first, again rulev1.RuleExecution
	owner.p3Post(t, r.rule.GetName()+":run", req, &first)
	owner.p3Post(t, r.rule.GetName()+":run", req, &again)
	require.Equal(t, first.GetName(), again.GetName(), "同请求 ID 只能受理一次")
	run := r.execution(t, first.GetName())
	require.Zero(t, run.GetActionCount())
	require.Zero(t, run.GetFailedCount())
	other.p3Hidden(t, run.GetName(), "RULE_EXECUTION_NOT_FOUND")
	colleague.call(t, http.MethodGet, "/api/v1/"+run.GetName(), nil).decodePrivate(t, &again)
	require.Equal(t, run.GetName(), again.GetName())
	r.archive(t, run)
	r.remove(t)
	unrelated.p3NoTasks(t)
}

// TestP3RuleWebhook 验证一次签名一个 nonce，跨请求按来源事件去重，入口不能注入身份或目标。
func TestP3RuleWebhook(t *testing.T) {
	_, owner := newGateway(t).tenantAdmin(t)
	app, client := owner.p3App(t, "rule:rule:triggerWebhook")
	spec := p3Stop(&rulev1.RuleTrigger{Source: &rulev1.RuleTrigger_Webhook{Webhook: &emptypb.Empty{}}})
	spec.Definition.Reads = []*rulev1.RuleRead{{
		Alias: "seq", Type: rulev1.RuleValue_TYPE_INT,
		Source: &rulev1.RuleRead_Point{Point: &rulev1.RulePoint{PropertyId: "seq"}},
	}}
	r := owner.p3CreateRule(t, spec, &rulev1.RuleBinding{DisplayName: "入站应用", AppIds: []string{p3ID(t, app.GetName())}})
	r.publish(t)
	action := r.rule.GetName() + ":triggerWebhook"
	request := &rulev1.TriggerRuleWebhookRequest{
		SourceEventId: uuid.NewV4().String(), InputJson: `{"seq":1}`, RequestId: uuid.NewV4().String(),
	}
	first, err := client.CheckWebhookNonce(probeCtx(t), r.rule.GetName(), request)
	require.NoError(t, err)
	require.NotEmpty(t, first.GetExecutionId())
	var again rulev1.TriggerRuleWebhookResponse
	request.RequestId = uuid.NewV4().String()
	require.NoError(t, client.Post(probeCtx(t), action, request, &again))
	require.Equal(t, first.GetExecutionId(), again.GetExecutionId())
	request.RequestId = uuid.NewV4().String()
	request.InputJson = `{"seq":2}`
	p3AppDenied(t, client.Post(probeCtx(t), action, request, &again), http.StatusBadRequest, errorx.ReasonInvalidArgument)
	request.SourceEventId, request.RequestId = uuid.NewV4().String(), uuid.NewV4().String()
	request.InputJson = `{"seq":3,"tenant_id":"forged"}`
	p3AppDenied(t, client.Post(probeCtx(t), action, request, &again), http.StatusBadRequest, errorx.ReasonInvalidArgument)
	run := r.execution(t, "ruleExecutions/"+first.GetExecutionId())
	require.Zero(t, run.GetActionCount())
	var list rulev1.ListRuleExecutionsResponse
	owner.call(t, http.MethodGet, "/api/v1/ruleExecutions", nil).decodePrivate(t, &list)
	require.Len(t, list.GetRuleExecutions(), 1)
	require.Equal(t, run.GetName(), list.GetRuleExecutions()[0].GetName())
	r.archive(t, run)
	r.remove(t)
}
