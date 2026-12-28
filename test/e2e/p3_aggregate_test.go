//go:build e2e

package e2e

import (
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// TestP3RuleAggregate 常规验收对完整、空窗和更正三种材料做只读试跑。
// 严格路径要求原始来源无缺口，在独立环境注入 P2 截断事件前才有此前提。
func TestP3RuleAggregate(t *testing.T) {
	project := os.Getenv("IOT_E2E_P3_AGGREGATE")
	if project != "" {
		p3IsolatedProject(t, project)
	}
	tenant, owner := newGateway(t).tenantAdmin(t)
	product := p3Product(t, owner, false)
	sensor, client := p3Connect(t, product, owner, "aggregate")
	// 每小时一次，给产品生效、发布和计划注册留足时间。后一轮不会覆盖本轮统计窗口。
	end := clock.Real().Now().UTC().Add(30 * time.Second).Truncate(time.Minute).Add(time.Minute)
	spec := p3DiagnosticRule()
	spec.Kind = rulev1.Rule_KIND_AGGREGATE
	spec.Definition.Trigger.Source = &rulev1.RuleTrigger_Aggregate{Aggregate: &rulev1.RuleAggregateTrigger{
		Cron: &rulev1.RuleCron{
			Expression: strconv.Itoa(end.Minute()) + " * * * *", TimeZone: "UTC", TzdbVersion: "UTC", MisfirePolicy: "SKIP",
		},
		PropertyId: "temp", Operation: rulev1.RuleAggregateTrigger_FUNCTION_LAST, Width: durationpb.New(10 * time.Second), MinSamples: 1,
	}}
	r := owner.p3CreateRule(t, spec, &rulev1.RuleBinding{
		DisplayName: "冷柜温度窗口", Product: product.product.GetName(), Devices: []string{sensor.GetName()},
	})
	r.preview(t)
	r.aggregateTrial(t, sensor.GetName(), end.Add(-2*time.Hour))
	if project == "" {
		r.drop(t)
		return
	}
	r.publish(t)
	require.True(t, clock.Real().Now().Before(end.Add(-10*time.Second)), "计划首轮时间已不足，不能确认完整窗口")
	colleague := owner.tenantOperator(t, tenant, &iamv1.Role{
		Code: "agg_reader", DisplayName: "同租户更正任务读者", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
		Permissions: []string{"rule:rule:read", "rule:execution:read", "rule:recomputeTask:read"},
	})
	at := end.Add(-5 * time.Second)
	p3At(t, at)
	require.True(t, clock.Real().Now().Before(end), "首轮未赶上计划右边界")
	first := p3Report(t, client, at, device.Properties{"temp": 7.0, "humidity": 60.0})
	run := r.firstAggregate(t, sensor.GetName())
	require.True(t, clock.Real().Now().Before(at.Add(55*time.Second)), "补样会越过实时资格时限")
	second := p3Report(t, client, at, device.Properties{"temp": 11.0})
	require.NotEqual(t, first, second)
	updates := owner.pushClients(t, p3TaskSubscription())
	unrelated := colleague.pushClients(t, p3TaskSubscription())
	for _, revision := range []int64{1, 2} {
		task := r.correctAggregate(t, run.GetRootMid(), revision)
		updates.p3TaskSucceeded(t, task.GetName())
		colleague.p3Hidden(t, task.GetName(), "RULE_NOT_FOUND")
		colleague.p3Hidden(t, task.GetName()+"/differences", "RULE_NOT_FOUND")
		r.checkDifference(t, task, sensor.GetName(), revision == 1)
	}
	unrelated.p3NoTasks(t)
	r.checkDelays(t, sensor.GetName(), 1)
	verified := r.execution(t, run.GetName())
	require.Equal(t, run.GetRevision(), verified.GetRevision(), "只读更正不应改变已完成执行")
	t.Logf("周期聚合 end=%s occurrence_id=%s input_mid=%s，首轮 7、更正 11，再次核对修订 2 无变化", end.Format(time.RFC3339), run.GetRootMid(), run.GetInputMid())
	r.remove(t)
}

func (r *p3Rule) aggregateTrial(t *testing.T, sensor string, at time.Time) {
	t.Helper()
	point := func(end time.Time, quality string, correction bool) *rulev1.RuleSample {
		instant := timestamppb.New(end)
		s := &rulev1.RuleSample{
			Mid: idgen.NewString(), Device: sensor, EventTime: instant, ReceiveTime: instant, ArrivalTime: instant,
			Window: &rulev1.RuleSampleWindow{
				StartTime: timestamppb.New(end.Add(-10 * time.Second)), EndTime: instant, Quality: quality, Correction: correction,
			},
		}
		if quality == "OK" {
			s.Window.SampleCount, s.Window.Complete = 1, true
			s.Fields = []*rulev1.RuleSampleField{{
				Path: "temp", Unit: "℃", SampleTime: instant, Eligible: true, ModelVersion: 1,
				Value: &rulev1.RuleValue{Value: &rulev1.RuleValue_DoubleValue{DoubleValue: 7}},
			}}
		}
		return s
	}
	correction := point(at, "OK", true)
	correction.ArrivalTime = timestamppb.New(at.Add(5 * time.Second))
	correction.Fields[0].Value = &rulev1.RuleValue{Value: &rulev1.RuleValue_DoubleValue{DoubleValue: 11}}
	var trial rulev1.TestRuleResponse
	r.owner.p3Post(t, r.rule.GetName()+":test", &rulev1.TestRuleRequest{
		Etag:             r.rule.GetEtag(),
		Samples:          []*rulev1.RuleSample{point(at, "OK", false), correction, point(at.Add(time.Hour), "EMPTY", false)},
		SimulationInputs: &rulev1.RuleSimulationInputs{EndTime: timestamppb.New(at.Add(time.Hour + 2*time.Second))},
	}, &trial)
	out := trial.GetResult()
	require.Equal(t, "COMPLETE", out.GetStatus(), out.GetReason())
	require.EqualValues(t, 3, out.GetProcessed())
	require.Empty(t, out.GetPending())
	var actions int
	reasons := map[int32]string{}
	for _, trace := range out.GetTrace() {
		if trace.GetKind() == "ACTION" {
			require.Equal(t, "DELAY", trace.GetAction())
			require.EqualValues(t, 1, trace.GetOrdinal())
			actions++
		}
		if trace.GetKind() == "NODE" && trace.GetReason() != "" {
			reasons[trace.GetOrdinal()] = trace.GetReason()
		}
	}
	require.Equal(t, 1, actions)
	require.Equal(t, "RECOMPUTE_ONLY", reasons[2])
	require.Equal(t, "INCOMPLETE_AGGREGATE", reasons[3])
	var before rulev1.ListRuleExecutionsResponse
	r.owner.call(t, http.MethodGet, "/api/v1/ruleExecutions", nil).decodePrivate(t, &before)
	require.Empty(t, before.GetRuleExecutions())
}

func (r *p3Rule) firstAggregate(t *testing.T, sensor string) *rulev1.RuleExecution {
	t.Helper()
	var runs rulev1.ListRuleExecutionsResponse
	r.owner.p3Await(t, "ruleExecutions", &runs, func() bool { return len(runs.GetRuleExecutions()) > 0 })
	require.Len(t, runs.GetRuleExecutions(), 1)
	run := r.execution(t, runs.GetRuleExecutions()[0].GetName())
	require.EqualValues(t, 1, run.GetActionCount())
	require.Equal(t, "AGGREGATE", run.GetSourceKind())
	require.Equal(t, p3ID(t, sensor), run.GetObjectId())
	occurrence, err := idgen.Parse(run.GetRootMid())
	require.NoError(t, err)
	require.Equal(t, idgen.Derive(occurrence, 1).String(), run.GetInputMid())
	return run
}

func (r *p3Rule) correctAggregate(t *testing.T, occurrence string, revision int64) *rulev1.RuleRecomputeTask {
	t.Helper()
	req := &rulev1.RecomputeRuleAggregateRequest{
		BindingId: p3ID(t, r.binding.GetName()), OccurrenceId: occurrence, ExpectedRevision: revision,
		Reason: "核对同毫秒两轮上行截点", RequestId: uuid.NewV4().String(),
	}
	var task, again rulev1.RuleRecomputeTask
	path := r.rule.GetName() + ":recomputeAggregate"
	r.owner.p3Post(t, path, req, &task)
	r.owner.p3Post(t, path, req, &again)
	require.Equal(t, task.GetName(), again.GetName())
	r.owner.p3Await(t, task.GetName(), &task, func() bool {
		switch task.GetState() {
		case rulev1.RuleRecomputeTask_STATE_SUCCEEDED, rulev1.RuleRecomputeTask_STATE_CANCELED, rulev1.RuleRecomputeTask_STATE_FAILED:
			return true
		default:
			return false
		}
	})
	require.Equal(t, rulev1.RuleRecomputeTask_STATE_SUCCEEDED, task.GetState(), "更正任务状态码 %d", task.GetError().GetCode())
	require.EqualValues(t, 100, task.GetProgressPercent())
	require.EqualValues(t, 2, task.GetResultRevision())
	require.Equal(t, "users/"+r.owner.p3User(t), task.GetCreator())
	return &task
}

func (r *p3Rule) checkDifference(t *testing.T, task *rulev1.RuleRecomputeTask, sensor string, changed bool) {
	t.Helper()
	var page rulev1.ListRuleRecomputeDifferencesResponse
	r.owner.call(t, http.MethodGet, "/api/v1/"+task.GetName()+"/differences", nil).decodePrivate(t, &page)
	require.Empty(t, page.GetNextPageToken())
	diffs := page.GetRuleRecomputeDifferences()
	require.EqualValues(t, len(diffs), task.GetDifferenceCount())
	if !changed {
		require.Empty(t, diffs)
		return
	}
	require.Len(t, diffs, 1)
	d := diffs[0]
	require.Equal(t, p3ID(t, sensor), d.GetDeviceId())
	require.EqualValues(t, 2, d.GetRevision())
	require.Equal(t, 7.0, d.GetPrevious().GetDoubleValue())
	require.Equal(t, 11.0, d.GetCurrent().GetDoubleValue())
	require.EqualValues(t, 1, d.GetPreviousCount())
	require.EqualValues(t, 1, d.GetCurrentCount())
	require.Equal(t, "OK", d.GetPreviousQuality())
	require.Equal(t, "OK", d.GetCurrentQuality())
}
