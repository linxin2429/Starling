package service

import (
	"context"
	"uuid"

	legacy "github.com/google/uuid"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func execution(v workflow.ExecutionView) *rulev1.RuleExecution {
	return &rulev1.RuleExecution{
		Name:            resource("ruleExecutions", v.ID),
		Rule:            ruleName(v.RuleID),
		Binding:         bindingName(v.RuleID, v.BindingID),
		Version:         versionName(v.RuleID, v.VersionID),
		Release:         releaseName(v.RuleID, v.ReleaseID),
		BindingRevision: v.BindingRevision,
		Revision:        v.Revision,
		InputMid:        v.InputMID,
		RootMid:         v.RootMID,
		CausationMid:    v.CausationMID,
		Hop:             v.Hop,
		SourceKind:      v.SourceKind,
		ObjectType:      v.ObjectType,
		ObjectId:        v.ObjectID,
		Status:          v.Status,
		Reason:          v.Reason,
		ArchiveStatus:   v.ArchiveStatus,
		CreateTime:      stamp(v.CreatedAt),
		UpdateTime:      stamp(v.UpdatedAt),
		DeadlineTime:    stamp(v.Deadline),
		CompleteTime:    stamp(v.CompletedAt),
		ActionCount:     count(int64(v.ActionCount)),
		FailedCount:     count(int64(v.FailedCount)),
		Restricted:      v.Restricted,
		Traces:          convert(v.Trace, trace),
	}
}

func action(v workflow.ActionView) *rulev1.RuleAction {
	return &rulev1.RuleAction{
		Name:   resource("ruleExecutions", v.ExecutionID) + "/actions/" + v.ID,
		NodeId: v.NodeID, Kind: v.Kind, StepPath: v.StepPath, Status: v.Status, Reason: v.Reason,
		DownstreamId: v.DownstreamID, Revision: v.Revision, DownstreamRevision: v.DownstreamRevision,
		CreateTime: stamp(v.CreatedAt), UpdateTime: stamp(v.UpdatedAt), DeadlineTime: stamp(v.Deadline),
		CompleteTime: stamp(v.CompletedAt), AcceptTime: stamp(v.AcceptedAt), GateTime: stamp(v.GateSatisfiedAt),
		AttemptCount: count(int64(v.Attempts)), Retryable: v.Retryable, Etag: aip.Etag(v.Revision),
	}
}

// RunRule 以请求首次受理时固定的版本执行一次，重试返回同一执行。
func (s *Service) RunRule(ctx context.Context, in *rulev1.RunRuleRequest) (*rulev1.RuleExecution, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	t := catalog.Trigger{Change: ch, Body: []byte(in.GetInputJson())}
	t.RuleID, err = root(in.GetName(), "rules")
	if err != nil {
		return nil, err
	}
	if in.GetBinding() != "" {
		t.BindingID, err = inRule(in.GetBinding(), t.RuleID, "bindings")
		if err != nil {
			return nil, err
		}
	}
	out, err := s.Catalog.Run(ctx, t)
	if err != nil {
		return nil, err
	}
	return execution(out), nil
}

// TriggerRuleWebhook 仅接受网关核过签名的直接 APP，按来源事件号和内容摘要去重。
func (s *Service) TriggerRuleWebhook(
	ctx context.Context,
	in *rulev1.TriggerRuleWebhookRequest,
) (*rulev1.TriggerRuleWebhookResponse, error) {
	a, err := application(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.admit(ctx, a, "webhook"); err != nil {
		return nil, err
	}
	ch, err := change(ctx, a, in)
	if err != nil {
		return nil, err
	}
	rule, err := root(in.GetName(), "rules")
	if err != nil {
		return nil, err
	}
	event, err := legacy.Parse(in.GetSourceEventId())
	if err != nil || event.Version() != 4 || event.String() != in.GetSourceEventId() {
		return nil, errorx.InvalidField("source_event_id", "原始事件号需要规范的 UUIDv4")
	}
	out, err := s.Catalog.Run(
		ctx,
		catalog.Trigger{Change: ch, RuleID: rule, SourceEventID: event.String(), Body: []byte(in.GetInputJson())},
	)
	if err != nil {
		return nil, err
	}
	return &rulev1.TriggerRuleWebhookResponse{ExecutionId: out.ID}, nil
}

// GetRuleExecution 通过设备范围校验后返回执行摘要。
func (s *Service) GetRuleExecution(
	ctx context.Context,
	in *rulev1.GetRuleExecutionRequest,
) (*rulev1.RuleExecution, error) {
	a, err := s.actor(ctx)
	if err != nil {
		return nil, err
	}
	id, err := root(in.GetName(), "ruleExecutions")
	if err != nil {
		return nil, err
	}
	out, err := s.Catalog.Execution(ctx, a, id)
	if err != nil {
		return nil, err
	}
	return execution(out), nil
}

// GetRuleAction 验证所属执行后读取单个分支。
func (s *Service) GetRuleAction(ctx context.Context, in *rulev1.GetRuleActionRequest) (*rulev1.RuleAction, error) {
	a, err := s.actor(ctx)
	if err != nil {
		return nil, err
	}
	parent, id, err := child(in.GetName(), "ruleExecutions", "actions")
	if err != nil {
		return nil, err
	}
	rows, err := s.Catalog.Actions(ctx, a, workflow.Query{ExecutionID: parent, ActionID: id, Limit: 1})
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 || rows[0].ID != id {
		return nil, errorx.NotFound("RULE_ACTION_NOT_FOUND", "动作不存在")
	}
	return action(rows[0]), nil
}

// RetryRuleAction 复核风险、结果与原始修订后重试同一动作。
func (s *Service) RetryRuleAction(ctx context.Context, in *rulev1.RetryRuleActionRequest) (*rulev1.RuleAction, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return nil, err
	}
	parent, id, err := child(in.GetName(), "ruleExecutions", "actions")
	if err != nil {
		return nil, err
	}
	if ch.RequestID == "" {
		ch.RequestID = uuid.NewV4().String()
	}
	if ch.Expected <= 0 || ch.Reason == "" {
		return nil, errorx.InvalidField("reason", "重试需要原动作版本和操作原因")
	}
	out, err := s.Catalog.Retry(ctx, ch, parent, id)
	if err != nil {
		return nil, err
	}
	return action(out), nil
}
