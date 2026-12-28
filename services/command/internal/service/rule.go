package service

import (
	"context"
	"strings"

	"github.com/google/uuid"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func ruleInput(req *commandv1.IssueRuleCommandRequest) (biz.RuleInput, error) {
	hash, err := rulecommand.Digest(req)
	if err != nil {
		return biz.RuleInput{}, errorx.InvalidField("action", "规则动作或授权不完整").WithCause(err)
	}
	// Digest 已校验所有 ID 为规范 UUID，两个摘要各占 32 B。
	g := req.GetGrant()
	in := biz.RuleInput{
		TenantID: uuid.MustParse(req.GetTenantId()),
		Action: biz.RuleAction{
			RuleID: uuid.MustParse(req.GetRuleId()), VersionID: uuid.MustParse(req.GetVersionId()),
			ActionID: uuid.MustParse(req.GetActionId()),
			IssuedAt: req.GetIssueTime().AsTime(), ExpireAt: req.GetExpireTime().AsTime(),
			RootMID: uuid.MustParse(req.GetRootMid()), CausationMID: uuid.MustParse(req.GetCausationMid()),
			Hop: req.GetHop(),
			Grant: biz.RuleGrant{
				AuthorizerID: uuid.MustParse(g.GetAuthorizerId()), RequiredPermissions: g.GetRequiredPermissions(),
				TenantEpoch: g.GetTenantEpoch(), PrincipalEpoch: g.GetPrincipalEpoch(), GrantEpoch: g.GetGrantEpoch(),
				MembershipDigest: [32]byte(g.GetMembershipDigest()), TargetPolicyRevision: g.GetTargetPolicyRevision(),
				TargetPolicyDigest: [32]byte(g.GetTargetPolicyDigest()), ProductID: uuid.MustParse(g.GetProductId()),
				ModelVersion: g.GetModelVersion(), ScriptVersion: g.GetScriptVersion(),
			},
		},
	}
	in.DeviceID = uuid.MustParse(req.GetDeviceId())
	in.Request = biz.Request{Method: "IssueRuleCommand", ID: uuid.MustParse(req.GetRequestId()), Hash: hash}
	switch a := req.GetAction().(type) {
	case *commandv1.IssueRuleCommandRequest_Set:
		in.Kind, in.TTL = biz.Set, a.Set.GetTtl().AsDuration()
		in.Properties, err = setProperties(a.Set.GetProperties())
	case *commandv1.IssueRuleCommandRequest_Invoke:
		in.Kind, in.TTL = biz.Invoke, a.Invoke.GetTtl().AsDuration()
		in.ServiceID, in.Timeout = a.Invoke.GetServiceId(), a.Invoke.GetTimeout().AsDuration()
		in.Params, err = invokeParams(a.Invoke.GetParams())
	case *commandv1.IssueRuleCommandRequest_Message:
		in.Kind, in.TTL = biz.Custom, a.Message.GetTtl().AsDuration()
		in.Path, in.Payload, in.QoS = a.Message.GetPath(), a.Message.GetPayload(), a.Message.Qos
	}
	return in, err
}

// IssueRuleCommand 对原规则动作按跨月映射幂等接管，已提交错误由响应中的状态表达。
func (s *Service) IssueRuleCommand(ctx context.Context, req *commandv1.IssueRuleCommandRequest,
) (*commandv1.IssueRuleCommandResponse, error) {
	in, err := ruleInput(req)
	if err != nil {
		return nil, err
	}
	c, err := s.use.IssueRuleCommand(ctx, in)
	if err != nil {
		return nil, err
	}
	snapshot := ruleSnapshot(c)
	return &commandv1.IssueRuleCommandResponse{
		CommandMid: snapshot.GetCommandMid(), Revision: snapshot.GetRevision(), State: snapshot.GetState(),
		ErrorReason: snapshot.GetErrorReason(), DeliveryUnconfirmed: snapshot.GetDeliveryUnconfirmed(),
		TerminalRevision: snapshot.TerminalRevision, DeviceId: snapshot.GetDeviceId(),
		VersionId:  snapshot.GetVersionId(),
		FinishTime: snapshot.GetFinishTime(),
		Attempts:   snapshot.GetAttempts(), SentTime: snapshot.GetSentTime(),
		DeliveredTime: snapshot.GetDeliveredTime(),
		Answered:      snapshot.GetAnswered(), CreateTime: snapshot.GetCreateTime(),
	}, nil
}

// GetRuleCommand 只允许通过动作键读取同租户的当前权威记录。
func (s *Service) GetRuleCommand(ctx context.Context, req *commandv1.GetRuleCommandRequest,
) (*commandv1.GetRuleCommandResponse, error) {
	tid, err := idgen.Parse(req.GetTenantId())
	if err != nil || tid == uuid.Nil {
		return nil, errorx.InvalidField("tenant_id", "无效租户")
	}
	action, err := idgen.Parse(req.GetActionId())
	if err != nil || action == uuid.Nil {
		return nil, errorx.InvalidField("action_id", "无效动作")
	}
	c, err := s.use.GetRuleCommand(ctx, tid, action)
	if err != nil {
		return nil, err
	}
	return ruleSnapshot(c), nil
}

func ruleSnapshot(c biz.Command) *commandv1.GetRuleCommandResponse {
	snapshot := &commandv1.GetRuleCommandResponse{
		CommandMid: c.ID.String(), Revision: c.Revision,
		State:       commandv1.Command_State(commandv1.Command_State_value["STATE_"+strings.ToUpper(string(c.State))]),
		ErrorReason: c.ErrorReason, DeliveryUnconfirmed: c.DeliveryUnconfirmed(), DeviceId: c.DeviceID.String(),
		VersionId: c.Rule.VersionID.String(), FinishTime: stamp(c.FinishedAt),
		Attempts: count(c.Attempts), SentTime: stamp(c.SentAt), DeliveredTime: stamp(c.DeliveredAt),
		Answered: c.ReplyCode > 0, CreateTime: stamp(c.CreatedAt),
	}
	if c.TerminalRevision > 0 {
		snapshot.TerminalRevision = new(c.TerminalRevision)
	}
	return snapshot
}
