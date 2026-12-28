package workflow

import (
	"maps"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func freezeCommand(a *wf.Action, targets rulecommand.Targets) error {
	d := a.Dispatch
	issue, expire := a.View.CreatedAt.UTC(), d.Deadline.UTC()
	ttl := expire.Sub(issue)
	if !a.CommandWindowOpen(issue) {
		return corrupt()
	}
	choice, err := commandSelection(a)
	if err != nil {
		return err
	}
	cat, err := targets.Compile()
	if err != nil {
		return err
	}
	approval, err := cat.Check(choice)
	if err != nil {
		return err
	}
	grant, err := freezePermit(a, choice, approval, cat.Revision())
	if err != nil {
		return err
	}
	req := &commandv1.IssueRuleCommandRequest{
		TenantId: d.TenantID, RuleId: d.RuleID, VersionId: d.VersionID, ActionId: d.ActionID, RequestId: d.RequestID,
		DeviceId: d.DestinationID, IssueTime: timestamppb.New(issue), ExpireTime: timestamppb.New(expire),
		RootMid:      d.RootMID,
		CausationMid: d.CausationMID, Hop: d.Hop, Grant: grant,
	}
	if err := commandBody(req, a, ttl, approval.VerifyKey); err != nil {
		return err
	}
	sum, err := rulecommand.Digest(req)
	if err != nil {
		return err
	}
	a.RequestHash = sum[:]
	a.Wire, err = proto.MarshalOptions{Deterministic: true}.Marshal(req)
	return err
}

func commandSelection(a *wf.Action) (rulecommand.Selection, error) {
	d := a.Dispatch
	q := rulecommand.Selection{TenantID: d.TenantID}
	if d.DeviceID == d.DestinationID && d.MembershipSegmentID != "" {
		q.ProductID, q.ModelVersion, q.ScriptVersion = d.ProductID, a.ModelVersion, a.ScriptVersion
	}
	for _, m := range d.Members {
		if m.Role == "TARGET" && m.DeviceID == d.DestinationID && m.MembershipSegmentID != "" {
			q.ProductID, q.ModelVersion, q.ScriptVersion = m.ProductID, m.ModelVersion, m.ScriptVersion
		}
	}
	if q.ProductID == "" {
		return q, denied()
	}
	switch a.Intent.Kind {
	case ruleengine.SetProperty:
		q.Kind = "set"
		q.Identifiers = slices.Sorted(maps.Keys(a.Intent.Inputs))
	case ruleengine.InvokeService:
		q.Kind = "invoke"
		q.Identifiers = []string{a.Intent.Method}
	case ruleengine.PublishTopic, ruleengine.M2M:
		q.Kind = "message"
		q.Identifiers = []string{a.Intent.Method}
	default:
		return q, corrupt()
	}
	return q, nil
}

func freezePermit(
	a *wf.Action, q rulecommand.Selection, approval rulecommand.Approval, revision int64,
) (*commandv1.RuleCommandGrant, error) {
	d := a.Dispatch
	digest, err := checksum(d.Members)
	if err != nil {
		return nil, err
	}
	g := d.Grant
	g.Permissions = slices.Clone(g.Permissions)
	slices.Sort(g.Permissions)
	g.Permissions = slices.Compact(g.Permissions)
	a.Permit = wf.CommandPermit{
		Grant: g, ProductID: q.ProductID, ModelVersion: q.ModelVersion, ScriptVersion: q.ScriptVersion,
		MembershipDigest: digest[:], TargetPolicyRevision: revision, TargetPolicyDigest: approval.Digest[:],
	}
	return &commandv1.RuleCommandGrant{
		AuthorizerId: g.AuthorizerID, TenantEpoch: g.TenantEpoch, PrincipalEpoch: g.PrincipalEpoch,
		GrantEpoch:          g.GrantEpoch,
		RequiredPermissions: g.Permissions, MembershipDigest: digest[:], TargetPolicyRevision: revision,
		TargetPolicyDigest: approval.Digest[:],
		ProductId:          q.ProductID, ModelVersion: q.ModelVersion, ScriptVersion: q.ScriptVersion,
	}, nil
}

func commandBody(req *commandv1.IssueRuleCommandRequest, a *wf.Action, ttl time.Duration, verifyKey bool) error {
	switch a.Intent.Kind {
	case ruleengine.SetProperty:
		values, err := commandValues(a.Intent.Inputs)
		if err != nil {
			return err
		}
		req.Action = &commandv1.IssueRuleCommandRequest_Set{Set: &commandv1.RuleSet{
			Properties: values, Ttl: durationpb.New(ttl),
		}}
	case ruleengine.InvokeService:
		values, err := commandValues(a.Intent.Inputs)
		if err != nil {
			return err
		}
		invoke := &commandv1.RuleInvoke{ServiceId: a.Intent.Method, Params: values}
		freezeInvokeDuration(invoke, a.Synchronous, ttl)
		req.Action = &commandv1.IssueRuleCommandRequest_Invoke{Invoke: invoke}
	default:
		payload := a.Dispatch.Payload
		if verifyKey {
			values := maps.Clone(a.Intent.Inputs)
			if values == nil {
				values = map[string]ruleengine.Value{}
			}
			if _, ok := values["action_id"]; ok {
				return corrupt()
			}
			values["action_id"] = ruleengine.Value{Type: ruleengine.Text, Text: a.Dispatch.ActionID}
			var err error
			payload, err = wf.MarshalValues(values)
			if err != nil {
				return err
			}
		}
		req.Action = &commandv1.IssueRuleCommandRequest_Message{Message: &commandv1.RuleMessage{
			Path: a.Intent.Method, Payload: payload, Ttl: durationpb.New(ttl),
		}}
	}
	return nil
}

func commandValues(values map[string]ruleengine.Value) (*structpb.Struct, error) {
	out := make(map[string]any, len(values))
	for key, v := range values {
		if !v.Valid() {
			return nil, corrupt()
		}
		switch v.Type {
		case ruleengine.Text:
			out[key] = v.Text
		case ruleengine.Bool:
			out[key] = v.Bool
		case ruleengine.Int, ruleengine.Enum, ruleengine.Date:
			if v.Int < -(1<<53-1) || v.Int > 1<<53-1 {
				out[key] = strconv.FormatInt(v.Int, 10)
				continue
			}
			out[key] = v.Int
		case ruleengine.Double:
			out[key] = v.Double
		default:
			return nil, corrupt()
		}
	}
	return structpb.NewStruct(out)
}

func freezeInvokeDuration(invoke *commandv1.RuleInvoke, synchronous *bool, ttl time.Duration) {
	if synchronous == nil {
		return
	}
	if *synchronous {
		invoke.Timeout = durationpb.New(5 * time.Second)
	} else {
		invoke.Ttl = durationpb.New(ttl)
	}
}
