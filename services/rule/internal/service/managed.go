package service

import (
	"context"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type policyInput interface {
	proto.Message
	GetTenantId() string
	GetPolicyId() string
	GetGrantRef() *alarmv1.AlarmGrantRef
}

func policy(
	ctx context.Context,
	in policyInput,
	revision int64,
	spec *alarmv1.AlarmPolicySpec,
) (catalog.Policy, error) {
	var p catalog.Policy
	if _, err := serviceActor(ctx, in.GetTenantId(), "alarm"); err != nil {
		return p, err
	}
	ref := in.GetGrantRef()
	if !validID(in.GetPolicyId()) || !validID(ref.GetGrantId()) || !validID(ref.GetAuthorizerId()) ||
		ref.GetTenantEpoch() <= 0 || ref.GetPrincipalEpoch() <= 0 || ref.GetGrantEpoch() <= 0 || revision <= 0 {
		return p, catalog.ErrDenied
	}
	actor := catalog.Actor{
		TenantID: in.GetTenantId(),
		ID:       ref.GetAuthorizerId(),
		Type:     "USER",
		Direct:   true,
		All:      true,
		Scope:    int32(principal.ScopeAll),
	}
	ch, err := change(ctx, actor, in)
	if err != nil {
		return p, err
	}
	p = catalog.Policy{
		Change: ch, PolicyID: in.GetPolicyId(), Revision: revision,
		Grant: workflow.Grant{
			ID:             ref.GetGrantId(),
			PrincipalType:  "USER",
			AuthorizerID:   actor.ID,
			TenantEpoch:    ref.GetTenantEpoch(),
			PrincipalEpoch: ref.GetPrincipalEpoch(),
			GrantEpoch:     ref.GetGrantEpoch(),
			Permissions:    ref.GetRequiredPermissions(),
			DataScope:      actor.Scope,
		},
	}
	if spec == nil {
		return p, nil
	}
	p.Selector = catalog.Selector{ProductID: spec.GetProductId(), Devices: spec.GetDeviceIds()}
	if spec.GetGroupId() != "" {
		p.Selector.Groups = []string{spec.GetGroupId()}
	}
	p.Draft.Managed = catalog.Managed{
		PolicyID:     p.PolicyID,
		Revision:     p.Revision,
		ModelVersion: spec.GetModelVersion(),
		Platform:     platform(spec.GetPlatform()),
		Dimensions: convert(spec.GetDedupDimensions(), func(v *alarmv1.DedupDimension) workflow.Dimension {
			return workflow.Dimension{Identifier: v.GetIdentifier(), Constant: v.GetConstant()}
		}),
	}
	p.Template, err = template(spec)
	return p, err
}

func platform(v *alarmv1.AlarmPlatform) catalog.Platform {
	return catalog.Platform{Source: v.GetSource(), Kind: v.GetKind(), Scope: v.GetScope(), SubjectID: v.GetSubjectId()}
}

func duration(v *durationpb.Duration) *time.Duration {
	if v == nil {
		return nil
	}
	return new(v.AsDuration())
}

func settings(v *alarmv1.AlarmParameters) catalog.Settings {
	if v == nil {
		return catalog.Settings{}
	}
	return catalog.Settings{
		Threshold: v.Threshold, Recovery: v.ClearThreshold, RaiseAfter: duration(v.GetRaiseAfter()),
		ClearAfter: duration(v.GetClearAfter()), MaxGap: duration(v.GetMaxGap()), Lateness: duration(v.GetLateness()),
		FirstGrace: duration(v.GetFirstGrace()), RepeatAfter: duration(v.GetRepeatAfter()),
	}
}

func template(v *alarmv1.AlarmPolicySpec) (catalog.AlarmTemplate, error) {
	t := catalog.AlarmTemplate{
		Kind: strings.TrimPrefix(
			v.GetKind().String(),
			"ALARM_KIND_",
		),
		Identifier: v.GetIdentifier(),
		Unit:       v.GetUnit(),
		Low:        v.GetLow(),
		ClearEvent: v.GetClearEvent(),
		Base:       settings(v.GetParameters()),
		Conditions: v.GetEventParameters(),
		Overrides:  make(map[string]catalog.Settings),
	}
	if agg := v.GetAggregate(); agg != nil {
		t.Cron = ruleengine.CronSpec{
			Expression:    agg.GetExpression(),
			TimeZone:      agg.GetTimeZone(),
			TZDBVersion:   agg.GetTzdbVersion(),
			MisfirePolicy: "SKIP",
		}
		t.Aggregate = ruleengine.AggregateSpec{
			PropertyID: t.Identifier,
			Function:   agg.GetOperation(),
			Width:      agg.GetWindow().AsDuration(),
			MinSamples: agg.GetMinSamples(),
		}
	}
	for _, o := range v.GetOverrides() {
		if _, ok := t.Overrides[o.GetDeviceId()]; ok || !validID(o.GetDeviceId()) {
			return t, errorx.InvalidField("spec.overrides", "设备覆盖无效或重复")
		}
		t.Overrides[o.GetDeviceId()] = settings(o.GetParameters())
	}
	return t, nil
}

func managed(r catalog.Release, err error) (*rulev1.ManagedRule, error) {
	if err != nil {
		return nil, err
	}
	if len(r.Items) != 1 {
		return nil, catalog.ErrIncomplete
	}
	m := r.Version.Spec.Draft.Managed
	state := "PENDING"
	switch r.State {
	case "FAILED", "CANCELED":
		state = "FAILED"
	case "COMMITTED":
		if r.Sealed {
			state = "ACTIVE"
			if r.Operation == "DISABLE" {
				state = "DISABLED"
			}
		}
	}
	return &rulev1.ManagedRule{
		PolicyId:         m.PolicyID,
		RuleId:           r.Version.RuleID,
		BindingId:        r.Items[0].Binding.ID,
		VersionId:        r.Version.ID,
		ReleaseId:        r.ID,
		Revision:         m.Revision,
		State:            state,
		ExpectedRevision: r.ExpectedRevision,
		ActiveRevision:   r.ActiveRevision,
		EffectiveTime:    stamp(r.EffectiveAt),
	}, nil
}

// UpsertManagedRule 从固定策略生成托管计划，不接收调用方提供的执行图。
func (s *Service) UpsertManagedRule(
	ctx context.Context,
	in *rulev1.UpsertManagedRuleRequest,
) (*rulev1.ManagedRule, error) {
	p, err := policy(ctx, in, in.GetRevision(), in.GetSpec())
	if err != nil {
		return nil, err
	}
	if in.GetSpec() == nil {
		return nil, catalog.ErrIncomplete
	}
	return managed(s.Catalog.Manage(ctx, p))
}

// DisableManagedRule 以更高修订记录停用墓碑，撤回在用发布。
func (s *Service) DisableManagedRule(
	ctx context.Context,
	in *rulev1.DisableManagedRuleRequest,
) (*rulev1.ManagedRule, error) {
	p, err := policy(ctx, in, in.GetRevision(), nil)
	if err != nil {
		return nil, err
	}
	p.Disable = true
	return managed(s.Catalog.Manage(ctx, p))
}

// GetManagedRule 查询指定托管修订，并在生效点之后确认前代已经封存。
func (s *Service) GetManagedRule(ctx context.Context, in *rulev1.GetManagedRuleRequest) (*rulev1.ManagedRule, error) {
	if _, err := serviceActor(ctx, in.GetTenantId(), "alarm"); err != nil {
		return nil, err
	}
	return managed(s.Catalog.Managed(ctx, in.GetTenantId(), in.GetPolicyId(), in.GetRevision()))
}
