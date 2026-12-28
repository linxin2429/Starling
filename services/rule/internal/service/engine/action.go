package engine

import (
	"strings"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

func (d *decoder) action(v *rulev1.RuleActionNode) *re.Action {
	a := &re.Action{
		Inputs: d.assignments(v.Inputs), Timeout: v.Timeout.AsDuration(),
		Next: v.Next, OnFailure: v.OnFailure,
	}
	a.Completion = completion(v)
	switch x := v.Effect.(type) {
	case *rulev1.RuleActionNode_SetProperty:
		d.device(a, re.SetProperty, x.SetProperty)
	case *rulev1.RuleActionNode_InvokeService:
		d.device(a, re.InvokeService, x.InvokeService)
	case *rulev1.RuleActionNode_PublishTopic:
		d.device(a, re.PublishTopic, x.PublishTopic)
	case *rulev1.RuleActionNode_M2M:
		d.device(a, re.M2M, x.M2M)
	case *rulev1.RuleActionNode_Notify:
		d.target(a, re.Notify, "notificationRoutes", x.Notify)
	case *rulev1.RuleActionNode_Alarm:
		a.Kind, a.Target, a.Revision = re.Signal, d.id("alarmPolicies", x.Alarm.Policy), x.Alarm.Revision
		a.Signal = strings.TrimPrefix(x.Alarm.Signal.String(), "SIGNAL_")
	case *rulev1.RuleActionNode_ManagedSignal:
		a.Kind, a.Signal = re.ManagedSignal, strings.TrimPrefix(x.ManagedSignal.Signal.String(), "SIGNAL_")
	case *rulev1.RuleActionNode_Delay:
		a.Kind, a.Delay = re.Delay, x.Delay.AsDuration()
	case *rulev1.RuleActionNode_CallScene:
		d.scene(a, re.CallScene, x.CallScene)
	case *rulev1.RuleActionNode_EnableScene:
		d.scene(a, re.EnableScene, x.EnableScene)
	case *rulev1.RuleActionNode_DisableScene:
		d.scene(a, re.DisableScene, x.DisableScene)
	case *rulev1.RuleActionNode_Sink:
		d.target(a, re.Sink, "ruleSinks", x.Sink)
	case *rulev1.RuleActionNode_Subscription:
		d.target(a, re.Subscription, "ruleSubscriptions", x.Subscription)
	default:
		d.invalid()
	}
	return a
}

func (d *decoder) target(a *re.Action, kind re.ActionKind, collection string, v *rulev1.RuleTarget) {
	a.Kind, a.Target, a.Revision = kind, d.id(collection, v.Target), v.Revision
}

func (d *decoder) device(a *re.Action, kind re.ActionKind, v *rulev1.RuleDeviceAction) {
	a.Kind, a.Method = kind, v.Method
	if v.GetCurrent() != nil {
		a.Target = "current"
		return
	}
	a.Target = d.id("devices", v.GetDevice())
}

func (d *decoder) scene(a *re.Action, kind re.ActionKind, v *rulev1.RuleSceneAction) {
	a.Kind, a.Target, a.Revision = kind, d.id("rules", v.Rule), v.Revision
	a.BindingID = d.id(v.Rule+"/bindings", v.Binding)
	a.VersionID = d.id(v.Rule+"/versions", v.Version)
}

func completion(v *rulev1.RuleActionNode) string {
	if v.Completion == nil {
		return ""
	}
	return strings.TrimPrefix(v.GetCompletion().String(), "COMPLETION_")
}
