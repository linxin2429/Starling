package catalog

import (
	"maps"
	"slices"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

func permissions(d Draft, bindings []Binding, op string) []string {
	perms := map[string]bool{}
	managed := d.Managed.PolicyID != ""
	if managed {
		perms["alarm:alarmPolicy:publish"] = true
	} else {
		perms["rule:rule:publish"] = true
	}
	switch op {
	case "ROLLBACK":
		perms["rule:rule:rollback"] = true
	case "DISABLE":
		if !managed {
			return []string{"rule:rule:disable"}
		}
	case "ENABLE":
		perms["rule:rule:enable"] = true
	}
	for bIndex := range bindings {
		b := &bindings[bIndex]
		s := b.Selector
		if len(s.Groups) > 0 {
			perms["device:deviceGroup:read"] = true
		}
		if !s.bound() {
			perms["device:device:read"] = true
		}
	}
	triggerPermissions(perms, d.Definition.Trigger.Kind)
	for rIndex := range d.Definition.Reads {
		r := &d.Definition.Reads[rIndex]
		if r.Kind == ruleengine.Latest {
			perms["product:thingModel:read"] = true
			perms["data:property:read"] = true
			perms["device:device:read"] = true
		}
	}
	for _, n := range d.Definition.Nodes {
		if n.Action != nil {
			actionPermissions(perms, n.Action.Kind)
		}
	}
	return slices.Sorted(maps.Keys(perms))
}

func triggerPermissions(perms map[string]bool, kind ruleengine.Source) {
	switch kind {
	case ruleengine.Property, ruleengine.Aggregate:
		perms["data:property:read"] = true
		perms["product:thingModel:read"] = true
	case ruleengine.Raw:
		perms["data:messageLog:read"] = true
		perms["product:topicClass:read"] = true
		perms["product:thingModel:read"] = true
	case ruleengine.Event:
		perms["data:eventLog:read"] = true
		perms["product:thingModel:read"] = true
	case ruleengine.Status:
		perms["data:statusLog:read"] = true
	case ruleengine.Command:
		perms["command:command:read"] = true
	case ruleengine.Alarm:
		perms["alarm:alarm:read"] = true
	case ruleengine.Security:
		perms["alarm:security:read"] = true
	default:
	}
}

func actionPermissions(perms map[string]bool, kind ruleengine.ActionKind) {
	if isCommand(kind) {
		perms["device:device:read"] = true
		perms["product:thingModel:read"] = true
	}
	switch kind {
	case ruleengine.SetProperty:
		perms["command:property:set"] = true
	case ruleengine.InvokeService:
		perms["command:service:invoke"] = true
	case ruleengine.M2M, ruleengine.PublishTopic:
		perms["command:message:send"] = true
	case ruleengine.Notify:
		perms["notify:route:use"] = true
	case ruleengine.Signal:
		perms["alarm:alarmPolicy:read"] = true
		perms["alarm:alarmPolicy:publish"] = true
		perms["device:device:read"] = true
	case ruleengine.Sink:
		perms["rule:sink:use"] = true
	case ruleengine.Subscription:
		perms["rule:subscription:use"] = true
	case ruleengine.CallScene:
		perms["rule:rule:read"] = true
		perms["rule:rule:run"] = true
	case ruleengine.EnableScene:
		perms["rule:rule:read"] = true
		perms["rule:rule:enable"] = true
	case ruleengine.DisableScene:
		perms["rule:rule:read"] = true
		perms["rule:rule:disable"] = true
	default:
	}
}
