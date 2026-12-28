package engine

import (
	"strings"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

// Components 返回普通北向调用者可见的版本化目录；托管专用能力显式标注不可发布。
func Components() []*rulev1.RuleComponent {
	list := re.Components(re.Capabilities{})
	out := make([]*rulev1.RuleComponent, 0, len(list))
	for _, c := range list {
		name := strings.ReplaceAll(strings.ToLower(c.Kind), "_", "-")
		out = append(out, &rulev1.RuleComponent{
			Name: "ruleComponents/" + name, Kind: c.Kind, Version: ordinal(c.Version), Description: c.Description,
			Exits: c.Exits, Permissions: c.Permissions, Stateful: c.Stateful, Effect: c.Effect, Fixture: c.Fixture,
			Available: c.Available, Reason: c.Reason, Platforms: []string{"CLOUD"}, Cost: 1,
		})
	}
	return out
}
