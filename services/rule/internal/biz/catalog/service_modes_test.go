package catalog

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

func TestServiceModesUseResolvedTarget(t *testing.T) {
	spec := Spec{
		Models: map[string]Model{
			"source": {Synchronous: map[string]bool{"cool": true}},
			"fan":    {Synchronous: map[string]bool{"cool": false}},
		},
		DeviceProducts: map[string]string{"other": "fan"},
	}
	d := ruleengine.Definition{Nodes: []ruleengine.Node{
		{ID: "local", Action: &ruleengine.Action{Kind: ruleengine.InvokeService, Method: "cool", Target: "current"}},
		{ID: "remote", Action: &ruleengine.Action{Kind: ruleengine.InvokeService, Method: "cool", Target: "other"}},
		{ID: "unknown", Action: &ruleengine.Action{Kind: ruleengine.InvokeService, Method: "absent", Target: "current"}},
		{ID: "unrelated", Action: &ruleengine.Action{Kind: ruleengine.SetProperty, Method: "cool", Target: "other"}},
	}}
	require.Equal(t, map[string]bool{"local": true, "remote": false}, serviceModes(d, spec, "source"))
}
