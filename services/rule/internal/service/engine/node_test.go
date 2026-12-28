package engine

import (
	"fmt"
	"strings"
	"testing"
	"time"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

func TestNodeMapping(t *testing.T) {
	var d decoder
	examples := []string{
		`"branch":{"mode":"MODE_FIRST","cases":[{"id":"a","when":"true","next":"hot"}],"otherwise":"cold"}`,
		`"fork":{"joinId":"merge","paths":[{"id":"a","next":"hot"},{"id":"b","next":"cold"}]}`,
		`"join":{"sourceId":"fan","mode":"MODE_EACH","timeout":"15s","next":"exit"}`,
		`"map":{"outputs":[{"key":"n","type":"TYPE_INT","literal":{"intValue":"42"}}],"next":"exit"}`,
		fmt.Sprintf(`"transform":{"script":"node","digest":"%s","inputs":[
   {"key":"x","type":"TYPE_INT","expression":"params.val"}],
   "outputs":[{"key":"result","type":"TYPE_DOUBLE"}],"timeout":"5s","next":"exit"}`, strings.Repeat("a", 64)),
		`"stop":{"reason":"done"}`,
	}
	got := make([]re.Node, 0, len(examples))
	for _, config := range examples {
		var v rulev1.RuleNode
		wire(t, &v, `{"id":"node","version":1,`+config+`}`)
		if !valid(&v) {
			t.Fatalf("invalid node %s", config)
		}
		got = append(got, d.node(&v))
	}
	if d.err != nil || got[0].Branch.Mode != "FIRST" || len(got[1].Fork.Paths) != 2 || got[2].Join.Mode != "EACH" ||
		got[3].Map.Outputs[0].Literal.Int != 42 || got[4].Transform.Outputs["result"].Type != re.Double || got[5].Stop.Reason != "done" {
		t.Fatal(got, d.err)
	}
	var v rulev1.RuleNode
	wire(t, &v, `{"id":"node","version":1,`+examples[4]+`}`)
	v.GetTransform().Script = "other"
	d.node(&v)
	if d.err == nil {
		t.Fatal("unbound script")
	}
	d = decoder{}
	v.GetTransform().Script = "node"
	v.GetTransform().Outputs = append(v.GetTransform().Outputs, v.GetTransform().Outputs[0])
	d.node(&v)
	if d.err == nil {
		t.Fatal("duplicate output")
	}
}

func TestOperatorMapping(t *testing.T) {
	for _, tt := range []struct {
		k    re.Operator
		expr string
	}{
		{re.Hold, `"hold":{"enter":"true","exit":"false","enterFor":"1s","exitFor":"2s","maxGap":"1s","repeatInterval":"90s"}`},
		{re.Quiet, `"quiet":{"when":"true","width":"5s"}`},
		{re.LastInPeriod, `"periodLast":{"when":"true","width":"10s"}`},
		{re.Consecutive, `"consecutive":{"when":"true","count":3,"maxGap":"30s"}`},
		{re.CountIn, `"rollingCount":{"when":"true","count":3,"width":"300s"}`},
		{re.Change, `"change":{"alias":"x","direction":"DIRECTION_BOTH","epsilon":1,"maxGap":"20s"}`},
		{re.Missing, `"missing":{"firstGrace":"60s","missingInterval":"120s"}`},
		{re.Offline, `"offline":{"offlineDuration":"5s"}`},
		{re.SecurityWindow, `"security":{}`},
	} {
		var w rulev1.RuleWindow
		wire(t, &w, `{"onEnter":"enter",`+tt.expr+`}`)
		var d decoder
		out := d.window(&w)
		if !valid(&w) || out.Kind != tt.k || out.Lateness != nil || d.err != nil {
			t.Fatal(tt, out, d.err)
		}
	}
}

func TestActionMapping(t *testing.T) {
	static := func(kind, name string) string {
		return fmt.Sprintf(`%q:{"target":"%s/%s","revision":"3"}`, kind, name, objectID)
	}
	device := func(kind string) string {
		return fmt.Sprintf(`%q:{"method":"send","device":"devices/%s"}`, kind, objectID)
	}
	scene := func(kind string) string {
		prefix := "rules/" + objectID
		return fmt.Sprintf(`%q:{"rule":%q,"binding":"%s/bindings/%s","version":"%s/versions/%s","revision":1}`,
			kind, prefix, prefix, objectID, prefix, objectID)
	}
	for _, tt := range []struct {
		k            re.ActionKind
		target, expr string
	}{
		{re.Notify, objectID, static("notify", "notificationRoutes")},
		{re.Sink, objectID, static("sink", "ruleSinks")},
		{re.Subscription, objectID, static("subscription", "ruleSubscriptions")},
		{re.SetProperty, "current", `"setProperty":{"current":{},"method":"t"}`},
		{re.InvokeService, objectID, device("invokeService")},
		{re.M2M, objectID, device("m2m")},
		{re.PublishTopic, objectID, device("publishTopic")},
		{re.Signal, objectID, fmt.Sprintf(`"alarm":{"policy":"alarmPolicies/%s","revision":2,"signal":"SIGNAL_RAISE"}`, objectID)},
		{re.ManagedSignal, "", `"managedSignal":{"signal":"SIGNAL_CLEAR"}`},
		{re.Delay, "", `"delay":"4s"`},
		{re.CallScene, objectID, scene("callScene")},
		{re.EnableScene, objectID, scene("enableScene")},
		{re.DisableScene, objectID, scene("disableScene")},
	} {
		var v rulev1.RuleActionNode
		wire(t, &v, `{"completion":"COMPLETION_SUCCEEDED","timeout":"6s",`+tt.expr+`}`)
		var d decoder
		a := d.action(&v)
		if !valid(&v) || a.Kind != tt.k || a.Target != tt.target || a.Completion != "SUCCEEDED" ||
			a.Timeout != 6*time.Second || d.err != nil {
			t.Fatal(tt, a, d.err)
		}
	}
}

func TestInvalidNames(t *testing.T) {
	for _, id := range []string{
		"", "abc", "devices/" + objectID + "/extra", "devices/" + strings.ToUpper(objectID),
		"products/" + objectID, "devices/00000000-0000-0000-0000-000000000000",
	} {
		var d decoder
		if d.id("devices", id) != "" || d.err == nil {
			t.Fatal(id)
		}
	}
}
