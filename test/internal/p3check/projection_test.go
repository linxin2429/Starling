package p3check

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type temperatureFixture struct {
	device   string
	samples  []TemperatureSample
	logs     []*datav1.MessageLog
	actions  []ProjectedAction
	messages []*rulev1.SubscriptionDelivery
}

func projectionFixture() temperatureFixture {
	start := time.Date(2026, time.December, 27, 6, 8, 9, 0, time.UTC)
	f := temperatureFixture{device: idgen.NewString()}
	for i := range 3 {
		mid, execution, action := idgen.NewString(), "ruleExecutions/"+idgen.NewString(), idgen.NewString()
		point := TemperatureSample{
			At:          start.Add(time.Duration(i) * time.Second),
			Temperature: 6.5 + float64(i), DeviceMessageID: fmt.Sprintf("m%d", i+1),
		}
		f.samples = append(f.samples, point)
		f.logs = append(f.logs, &datav1.MessageLog{
			DeviceMessageId: point.DeviceMessageID, Mid: mid, Method: "thing.property.post", Code: 200, EventCount: 1,
		})
		f.actions = append(f.actions, ProjectedAction{
			Execution: &rulev1.RuleExecution{
				Name: execution, ObjectType: "DEVICE", ObjectId: f.device,
				InputMid: mid, RootMid: mid, SourceKind: "PROPERTY", ActionCount: 1, Status: "SUCCEEDED",
			},
			Action: &rulev1.RuleAction{Name: execution + "/actions/" + action, NodeId: "send", Status: "SUCCEEDED"},
		})
		f.messages = append(f.messages, &rulev1.SubscriptionDelivery{
			MessageId: action, Position: int64(3 - i), EventTime: timestamppb.New(point.At),
			ContentType: "application/json", Payload: []byte(fmt.Sprintf(`{"temp":%.1f}`, point.Temperature)),
			ReceiptToken: "do-not-show",
		})
	}
	// 第三个输入先完成。报文、执行、消息的返回次序互相独立。
	slices.Reverse(f.messages)
	f.logs[0], f.logs[2] = f.logs[2], f.logs[0]
	f.actions[0], f.actions[1] = f.actions[1], f.actions[0]
	return f
}

func (f temperatureFixture) check() error {
	return CheckTemperatures(f.device, f.samples, f.logs, f.actions, f.messages)
}

func TestProjectionEvidence(t *testing.T) {
	require.NoError(t, projectionFixture().check())
	for name, mutate := range map[string]func(*temperatureFixture){
		"empty":             func(f *temperatureFixture) { *f = temperatureFixture{} },
		"device":            func(f *temperatureFixture) { f.device = idgen.NewString() },
		"missing":           func(f *temperatureFixture) { f.logs = f.logs[:2] },
		"device message id": func(f *temperatureFixture) { f.samples[0].DeviceMessageID = f.samples[1].DeviceMessageID },
		"same mid":          func(f *temperatureFixture) { f.logs[0].Mid = f.logs[1].Mid },
		"noncanonical":      func(f *temperatureFixture) { f.logs[0].Mid = " " + f.logs[0].Mid },
		"unknown":           func(f *temperatureFixture) { f.logs[0].DeviceMessageId = "unknown" },
		"simulated":         func(f *temperatureFixture) { f.logs[0].Simulated = true },
		"duplicate":         func(f *temperatureFixture) { f.logs[0].Duplicate = true },
		"wrong root":        func(f *temperatureFixture) { f.actions[1].Execution.RootMid = idgen.NewString() },
		"same execution":    func(f *temperatureFixture) { f.actions[0] = f.actions[1] },
		"unrelated action":  func(f *temperatureFixture) { f.actions[1].Action = f.actions[0].Action },
		"failure":           func(f *temperatureFixture) { f.actions[1].Action.Status = "FAILED" },
		"missing execution": func(f *temperatureFixture) { f.actions[0].Execution = nil },
		"unknown action":    func(f *temperatureFixture) { f.messages[0].MessageId = idgen.NewString() },
		"wrong sample":      func(f *temperatureFixture) { f.messages[0].Payload = f.messages[1].Payload },
		"same time":         func(f *temperatureFixture) { f.messages[0].EventTime = f.messages[1].EventTime },
		"position gap":      func(f *temperatureFixture) { f.messages[0].Position++ },
		"missing message":   func(f *temperatureFixture) { f.messages[0] = nil },
		"extra field":       func(f *temperatureFixture) { f.messages[0].Payload = []byte(`{"temp":8.5,"seq":3}`) },
		"duplicate key":     func(f *temperatureFixture) { f.messages[0].Payload = []byte(`{"temp":8.5,"temp":8.5}`) },
		"null": func(f *temperatureFixture) {
			f.samples[2].Temperature = 0
			f.messages[0].Payload = []byte(`{"temp":null}`)
		},
		"malformed": func(f *temperatureFixture) { f.messages[0].Payload = []byte("do-not-show") },
	} {
		t.Run(name, func(t *testing.T) {
			f := projectionFixture()
			mutate(&f)
			err := f.check()
			require.Error(t, err)
			require.NotContains(t, err.Error(), "do-not-show")
		})
	}
}
