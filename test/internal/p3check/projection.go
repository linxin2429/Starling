package p3check

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"time"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// TemperatureSample 是发送端记录的单设备采样。采样时间、值和设备报文 ID 均先于执行查询取得。
type TemperatureSample struct {
	DeviceMessageID string
	At              time.Time
	Temperature     float64
}

// ProjectedAction 来自同一租户内按规则查询的执行和按执行查询的唯一转发动作。
type ProjectedAction struct {
	Execution *rulev1.RuleExecution
	Action    *rulev1.RuleAction
}

// CheckTemperatures 核对一条只发温度的转发规则。不同输入可乱序完成，位置仍须在组内连续。
// 按设备报文 ID、原始 MID、动作 ID 逐次关联，不按最终的消息顺序推导期望值。
// 结构化错误只给出证据类型和序号，不能输出含票据、回执或原始消息的对象。
func CheckTemperatures(deviceID string, expected []TemperatureSample, logs []*datav1.MessageLog,
	actions []ProjectedAction, deliveries []*rulev1.SubscriptionDelivery,
) error {
	n := len(expected)
	if n == 0 || len(logs) != n || len(actions) != n || len(deliveries) != n || !validUUID(deviceID) {
		return errors.New("设备或温度投影的证据数量不符")
	}
	events, err := sourceEvents(expected, logs)
	if err != nil {
		return err
	}
	records, err := linkedMessages(deviceID, events, actions)
	if err != nil {
		return err
	}
	for i, msg := range deliveries {
		point, found := records[msg.GetMessageId()]
		if !found || msg.GetPosition() != int64(i+1) || !point.matches(msg) {
			return fmt.Errorf("第 %d 个订阅位置与原始投影不符", i+1)
		}
		delete(records, msg.GetMessageId())
	}
	return nil
}

func sourceEvents(expected []TemperatureSample, logs []*datav1.MessageLog) (map[string]TemperatureSample, error) {
	reports := make(map[string]TemperatureSample, len(expected))
	for i, point := range expected {
		_, duplicate := reports[point.DeviceMessageID]
		if point.DeviceMessageID == "" || duplicate || point.At.IsZero() {
			return nil, fmt.Errorf("发送端采样 %d 无效或重复", i+1)
		}
		reports[point.DeviceMessageID] = point
	}
	events := make(map[string]TemperatureSample, len(expected))
	for i, log := range logs {
		point, found := reports[log.GetDeviceMessageId()]
		_, duplicate := events[log.GetMid()]
		if !found || duplicate || !validLog(log) {
			return nil, fmt.Errorf("上行报文 %d 缺少唯一的正常温度采样", i+1)
		}
		events[log.GetMid()] = point
		delete(reports, log.GetDeviceMessageId())
	}
	return events, nil
}

func linkedMessages(deviceID string, events map[string]TemperatureSample,
	actions []ProjectedAction,
) (map[string]TemperatureSample, error) {
	records := make(map[string]TemperatureSample, len(actions))
	seen := make(map[string]bool, len(actions))
	for i, line := range actions {
		key, ok := line.match(deviceID)
		mid := line.Execution.GetInputMid()
		point, found := events[mid]
		_, duplicate := records[key]
		name := line.Execution.GetName()
		if !ok || !found || duplicate || seen[name] {
			return nil, fmt.Errorf("转发动作 %d 与来源不符或重复", i+1)
		}
		records[key] = point
		seen[name] = true
		delete(events, mid)
	}
	return records, nil
}

func validUUID(s string) bool {
	id, err := idgen.Parse(s)
	return err == nil && id.Version() == 7 && id.String() == s
}

func validLog(m *datav1.MessageLog) bool {
	return validUUID(m.GetMid()) && m.GetCode() == 200 && m.GetMethod() == "thing.property.post" &&
		!m.GetDuplicate() && !m.GetSimulated() && m.GetEventCount() == 1 && m.GetDroppedCount() == 0
}

func (line ProjectedAction) match(device string) (string, bool) {
	e, a := line.Execution, line.Action
	id, ok := strings.CutPrefix(a.GetName(), e.GetName()+"/actions/")
	run, valid := strings.CutPrefix(e.GetName(), "ruleExecutions/")
	return id, ok && validUUID(id) && valid && validUUID(run) &&
		e.GetObjectType() == "DEVICE" && e.GetObjectId() == device && e.GetInputMid() == e.GetRootMid() &&
		e.GetSourceKind() == "PROPERTY" && e.GetActionCount() == 1 && e.GetStatus() == "SUCCEEDED" &&
		a.GetNodeId() == "send" && a.GetStatus() == "SUCCEEDED"
}

func (s TemperatureSample) matches(m *rulev1.SubscriptionDelivery) bool {
	var fields map[string]*float64
	return m.GetContentType() == "application/json" && m.GetEventTime().IsValid() &&
		m.GetEventTime().AsTime().Equal(s.At) &&
		json.Unmarshal(m.GetPayload(), &fields) == nil &&
		len(fields) == 1 && fields["temp"] != nil && *fields["temp"] == s.Temperature
}
