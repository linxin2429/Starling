package engine

import (
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

const maxDefinition = 64 << 10

// ParseDefinition 对独立 JSON 材料拒绝重复键、未知字段和同一 oneof 的多次赋值。
func ParseDefinition(data []byte) (re.Definition, error) {
	if len(data) > maxDefinition {
		return re.Definition{}, re.ErrBudget
	}
	var wire rulev1.RuleDefinition
	opts := protojson.UnmarshalOptions{RecursionLimit: 32}
	if err := opts.Unmarshal(data, &wire); err != nil {
		return re.Definition{}, re.ErrInvalid
	}
	return Definition(&wire)
}

// Definition 检查固定协议形状，保留分支顺序及可选零值；图、授权模型和参数关系由内核核验。
func Definition(v *rulev1.RuleDefinition) (re.Definition, error) {
	return decodeDefinition(v)
}

// AdvancedDefinition 在第二版原消息上校验版本、能力和未知字段，不经第一版消息中转。
func AdvancedDefinition(v *rulev1.AdvancedRuleDefinition) (re.Definition, error) {
	return decodeDefinition(v)
}

type graphMessage interface {
	proto.Message
	GetFormatVersion() int32
	GetEntryId() string
	GetTrigger() *rulev1.RuleTrigger
	GetParameters() []*rulev1.RuleParameter
	GetReads() []*rulev1.RuleRead
	GetNodes() []*rulev1.RuleNode
	GetGuard() *rulev1.RuleGuard
}

func decodeDefinition(v graphMessage) (re.Definition, error) {
	if proto.Size(v) > maxDefinition {
		return re.Definition{}, re.ErrBudget
	}
	if !valid(v) {
		return re.Definition{}, re.ErrInvalid
	}
	var d decoder
	out := re.Definition{
		FormatVersion: int(v.GetFormatVersion()), EntryID: v.GetEntryId(), Trigger: d.trigger(v.GetTrigger()),
	}
	for _, p := range v.GetParameters() {
		a := re.Parameter{
			Key: p.Key, Type: scalar(p.Type), Unit: p.Unit, Required: p.Required,
			Default: d.optional(p.DefaultValue), Min: d.optional(p.Minimum), Max: d.optional(p.Maximum),
		}
		for _, choice := range p.Choices {
			a.Choices = append(a.Choices, d.value(choice))
		}
		out.Parameters = append(out.Parameters, a)
	}
	for _, r := range v.GetReads() {
		out.Reads = append(out.Reads, d.read(r))
	}
	for _, n := range v.GetNodes() {
		out.Nodes = append(out.Nodes, d.node(n))
	}
	if g := v.GetGuard(); g != nil {
		out.Guard = re.Guard{
			Calendar: calendar(g.Calendar), Cooldown: g.Cooldown.AsDuration(),
			Rate: int(g.GetRuleRatePerSecond()),
		}
	}
	if d.err != nil {
		return re.Definition{}, d.err
	}
	return out, nil
}

func calendar(v *rulev1.RuleCalendar) re.Calendar {
	c := re.Calendar{TimeZone: v.GetTimeZone(), TZDBVersion: v.GetTzdbVersion()}
	for _, p := range v.GetIntervals() {
		c.Intervals = append(c.Intervals, re.Interval{
			Day:   time.Weekday(p.Day),
			Start: int(p.StartMinutes), End: int(p.EndMinutes),
		})
	}
	return c
}

func schedule(v *rulev1.RuleCron) re.CronSpec {
	return re.CronSpec{
		Expression: v.Expression, TimeZone: v.TimeZone,
		TZDBVersion: v.TzdbVersion, MisfirePolicy: v.MisfirePolicy,
	}
}

func (d *decoder) trigger(v *rulev1.RuleTrigger) re.Trigger {
	switch x := v.Source.(type) {
	case *rulev1.RuleTrigger_Property:
		p := x.Property
		return re.Trigger{
			Kind: re.Property, Fields: slices.Clone(p.Fields), Primary: p.Primary,
			Historical: p.Historical,
		}
	case *rulev1.RuleTrigger_EventId:
		return re.Trigger{Kind: re.Event, EventID: x.EventId}
	case *rulev1.RuleTrigger_Status:
		return re.Trigger{Kind: re.Status}
	case *rulev1.RuleTrigger_Command:
		return re.Trigger{Kind: re.Command, Method: x.Command.Method, States: slices.Clone(x.Command.States)}
	case *rulev1.RuleTrigger_RawTopic:
		return re.Trigger{Kind: re.Raw, Topic: x.RawTopic}
	case *rulev1.RuleTrigger_Alarm:
		return re.Trigger{
			Kind: re.Alarm, PolicyID: d.id("alarmPolicies", x.Alarm.Policy),
			States: slices.Clone(x.Alarm.Changes),
		}
	case *rulev1.RuleTrigger_Manual:
		return re.Trigger{Kind: re.Manual}
	case *rulev1.RuleTrigger_Webhook:
		return re.Trigger{Kind: re.Webhook}
	case *rulev1.RuleTrigger_Cron:
		return re.Trigger{Kind: re.Cron, Cron: schedule(x.Cron)}
	case *rulev1.RuleTrigger_Aggregate:
		a := x.Aggregate
		return re.Trigger{Kind: re.Aggregate, Cron: schedule(a.Cron), Aggregate: re.AggregateSpec{
			PropertyID: a.PropertyId, Function: strings.TrimPrefix(a.Operation.String(), "FUNCTION_"),
			Width: a.Width.AsDuration(), MinSamples: a.MinSamples,
		}}
	case *rulev1.RuleTrigger_SecurityKind:
		return re.Trigger{Kind: re.Security, SecurityKind: x.SecurityKind}
	case *rulev1.RuleTrigger_Child:
		return re.Trigger{Kind: re.Child}
	default:
		d.invalid()
		return re.Trigger{}
	}
}

func (d *decoder) read(v *rulev1.RuleRead) re.Read {
	out := re.Read{Alias: v.Alias, Type: scalar(v.Type), Unit: v.Unit}
	switch x := v.Source.(type) {
	case *rulev1.RuleRead_Point:
		out.Kind, out.Path, out.Tolerance = re.Point, x.Point.PropertyId, duration(x.Point.Tolerance)
	case *rulev1.RuleRead_Latest:
		out.Kind, out.Path = re.Latest, x.Latest.PropertyId
		out.DeviceID, out.MaxAge = d.id("devices", x.Latest.Device), x.Latest.MaxAge.AsDuration()
	case *rulev1.RuleRead_Period:
		out.Kind, out.Calendar = re.Period, calendar(x.Period)
	case *rulev1.RuleRead_Output:
		out.Kind, out.Path = re.Output, x.Output
	default:
		d.invalid()
	}
	return out
}
