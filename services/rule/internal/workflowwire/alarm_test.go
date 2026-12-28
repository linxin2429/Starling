package workflowwire

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/anypb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

func TestAlarmProjection(t *testing.T) {
	d := &eventv1.DomainEvent{
		Id: uid(), Type: "alarm.instance.changed", Source: "alarm", TenantId: uid(),
		AggregateType: "instance", AggregateId: uid(), AggregateVersion: 2, OccurTime: stamp(),
		Actor: &eventv1.Actor{Id: "alarm"},
	}
	c := &alarmv1.InstanceChanged{
		AlarmId: d.AggregateId, Revision: 2, PolicyId: uid(), PolicyRevision: 1, Mid: uid(),
		AlarmChangeSeq: 12, Change: "RAISED", Object: &alarmv1.AlarmObject{Target: &alarmv1.AlarmObject_Platform{
			Platform: &alarmv1.AlarmPlatform{SubjectId: d.TenantId},
		}},
	}
	var err error
	d.Payload, err = anypb.New(c)
	require.NoError(t, err)
	in, err := Alarm(d, nil)
	require.NoError(t, err)
	require.Equal(t, "PLATFORM", in.ObjectType)
	require.NotEmpty(t, in.Raw)
	require.False(t, in.Suppressed)
	c.Change = "DISPLAY_ONLY"
	require.True(t, suppressed(c))
	c.Object = &alarmv1.AlarmObject{}
	d.Payload, err = anypb.New(c)
	require.NoError(t, err)
	_, err = Alarm(d, nil)
	require.Error(t, err)
	d.AggregateVersion++
	_, err = Alarm(d, nil)
	require.Error(t, err)
}

func TestScalarProjection(t *testing.T) {
	fields := map[string]re.Reading{}
	for name, v := range map[string]*eventv1.PropertyValue{
		"i":       {Value: &eventv1.PropertyValue_IntValue{IntValue: 3}},
		"f":       {Value: &eventv1.PropertyValue_DoubleValue{DoubleValue: 2.5}},
		"b":       {Value: &eventv1.PropertyValue_BoolValue{BoolValue: true}},
		"s":       {Value: &eventv1.PropertyValue_StringValue{StringValue: "small"}},
		"obj":     {Value: &eventv1.PropertyValue_JsonValue{JsonValue: `{"v":2}`}},
		"missing": {},
	} {
		require.True(t, Fields(fields, name, re.Reading{Eligible: true}, v))
	}
	require.Equal(t, "INVALID_PROPERTY", fields["missing"].Reason)
	require.Equal(t, int64(2), fields["obj.v"].Value.Int)
	require.Equal(t, "STRUCTURED_VALUE", fields["obj"].Reason)
	require.False(t, Fields(fields, "bad", re.Reading{},
		&eventv1.PropertyValue{Value: &eventv1.PropertyValue_JsonValue{JsonValue: "["}}))
}
