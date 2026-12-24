package data

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func sampleEvent() biz.Event {
	now := time.Unix(1750000000, 0)
	return biz.Event{
		Identity: biz.Identity{TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New()},
		MID:      idgen.New(), EventTime: now, ReceiveTime: now,
		State: &biz.State{Epoch: 23, Node: "node1", Reason: "connect", Online: true, Protocol: 1},
	}
}

type capturedReply struct {
	node string
	msg  *eventv1.DownlinkMessage
}

func (c *capturedReply) Reply(_ context.Context, node string, msg *eventv1.DownlinkMessage) error {
	c.node, c.msg = node, msg
	return nil
}

func TestEncodeEvent(t *testing.T) {
	t.Parallel()
	ev := sampleEvent()
	ev.GatewayID = idgen.New()
	ev.State = nil
	ev.ModelVersion = 1
	for _, v := range []tsl.Value{
		{Type: tsl.TypeInt, Int: 42},
		{Type: tsl.TypeLong, Int: 1 << 50},
		{Type: tsl.TypeDate, Int: 12},
		{Type: tsl.TypeEnum, Int: 3},
		{Type: tsl.TypeFloat, Float: 1.5},
		{Type: tsl.TypeDouble, Float: 3.25},
		{Type: tsl.TypeBool, Bool: true},
		{Type: tsl.TypeText, Text: "hello"},
		{Type: tsl.TypeStruct, JSON: []byte(`{"n":1}`)},
		{Type: tsl.TypeArray, JSON: []byte("[1]")},
	} {
		ev.Points = append(ev.Points, biz.Point{Identifier: "power", Value: v, Time: ev.EventTime})
	}
	event, err := encodeDeviceEvent(&ev, 0)
	require.NoError(t, err)
	require.Equal(t, mq.CETypePropertyReported, event.Type)
	var got eventv1.DeviceEvent
	require.NoError(t, proto.Unmarshal(event.Data, &got))
	require.NoError(t, protovalidate.Validate(&got))
	require.Equal(t, ev.GatewayID.String(), got.GatewayId)
	points := got.GetProperty().GetPoints()
	require.Len(t, points, len(ev.Points))
	require.EqualValues(t, 42, points[0].Value.GetIntValue())
	require.Equal(t, 3.25, points[5].Value.GetDoubleValue())
	require.True(t, points[6].Value.GetBoolValue())
	require.Equal(t, "hello", points[7].Value.GetStringValue())
	require.Equal(t, "[1]", points[9].Value.GetJsonValue())
	ev.Points[0].Value = tsl.Value{}
	_, err = encodeDeviceEvent(&ev, 0)
	require.ErrorIs(t, err, biz.ErrEventInvalid)
	ev.Points = nil
	_, err = encodeDeviceEvent(&ev, 0)
	require.ErrorIs(t, err, biz.ErrEventInvalid)
	ev.Report = &biz.Report{ID: "warn", Level: "alert", ParamsJSON: "{}"}
	event, err = encodeDeviceEvent(&ev, 0)
	require.NoError(t, err)
	require.Equal(t, mq.CETypeEventReported, event.Type)
	ev.Report.ParamsJSON = string([]byte{0xff})
	_, err = encodeDeviceEvent(&ev, 0)
	require.ErrorIs(t, err, biz.ErrEventInvalid)
	ev.Report = nil
	ev.Delivery = &biz.Delivery{CommandMID: idgen.NewString(), Node: "node1", ConnectionID: "device1#5", Epoch: 5}
	event, err = encodeDeviceEvent(&ev, 0)
	require.NoError(t, err)
	require.Equal(t, mq.CETypeCommandDelivered, event.Type)
	require.NoError(t, proto.Unmarshal(event.Data, &got))
	require.NoError(t, protovalidate.Validate(&got))
	require.Zero(t, wireCount(-1))
}

func TestEncodedReportsStayValid(t *testing.T) {
	t.Parallel()
	p := fuzzProduct(t)
	p.Config.Lenient = true
	clk := clock.NewFake(time.Unix(1700000000, 0))
	var fields strings.Builder
	fields.WriteString(`"power":4,"":0,"` + strings.Repeat("x", 200) + `":1`)
	for i := range 504 {
		fmt.Fprintf(&fields, `,"unknown%d":2`, i)
	}
	for _, tc := range []struct{ topic, body string }{
		{"property/get_reply", `{"id":"7","code":200,"data":{` + fields.String() + "}}"},
		{"property/post", `{"id":"7","params":{"":1,"power":4}}`},
		{"batch/post", `{"id":"7","params":{"properties":{"":[{"value":1}],"power":[{"value":4}]}}}`},
		{"property/post", `{"id":"7","params":{"power":3}}`},
	} {
		ports := &fuzzPorts{product: p}
		pipe := biz.NewPipeline(biz.Dependencies{
			Clock: clk, Products: ports, Scripts: ports, Publisher: ports, Notify: ports, Window: ports, Metrics: ports,
		}, 2, 32)
		e := biz.Envelope{
			TenantID: p.Config.TenantID, ProductID: p.Config.ProductID, DeviceID: idgen.New(), MID: idgen.New(),
			Kind: biz.Publish, ProductKey: "Product1", DeviceName: "meter1", Topic: "/sys/Product1/meter1/thing/" + tc.topic,
			ReceiveTime: clk.Now().Add(300 * time.Millisecond), Node: "node-1", ConnectionID: "meter#3", Payload: []byte(tc.body),
			Protocol: 1, QoS: 1,
		}
		for range 2 {
			result := pipe.HandleBatch(t.Context(), []biz.Envelope{e})
			require.NoError(t, result[0].Err)
		}
		require.Len(t, ports.traces, 2)
		n := ports.traces[0].EventCount
		require.Len(t, ports.events, 2*n)
		for i := range n {
			first, err := encodeDeviceEvent(&ports.events[i], 0)
			require.NoError(t, err)
			next, err := encodeDeviceEvent(&ports.events[n+i], 0)
			require.NoError(t, err)
			require.Equal(t, first.Data, next.Data)
			var got eventv1.DeviceEvent
			require.NoError(t, proto.Unmarshal(first.Data, &got))
			require.NoError(t, protovalidate.Validate(&got))
		}
		for i := range ports.traces {
			require.NoError(t, protovalidate.Validate(traceMessage(&ports.traces[i])))
		}
		for _, r := range ports.replies {
			_, err := alink.ParseReply(r.Payload)
			require.NoError(t, err)
			capture := new(capturedReply)
			pub := &Publisher{clock: clk, down: capture}
			pub.Reply(t.Context(), r)
			require.Equal(t, e.Node, capture.node)
			require.NoError(t, protovalidate.Validate(capture.msg))
			require.Equal(t, e.ConnectionID, capture.msg.GetConnectionId())
			require.Equal(t, e.DeviceID.String(), capture.msg.GetDeviceId())
			require.Equal(t, clk.Now().Add(10*time.Second).UTC(), capture.msg.GetExpireTime().AsTime())
		}
	}
}

func TestScriptClientErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ cause, want error }{
		{scriptclient.ErrInvalidArgument, biz.ErrScriptCorrupted},
		{scriptclient.ErrScriptCorrupted, biz.ErrScriptCorrupted},
		{scriptclient.ErrTenantOverloaded, biz.ErrTenantOverloaded},
		{context.DeadlineExceeded, biz.ErrPoolUnavailable},
	} {
		_, err := scriptCall(t.Context(), func(context.Context, scriptclient.ScriptRef, []scriptclient.Input) ([]scriptclient.Output, error) {
			return nil, tc.cause
		}, biz.ScriptRef{}, nil)
		require.ErrorIs(t, err, tc.want)
	}
	for _, tc := range []struct {
		code        alink.Code
		label, want string
	}{
		{200, "", ""},
		{6800, "not_found", "script_missing"},
		{6801, "client_circuit_open", "script_circuit_open"},
		{6801, "circuit_open", "script_circuit_open"},
		{6801, "other", "script_failed"},
		{6802, "", "script_timeout"},
	} {
		require.Equal(t, tc.want, scriptReason(tc.code, tc.label))
	}
}
