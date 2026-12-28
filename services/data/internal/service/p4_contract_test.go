package service

import (
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	processorv1 "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// 日志查询共享设备与时间范围的约束，各自的过滤字段只匹配本类日志。
func TestP4LogRequests(t *testing.T) {
	t.Parallel()
	parent := "devices/" + idgen.NewString()
	start, end := timestamppb.New(time.Unix(1, 0)), timestamppb.New(time.Unix(2, 0))
	device := &datav1.ListDeviceLogsRequest{
		Parent: parent, StartTime: start, EndTime: end, Level: "WARN", Module: "sensor", Code: "W1",
	}
	job := &datav1.ListJobLogsRequest{Parent: parent, StartTime: start, EndTime: end, Job: "jobs/" + idgen.NewString()}
	ota := &datav1.ListOtaLogsRequest{Parent: parent, StartTime: start, EndTime: end, Module: "default"}
	for _, m := range []proto.Message{device, job, ota} {
		require.NoError(t, protovalidate.Validate(m))
	}
	device.Level, job.Job, ota.Module = "trace", parent, "bad/module"
	for _, m := range []proto.Message{device, job, ota} {
		require.Error(t, protovalidate.Validate(m))
	}
	device.Level, job.Job, ota.Module = "", "", ""
	device.EndTime, job.StartTime, ota.PageSize = start, nil, -1
	for _, m := range []proto.Message{device, job, ota} {
		require.Error(t, protovalidate.Validate(m))
	}
}

func TestP4MessageReplayTask(t *testing.T) {
	t.Parallel()
	start := time.Unix(1, 0)
	task := &datav1.MessageReplayTask{
		Product: "products/" + idgen.NewString(), Devices: []string{"devices/" + idgen.NewString()},
		ReceiveStartTime: timestamppb.New(start), ReceiveEndTime: timestamppb.New(start.Add(15 * 24 * time.Hour)),
	}
	request := &datav1.CreateMessageReplayTaskRequest{MessageReplayTask: task}
	require.NoError(t, protovalidate.Validate(request))
	task.ReceiveEndTime = timestamppb.New(start.Add(15*24*time.Hour + time.Nanosecond))
	require.Error(t, protovalidate.Validate(request))
	task.ReceiveEndTime = task.ReceiveStartTime
	require.Error(t, protovalidate.Validate(request))
	task.ReceiveEndTime = timestamppb.New(start.Add(time.Second))
	task.Devices = append(task.Devices, task.Devices[0])
	require.Error(t, protovalidate.Validate(request))
	task.Devices = task.Devices[:1]
	for range 99 {
		task.Devices = append(task.Devices, "devices/"+idgen.NewString())
	}
	require.NoError(t, protovalidate.Validate(request))
	task.Devices = append(task.Devices, "devices/"+idgen.NewString())
	require.Error(t, protovalidate.Validate(request))
}

// data-writer 收取的重算结果不得带实时资格或来源坐标，即使分区号为零。
func TestP4RenderUplink(t *testing.T) {
	t.Parallel()
	item := &processorv1.RenderUplinkRequest_Item{
		Mid: idgen.NewString(), ProductId: idgen.NewString(), DeviceId: idgen.NewString(),
		Topic: "/sys/sensor01/device01/thing/model/up_raw", ReceiveTime: timestamppb.New(time.Unix(1, 0)),
		Payload: make([]byte, 16<<10),
	}
	input := &processorv1.RenderUplinkRequest{TenantId: idgen.NewString()}
	require.Error(t, protovalidate.Validate(input))
	input.Items = append(input.Items, item)
	require.NoError(t, protovalidate.Validate(input))
	item.Payload = append(item.Payload, 1)
	require.Error(t, protovalidate.Validate(input))
	item.Payload = nil
	require.NoError(t, protovalidate.Validate(input))

	point := &eventv1.PropertyPoint{PropertyId: "temperature"}
	prop := &eventv1.PropertyReport{Points: []*eventv1.PropertyPoint{point}}
	result := &processorv1.RenderUplinkResponse_Result{Code: 200, Events: []*eventv1.DeviceEvent{
		{Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY, Payload: &eventv1.DeviceEvent_Property{Property: prop}},
		{Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT, Payload: &eventv1.DeviceEvent_Event{Event: &eventv1.EventReport{EventId: "started"}}},
	}}
	output := &processorv1.RenderUplinkResponse{}
	require.Error(t, protovalidate.Validate(output))
	output.Results = append(output.Results, result)
	require.NoError(t, protovalidate.Validate(output))
	point.RuleEligible = new(bool)
	require.Error(t, protovalidate.Validate(output))
	point.RuleEligible, prop.SourcePartition = nil, new(uint32)
	require.Error(t, protovalidate.Validate(output))
	prop.SourcePartition, prop.SourceSeq = nil, 1
	require.Error(t, protovalidate.Validate(output))
	prop.SourceSeq, result.Code = 0, 501
	require.Error(t, protovalidate.Validate(output))
	result.Events = nil
	require.NoError(t, protovalidate.Validate(output))
}

func TestP4TenantUsage(t *testing.T) {
	t.Parallel()
	batch := &commonv1.BatchGetTenantUsageRequest{}
	require.Error(t, protovalidate.Validate(batch))
	for range 100 {
		batch.TenantIds = append(batch.TenantIds, idgen.NewString())
	}
	require.NoError(t, protovalidate.Validate(batch))
	batch.TenantIds = append(batch.TenantIds, idgen.NewString())
	require.Error(t, protovalidate.Validate(batch))
	batch.TenantIds = []string{batch.TenantIds[0], batch.TenantIds[0]}
	require.Error(t, protovalidate.Validate(batch))
	const key = "devices_per_tenant"
	row := &commonv1.TenantUsage{TenantId: batch.TenantIds[0], Values: map[string]int64{key: 0}}
	response := &commonv1.BatchGetTenantUsageResponse{Usages: []*commonv1.TenantUsage{row}}
	require.NoError(t, protovalidate.Validate(response))
	row.Values[key] = -1
	require.Error(t, protovalidate.Validate(response))
	row.Values = map[string]int64{strings.ToUpper(key): 0}
	require.Error(t, protovalidate.Validate(response))
}
