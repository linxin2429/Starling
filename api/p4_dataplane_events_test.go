package api_test

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
)

// p4DataPlaneSamples 固定四种 EVENTS 消息以及重算任务的步骤和进度（TEST-37）。
func p4DataPlaneSamples() map[string]eventSample {
	const jobID = "019f0000-0000-7000-8000-00000000000e"
	base := func(mid string, typ eventv1.DeviceEventType) *eventv1.DeviceEvent {
		return &eventv1.DeviceEvent{
			Mid: mid, Type: typ, TenantId: sampleTenantID, ProductId: sampleProductID,
			DeviceId: sampleDeviceID, EventTime: timestamppb.New(sampleTime), ReceiveTime: timestamppb.New(sampleTime),
		}
	}

	request := base(sampleInputID, eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REQUEST)
	request.GatewayId = sampleRouteID
	request.Payload = &eventv1.DeviceEvent_Request{Request: &eventv1.DeviceRequest{
		Topic: "/sys/sensor01/device01/thing/job/update", Method: "thing.job.update", DeviceMessageId: "req-01",
		Params: []byte(`{"jobId":"` + jobID + `","attempt":1,"status":"FAILED","progress":0,` +
			`"statusDetails":{"reading":9007199254740993}}`),
		WantAck: true, Node: "mqtt-1", ConnectionId: "gateway01#3", Epoch: 3,
	}}

	logs := base(sampleEventID, eventv1.DeviceEventType_DEVICE_EVENT_TYPE_LOG)
	logs.Payload = &eventv1.DeviceEvent_Log{Log: &eventv1.DeviceLogReport{
		Entries: []*eventv1.DeviceLogEntry{{
			Time: timestamppb.New(sampleTime), Level: eventv1.DeviceLogLevel_DEVICE_LOG_LEVEL_INFO,
			Module: "thermostat", Code: "I001", TraceId: "abc-1", Content: "开始温度采集",
		}, {
			Time: timestamppb.New(sampleTime.Add(time.Millisecond)), TimeCorrected: true,
			Level: eventv1.DeviceLogLevel_DEVICE_LOG_LEVEL_WARN, Content: "设备时钟尚未同步",
		}},
	}}

	// mid 由 idgen.Derive(sampleExecutionID, 1) 派生，pkg/mq 的样例测试独立复核。
	job := base("019f0000-0000-7c91-b2cc-0e56bb86f2e1", eventv1.DeviceEventType_DEVICE_EVENT_TYPE_JOB_EXECUTION)
	job.Payload = &eventv1.DeviceEvent_JobExecution{JobExecution: &eventv1.JobExecutionRecord{
		JobId: jobID, ExecutionId: sampleExecutionID, Attempt: 1, Type: eventv1.JobExecutionRecord_TYPE_MESSAGE,
		State: eventv1.JobExecutionRecord_STATE_FAILED, Progress: new(int32(0)), ErrorReason: "DEVICE_FAILED",
		CreateTime: timestamppb.New(sampleTime.Add(-time.Hour)), StartTime: timestamppb.New(sampleTime.Add(-time.Minute)),
		EndTime: timestamppb.New(sampleTime),
	}}

	ota := base(sampleVersionID, eventv1.DeviceEventType_DEVICE_EVENT_TYPE_OTA_MODULE)
	ota.Payload = &eventv1.DeviceEvent_OtaModule{OtaModule: &eventv1.OtaModuleRecord{
		Module: "default", Revision: 11, Version: "1.3.0", PreviousVersion: "1.2.0",
		JobId: "019f0000-0000-7000-8000-00000000000f", ExecutionId: "019f0000-0000-7000-8000-000000000010",
		Attempt: 2, TargetVersion: "1.3.0", Result: eventv1.OtaModuleRecord_RESULT_SUCCEEDED,
	}}
	return map[string]eventSample{
		"iot.device.request.received.v1":            fixedSample(request),
		"iot.device.log.reported.v1":                fixedSample(logs),
		"iot.command.job_execution.recorded.v1":     fixedSample(job),
		"iot.ota.module.recorded.v1":                fixedSample(ota),
		"iot.data.message_replay.step_scheduled.v1": taskStepSample("message_replay"),
		"iot.data.message_replay.task_updated.v1":   taskUpdateSample("data", "message_replay", "messageReplayTasks"),
	}
}
