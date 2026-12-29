package mq

import (
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// 从 TEST-37 的真实二进制样例读取，使用实际的 ce-type 查找并验证载荷。
func TestP4Request(t *testing.T) {
	t.Parallel()
	event := validatedEventSample(t, CETypeRequestReceived, &eventv1.DeviceEvent{})
	request := event.GetRequest()
	require.NotNil(t, request)
	require.Contains(t, string(request.GetParams()), "9007199254740993")
	require.NotEmpty(t, event.GetGatewayId())
	request.DeviceMessageId = ""
	require.Error(t, protovalidate.Validate(event))
	request.Topic = "/ota/device/inform/sensor01/device01"
	require.Error(t, protovalidate.Validate(event))
	request.WantAck = false
	require.NoError(t, protovalidate.Validate(event))
	request.CertificateFingerprint = strings.Repeat("a", 64)
	require.Error(t, protovalidate.Validate(event))
	request.Topic, request.DeviceMessageId = "/sys/sensor01/device01/thing/cert/renew", "req-2"
	request.Params = make([]byte, 256<<10)
	require.NoError(t, protovalidate.Validate(event))
	request.Params = append(request.Params, 0)
	require.Error(t, protovalidate.Validate(event))
	request.Params = []byte("{}")
	request.CertificateFingerprint = strings.Repeat("A", 64)
	require.Error(t, protovalidate.Validate(event))
}

func TestP4Log(t *testing.T) {
	t.Parallel()
	event := validatedEventSample(t, CETypeLogReported, &eventv1.DeviceEvent{})
	logs := event.GetLog()
	require.Len(t, logs.GetEntries(), 2)
	entry := logs.GetEntries()[0]
	logs.Entries = nil
	require.Error(t, protovalidate.Validate(event))
	for range 40 {
		logs.Entries = append(logs.Entries, entry)
	}
	entry.Content = strings.Repeat("温", 1365) + "1"
	require.NoError(t, protovalidate.Validate(event))
	entry.Content += "2"
	require.Error(t, protovalidate.Validate(event))
	entry.Content = "ok"
	entry.Level = 0
	require.Error(t, protovalidate.Validate(event))
	entry.Level = eventv1.DeviceLogLevel_DEVICE_LOG_LEVEL_DEBUG
	logs.Entries = append(logs.Entries, entry)
	require.Error(t, protovalidate.Validate(event))
}

func TestP4JobExecution(t *testing.T) {
	t.Parallel()
	event := validatedEventSample(t, CETypeJobExecutionRecorded, &eventv1.DeviceEvent{})
	job := event.GetJobExecution()
	require.NotNil(t, job)
	require.Equal(t, idgen.Derive(uuid.MustParse(job.GetExecutionId()), 1).String(), event.GetMid())
	require.Equal(t, new(int32(0)), job.Progress)
	job.Attempt = 7
	require.Error(t, protovalidate.Validate(event))
	job.Attempt = 1
	job.Progress = new(int32(101))
	require.Error(t, protovalidate.Validate(event))
	job.Progress = nil
	require.NoError(t, protovalidate.Validate(event))
	job.CommandMid = event.GetMid()
	require.Error(t, protovalidate.Validate(event))
	job.Type = eventv1.JobExecutionRecord_TYPE_PROPERTY_SET
	require.NoError(t, protovalidate.Validate(event))
	job.Progress = new(int32(0))
	require.Error(t, protovalidate.Validate(event))
	job.Progress, job.State = nil, 2 // 进行中不能归档。
	require.Error(t, protovalidate.Validate(event))
}

func TestP4OtaModule(t *testing.T) {
	t.Parallel()
	event := validatedEventSample(t, CETypeOTAModuleRecorded, &eventv1.DeviceEvent{})
	record := event.GetOtaModule()
	require.NotNil(t, record)
	record.Attempt = 0
	require.Error(t, protovalidate.Validate(event))
	record.Result = 0
	require.Error(t, protovalidate.Validate(event))
	record.ExecutionId, record.JobId, record.TargetVersion, record.PreviousVersion = "", "", "", ""
	require.NoError(t, protovalidate.Validate(event), "首次版本上报没有前一版本或升级占用")
	record.Revision = 0
	require.Error(t, protovalidate.Validate(event))
}

func TestP4PayloadConsistency(t *testing.T) {
	t.Parallel()
	for _, typ := range []string{CETypeRequestReceived, CETypeLogReported, CETypeJobExecutionRecorded, CETypeOTAModuleRecorded} {
		event := validatedEventSample(t, typ, &eventv1.DeviceEvent{})
		event.Simulated = true
		if typ == CETypeLogReported || typ == CETypeRequestReceived {
			require.NoError(t, protovalidate.Validate(event))
		} else {
			require.Error(t, protovalidate.Validate(event))
		}
		event.Simulated = false
		originalType := event.GetType()
		event.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY
		require.Error(t, protovalidate.Validate(event))
		event.Type, event.Payload = originalType, nil
		require.Error(t, protovalidate.Validate(event))
	}
}

// 格式 1 仍须可读。格式 2 通过下标关联不同产品的输出，不能越过身份表。
func TestP4ProcessingPlan(t *testing.T) {
	t.Parallel()
	plan := &eventv1.ProcessingPlan{
		FormatVersion: 1, SourceEpoch: tenantA.String(), SourcePartition: new(int32(0)), SourceSeq: 1,
		Mid: productA.String(), Phase: "ingress", EnvelopeDigest: make([]byte, 32),
		TenantId: tenantA.String(), ProductId: productA.String(), LateThreshold: durationpb.New(time.Minute),
		Disposition: eventv1.ProcessingPlan_DISPOSITION_DECIDED,
		Outputs: []*eventv1.ProcessingPlan_Output{{
			Subject: EventSubject(0, EventTypeProp, tenantA, productA), Body: []byte{1}, Digest: make([]byte, 32),
		}},
	}
	require.NoError(t, protovalidate.Validate(plan))
	plan.FormatVersion = 2
	require.Error(t, protovalidate.Validate(plan))
	for i := range uint32(51) {
		product := idgen.Derive(productA, i)
		plan.Subjects = append(plan.Subjects, &eventv1.ProcessingPlan_Subject{
			DeviceId: idgen.Derive(tenantA, i).String(), ProductId: product.String(), ModelVersion: 1,
			ProductRevision: 10, LateThreshold: durationpb.New(time.Second),
		})
		if i > 0 {
			plan.Outputs = append(plan.Outputs, &eventv1.ProcessingPlan_Output{
				Subject: EventSubject(0, EventTypeProp, tenantA, product), Body: []byte{2}, Digest: make([]byte, 32),
				SubjectIndex: int32(i),
			})
		}
	}
	require.NoError(t, protovalidate.Validate(plan))
	b, err := proto.Marshal(plan)
	require.NoError(t, err)
	var saved eventv1.ProcessingPlan
	require.NoError(t, proto.Unmarshal(b, &saved))
	require.True(t, proto.Equal(plan, &saved))
	plan.FormatVersion = 1
	require.Error(t, protovalidate.Validate(plan))
	plan.FormatVersion = 2
	first := plan.Subjects[0].GetDeviceId()
	plan.Subjects[0].DeviceId = strings.ToUpper(plan.Subjects[1].GetDeviceId())
	require.Error(t, protovalidate.Validate(plan))
	plan.Subjects[0].DeviceId = first
	plan.Subjects = append(plan.Subjects, plan.Subjects[0])
	require.Error(t, protovalidate.Validate(plan))
	plan.Subjects = plan.Subjects[:50]
	require.Error(t, protovalidate.Validate(plan))
}
