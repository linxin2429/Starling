package service

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strings"
	"time"

	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// 请求没有落库内容，仍须核对派发给哪个属主。params 的业务校验由对应消费者完成。
func requestToken(r *eventv1.DeviceRequest) string {
	info, err := topic.Classify(r.GetTopic())
	if err != nil || info.Reply || info.Direction != topic.DirectionUp || !jsontext.Value(r.GetParams()).IsValid() {
		return ""
	}
	if info.Kind == topic.KindShadowUpdate {
		switch r.GetMethod() {
		case "get", "report", "delete":
			return mq.RequestEventType("shadow")
		}
		return ""
	}
	if info.Method != r.GetMethod() {
		return ""
	}
	return requestRoute(info.Kind, r.GetParams())
}

func requestRoute(kind topic.Kind, params []byte) string {
	switch kind {
	case topic.KindConfigGet:
		return mq.RequestEventType("config")
	case topic.KindDeviceInfoUpdate, topic.KindDeviceInfoDelete:
		return mq.RequestEventType("tag")
	case topic.KindTopoAdd, topic.KindTopoDelete, topic.KindTopoGet, topic.KindSubRegister:
		return mq.RequestEventType("topo")
	case topic.KindFileUploadRequest, topic.KindFileDownload:
		if kind == topic.KindFileDownload && firmwareFile(params) {
			return mq.RequestEventType("firmware")
		}
		return mq.RequestEventType("file")
	case topic.KindOTAFirmwareGet, topic.KindOTAInform, topic.KindOTAProgress:
		return mq.RequestEventType("ota")
	case topic.KindJobUpdate:
		return mq.RequestEventType("job")
	case topic.KindCertRenew:
		return mq.RequestEventType("cert")
	default:
		return ""
	}
}

func operationEvent(ce string) bool {
	switch ce {
	case mq.CETypeRequestReceived, mq.CETypeLogReported, mq.CETypeJobExecutionRecorded, mq.CETypeOTAModuleRecorded:
		return true
	default:
		return false
	}
}

func operationPayload(m *ingest.Message, e *eventv1.DeviceEvent, token string) error {
	switch token {
	case mq.EventTypeLog:
		return deviceLogs(m, e.GetLog())
	case mq.EventTypeJob:
		return jobRecord(m, e.GetJobExecution())
	case mq.EventTypeOTA:
		return otaRecord(m, e.GetOtaModule())
	default:
		if !strings.HasPrefix(token, "req.") || m.Backfill || !m.Received.Equal(m.At) {
			return ingest.ErrInvalid
		}
		m.NoWrite = true
		return nil
	}
}

func firmwareFile(params []byte) bool {
	var file struct {
		ID string `json:"fileId"`
	}
	return json.Unmarshal(params, &file) == nil && strings.HasPrefix(file.ID, "fw-")
}

func optionalText(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func deviceLogs(m *ingest.Message, report *eventv1.DeviceLogReport) error {
	if len(report.GetEntries()) == 0 || m.Backfill || !m.At.Equal(m.Received) {
		return ingest.ErrInvalid
	}
	m.Stable = schema.DeviceLogs
	m.Lines = make([]ingest.Line, len(report.GetEntries()))
	for i, entry := range report.GetEntries() {
		at := entry.GetTime()
		if !at.IsValid() || at.AsTime().After(m.Received.Add(5*time.Minute)) {
			return ingest.ErrInvalid
		}
		m.Lines[i] = ingest.Line{
			Mid: idgen.Derive(m.Mid, uint32(i)), At: at.AsTime(),
			Values: map[string]any{
				"level":  enum(entry.GetLevel().String(), "DEVICE_LOG_LEVEL_"),
				"module": optionalText(entry.GetModule()), "code": optionalText(entry.GetCode()),
				"trace_id": optionalText(entry.GetTraceId()), "content": entry.GetContent(),
				"receive_time": m.Received, "time_corrected": entry.GetTimeCorrected(),
			},
		}
	}
	return nil
}

func jobRecord(m *ingest.Message, job *eventv1.JobExecutionRecord) error {
	if m.Simulated || job == nil || !job.GetEndTime().IsValid() || !job.GetEndTime().AsTime().Equal(m.At) ||
		!job.GetCreateTime().IsValid() || job.StartTime != nil && !job.StartTime.IsValid() {
		return ingest.ErrInvalid
	}
	m.Stable = schema.JobLogs
	m.Values = map[string]any{
		"attempt": job.GetAttempt(), "type": enum(job.GetType().String(), "TYPE_"),
		"state": enum(job.GetState().String(), "STATE_"), "error_reason": optionalText(job.GetErrorReason()),
		"create_time": nullableTime(job.GetCreateTime()), "start_time": nullableTime(job.GetStartTime()),
	}
	if job.Progress != nil {
		m.Values["progress"] = job.GetProgress()
	}
	execution, err := operationID(m.Values, "execution_id", job.GetExecutionId())
	attempt := job.GetAttempt()
	if err != nil || attempt < 1 || idgen.Derive(execution, uint32(attempt)) != m.Mid {
		return ingest.ErrInvalid
	}
	if job.GetCommandMid() != "" {
		if _, err := operationID(m.Values, "command_mid", job.GetCommandMid()); err != nil {
			return err
		}
	}
	_, err = operationID(m.Values, "job_id", job.GetJobId())
	return err
}

func otaRecord(m *ingest.Message, ota *eventv1.OtaModuleRecord) error {
	if m.Simulated || ota == nil {
		return ingest.ErrInvalid
	}
	m.Stable = schema.OtaLogs
	m.Values = map[string]any{
		"revision": ota.GetRevision(), "kind": "version_changed", "module": ota.GetModule(),
		"from_version": optionalText(ota.GetPreviousVersion()), "to_version": ota.GetVersion(),
	}
	if ota.GetResult() == eventv1.OtaModuleRecord_RESULT_UNSPECIFIED {
		return nil
	}
	m.Values["kind"], m.Values["state"] = "upgrade_finished", enum(ota.GetResult().String(), "RESULT_")
	m.Values["attempt"], m.Values["target_version"] = ota.GetAttempt(), ota.GetTargetVersion()
	m.Values["error_reason"] = optionalText(ota.GetErrorReason())
	if _, err := operationID(m.Values, "execution_id", ota.GetExecutionId()); err != nil {
		return err
	}
	_, err := operationID(m.Values, "job_id", ota.GetJobId())
	return err
}

func operationID(values map[string]any, column, raw string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil || !canonicalV7(id, raw) {
		return uuid.Nil, ingest.ErrInvalid
	}
	values[column] = idgen.Compact(id)
	return id, nil
}
