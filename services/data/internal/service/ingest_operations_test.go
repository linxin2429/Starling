package service

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func operationSample(t testing.TB, typ, token, source string) (Decoder, *eventv1.DeviceEvent, *mq.Message) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "api", "testdata", "events", typ+".binpb"))
	require.NoError(t, err)
	ev := new(eventv1.DeviceEvent)
	require.NoError(t, proto.Unmarshal(raw, ev))
	c, _, m := qualifiedFixture(t)
	part := mq.Partition(uuid.MustParse(ev.DeviceId), c.Partitions)
	m.Subject = mq.EventSubject(part, token, uuid.MustParse(ev.TenantId), uuid.MustParse(ev.ProductId))
	m.Header.Set(mq.HeaderType, typ)
	m.Header.Set(mq.HeaderTenant, ev.TenantId)
	m.Header.Set(mq.HeaderID, ev.Mid)
	qualifyEnvelope(m, source, ev.EventTime.AsTime())
	m.Data = raw
	return c, ev, m
}

type operationCase struct{ typ, token, source, table string }

func operationCases() []operationCase {
	return []operationCase{
		{mq.CETypeRequestReceived, "req.job", "processor", ""},
		{mq.CETypeLogReported, "log", "processor", schema.DeviceLogs},
		{mq.CETypeJobExecutionRecorded, "job", "command", schema.JobLogs},
		{mq.CETypeOTAModuleRecorded, "ota", "ota", schema.OtaLogs},
	}
}

func TestOperationEnvelopes(t *testing.T) {
	t.Parallel()
	for _, tc := range operationCases() {
		t.Run(tc.token, func(t *testing.T) {
			c, ev, m := operationSample(t, tc.typ, tc.token, tc.source)
			from := ev.GetReceiveTime().AsTime().Add(-time.Minute)
			got, err := c.Decode(m, WriterTD)
			require.NoError(t, err)
			require.Equal(t, tc.table, got.Stable)
			require.Equal(t, tc.table == "", got.NoWrite)
			require.True(t, c.ValidateDLQEvent(m, c.SourceEpoch, from))
			_, err = c.Decode(m, WriterLatest)
			require.ErrorIs(t, err, errEnvelope)
			for k, v := range map[string]string{
				mq.HeaderType: mq.CETypePropertyReported, mq.HeaderSource: mq.SourceOf("device"),
				mq.HeaderTenant: idgen.NewString(), mq.HeaderID: idgen.NewString(),
			} {
				orig := m.Header.Get(k)
				m.Header.Set(k, v)
				require.False(t, c.ValidateDLQEvent(m, c.SourceEpoch, from), k)
				m.Header.Set(k, orig)
			}
			original := m.Subject
			m.Subject = strings.Replace(original, "."+tc.token+".", ".prop.", 1)
			require.False(t, c.ValidateDLQEvent(m, c.SourceEpoch, from))
			part := mq.Partition(uuid.MustParse(ev.DeviceId), c.Partitions)
			m.Subject = mq.EventSubject((part+1)%c.Partitions, tc.token,
				uuid.MustParse(ev.TenantId), uuid.MustParse(ev.ProductId))
			require.False(t, c.ValidateDLQEvent(m, c.SourceEpoch, from))
			m.Subject = original
			ev.Simulated = true
			m.Data, err = proto.Marshal(ev)
			require.NoError(t, err)
			require.Equal(t, tc.source == "processor", c.ValidateDLQEvent(m, c.SourceEpoch, from))
			m.Data = []byte{0x0a, 0xff}
			require.False(t, c.ValidateDLQEvent(m, c.SourceEpoch, from))
		})
	}
}

func FuzzOperationDecode(f *testing.F) {
	cases := operationCases()
	decoders := make([]Decoder, len(cases))
	messages := make([]*mq.Message, len(cases))
	for i, tc := range cases {
		decoders[i], _, messages[i] = operationSample(f, tc.typ, tc.token, tc.source)
		f.Add(i, messages[i].Data)
	}
	f.Fuzz(func(t *testing.T, index int, body []byte) {
		if index < 0 || index >= len(cases) || len(body) > 1<<20 {
			return
		}
		m := *messages[index]
		m.Data = body
		got, err := decoders[index].Decode(&m, WriterTD)
		if err != nil {
			return
		}
		require.Equal(t, m.ID(), got.Mid.String())
		require.Equal(t, m.Tenant(), got.TenantID)
		require.Equal(t, cases[index].table, got.Stable)
		require.Equal(t, cases[index].table == "", got.NoWrite)
		require.Equal(t, got.Stable == schema.DeviceLogs, len(got.Lines) > 0)
		for i := range got.Lines {
			require.Equal(t, idgen.Derive(got.Mid, uint32(i)), got.Lines[i].Mid)
		}
	})
}

func TestDeviceLogLines(t *testing.T) {
	t.Parallel()
	c, ev, m := operationSample(t, mq.CETypeLogReported, "log", "processor")
	got, err := c.Decode(m, WriterTD)
	require.NoError(t, err)
	require.Len(t, got.Lines, 2)
	for i, line := range got.Lines {
		entry := ev.GetLog().GetEntries()[i]
		require.Equal(t, idgen.Derive(got.Mid, uint32(i)), line.Mid)
		require.Equal(t, entry.GetTime().AsTime(), line.At)
		require.Equal(t, entry.GetContent(), line.Values["content"])
		require.Equal(t, entry.GetTimeCorrected(), line.Values["time_corrected"])
		require.Equal(t, got.Received, line.Values["receive_time"])
	}
	require.Equal(t, "info", got.Lines[0].Values["level"])
	require.Equal(t, "thermostat", got.Lines[0].Values["module"])
	require.Equal(t, "I001", got.Lines[0].Values["code"])
	require.Equal(t, "abc-1", got.Lines[0].Values["trace_id"])
	require.Nil(t, got.Lines[1].Values["module"])
	got.Backfill = true
	require.ErrorIs(t, deviceLogs(&got, ev.GetLog()), ingest.ErrInvalid)
	got.Backfill = false
	ev.GetLog().Entries[1].Time = timestamppb.New(got.Received.Add(5*time.Minute + time.Millisecond))
	require.ErrorIs(t, deviceLogs(&got, ev.GetLog()), ingest.ErrInvalid)
}

func TestArchiveMapping(t *testing.T) {
	t.Parallel()
	c, ev, m := operationSample(t, mq.CETypeJobExecutionRecorded, "job", "command")
	got, err := c.Decode(m, WriterTD)
	require.NoError(t, err)
	job := ev.GetJobExecution()
	compact := func(id string) string { return idgen.Compact(uuid.MustParse(id)) }
	require.Equal(t, job.EndTime.AsTime(), got.At)
	require.Equal(t, map[string]any{
		"job_id": compact(job.JobId), "execution_id": compact(job.ExecutionId), "attempt": job.Attempt,
		"type": "message", "state": "failed", "progress": int32(0), "error_reason": "DEVICE_FAILED",
		"create_time": job.CreateTime.AsTime(), "start_time": job.StartTime.AsTime(),
	}, got.Values)
	job.Type, job.Progress, job.StartTime = eventv1.JobExecutionRecord_TYPE_PROPERTY_SET, nil, nil
	job.CommandMid = idgen.NewString()
	require.NoError(t, jobRecord(&got, job))
	require.Equal(t, compact(job.CommandMid), got.Values["command_mid"])
	require.Nil(t, got.Values["progress"])
	require.Nil(t, got.Values["start_time"])
	job.CommandMid = "invalid"
	require.ErrorIs(t, jobRecord(&got, job), ingest.ErrInvalid)
	job.CommandMid, job.Attempt = "", 2
	require.ErrorIs(t, jobRecord(&got, job), ingest.ErrInvalid)
	c, ev, m = operationSample(t, mq.CETypeOTAModuleRecorded, "ota", "ota")
	got, err = c.Decode(m, WriterTD)
	require.NoError(t, err)
	ota := ev.GetOtaModule()
	require.Equal(t, map[string]any{
		"job_id": compact(ota.JobId), "execution_id": compact(ota.ExecutionId), "attempt": ota.Attempt,
		"target_version": ota.TargetVersion, "revision": ota.Revision, "kind": "upgrade_finished", "module": ota.Module,
		"from_version": ota.PreviousVersion, "to_version": ota.Version, "state": "succeeded", "error_reason": nil,
	}, got.Values)
	ota.ExecutionId = "invalid"
	require.ErrorIs(t, otaRecord(&got, ota), ingest.ErrInvalid)
	change := &eventv1.OtaModuleRecord{Module: "default", Revision: 1, Version: "1.0"}
	require.NoError(t, otaRecord(&got, change))
	require.Equal(t, "version_changed", got.Values["kind"])
	for _, k := range []string{"state", "job_id", "execution_id", "attempt", "target_version", "error_reason", "from_version"} {
		require.Nil(t, got.Values[k])
	}
}

func TestRequestRouting(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ path, method, params, name string }{
		{"shadow/update", "get", "{}", "shadow"},
		{"shadow/update", "unknown", "{}", ""},
		{"thing/config/get", "thing.config.get", "{}", "config"},
		{"thing/deviceinfo/update", "thing.deviceinfo.update", "{}", "tag"},
		{"thing/topo/add", "thing.topo.add", "{}", "topo"},
		{"thing/file/download", "thing.file.download", `{"fileId":"fw-3"}`, "firmware"},
		{"thing/file/download", "thing.file.download", `{"fileId":5}`, "file"},
		{"thing/ota/firmware/get", "thing.ota.firmware.get", "{}", "ota"},
		{"thing/cert/renew", "thing.cert.renew", "{}", "cert"},
		{"thing/cert/renew", "thing.job.update", "{}", ""},
		{"thing/job/update", "thing.job.update", "{", ""},
		{"thing/event/property/post", "thing.event.property.post", "{}", ""},
	} {
		r := &eventv1.DeviceRequest{Topic: "/sys/sensor01/device01/" + tc.path, Method: tc.method, Params: []byte(tc.params)}
		want := ""
		if tc.name != "" {
			want = "req." + tc.name
		}
		require.Equal(t, want, requestToken(r), tc.path)
	}
}

func TestRequestRedaction(t *testing.T) {
	t.Parallel()
	_, ev, m := operationSample(t, mq.CETypeRequestReceived, "req.job", "processor")
	letter := &dlq.Message{
		Metadata: dlq.Metadata{Subject: m.Subject, Consumer: "data.data-writer-tdengine", EventType: mq.CETypeRequestReceived},
		Body:     m.Data, Verified: true,
	}
	require.Error(t, letter.CheckReplay())
	for _, consumer := range []dlq.Consumer{"data.data-writer-tdengine", "data.data-writer-latest", "device.device-request"} {
		letter.Consumer = consumer
		for _, typ := range []string{mq.CETypeRequestReceived, mq.CETypePropertyReported, "unknown"} {
			letter.EventType = typ
			body, raw := dlqContent(letter)
			require.Empty(t, raw)
			require.Contains(t, body, ev.DeviceId)
			require.NotContains(t, body, "9007199254740993")
			require.NotContains(t, body, "req-01")
		}
	}
}
