//go:build integration

package server

import (
	"context"
	"database/sql"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// 坏日志、补传和正常点共用一个物理流。必须同时核对消费、证据、死信和实际行。
func TestArchiveProgress(t *testing.T) {
	t.Parallel()
	r := newWriterRig(t)
	r.activateWriter(t)
	r.run(t, "writer-archives", conf.UnitWriter)
	r.ready(t)
	r.ensureModel(t, 1)
	r.readyCut(t, 0)
	now := time.Now().UTC().Truncate(time.Millisecond)
	cut := now.Add(-28 * 24 * time.Hour)
	last := r.mixedHistory(t, now, cut)
	r.acked(t, last, service.WriterTD, service.WriterLatest)
	require.EqualValues(t, 1000, r.deadLetters(t))
	r.archiveEvidence(t, last)
	stable := schema.ProductTable("iot_d30", schema.Key{TenantID: r.tenant, ProductID: r.product}).Stable
	require.Equal(t, 10, r.rows(t, "iot_d30", stable))
	q := r.query("iot_d30", stable, tdx.Col("ts")).TimeRange(cut.Add(-time.Minute), cut.Add(time.Minute)).
		OrderBy(tdx.OrderAsc).Limit(501)
	rows, _, err := tdx.QueryRows(t.Context(), r.admin, q, func(row *sql.Rows) (time.Time, error) {
		var at time.Time
		err := row.Scan(&at)
		return at, err
	})
	require.NoError(t, err)
	require.Len(t, rows, 250)
	for i, at := range rows {
		require.True(t, cut.Add(time.Duration(i)*10*time.Millisecond).Equal(at), "第 %d 点 %s", i, at)
	}
	r.correctedLogs(t, now)
	r.jobAndOTA(t, now)
}

func (r *writerRig) jobAndOTA(t *testing.T, at time.Time) {
	t.Helper()
	job, execution := idgen.New(), idgen.New()
	m := r.event(at)
	m.Type, m.Mid = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_JOB_EXECUTION, idgen.Derive(execution, 1).String()
	m.Payload = &eventv1.DeviceEvent_JobExecution{JobExecution: &eventv1.JobExecutionRecord{
		JobId: job.String(), ExecutionId: execution.String(), Attempt: 1, Type: eventv1.JobExecutionRecord_TYPE_OTA_UPGRADE,
		State: eventv1.JobExecutionRecord_STATE_FAILED, Progress: new(int32(0)), ErrorReason: "DEVICE_FAILED",
		CreateTime: timestamppb.New(at.Add(-time.Hour)), EndTime: m.EventTime,
	}}
	je := r.deviceEvent(mq.EventTypeJob, mq.CETypeJobExecutionRecorded, m)
	je.Time, je.Source = at, mq.SourceOf("command")
	o := r.event(at)
	o.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_OTA_MODULE
	o.Payload = &eventv1.DeviceEvent_OtaModule{OtaModule: &eventv1.OtaModuleRecord{
		Module: "default", Revision: 3, Version: "1.2", PreviousVersion: "1.2",
		JobId: job.String(), ExecutionId: execution.String(), Attempt: 1, TargetVersion: "1.3",
		Result: eventv1.OtaModuleRecord_RESULT_FAILED, ErrorReason: "DEVICE_FAILED",
	}}
	oe := r.deviceEvent(mq.EventTypeOTA, mq.CETypeOTAModuleRecorded, o)
	oe.Time, oe.Source = at, mq.SourceOf("ota")
	result, err := r.publish.PublishBatch(t.Context(), []mq.Event{je, oe})
	require.NoError(t, err)
	require.Len(t, result, 2)
	last := result[1].Ack
	r.acked(t, last, service.WriterTD)
	r.archiveEvidence(t, last)
	require.EqualValues(t, 1000, r.deadLetters(t))
	for _, table := range []string{schema.JobLogs, schema.OtaLogs} {
		q := r.query("iot_d30", table, tdx.Col("execution_id"), tdx.Col("state"), tdx.Col("error_reason"))
		rows, _, err := tdx.QueryRows(t.Context(), r.admin, q, func(row *sql.Rows) ([3]string, error) {
			var v [3]string
			err := row.Scan(&v[0], &v[1], &v[2])
			return v, err
		})
		require.NoError(t, err)
		require.Equal(t, [][3]string{{idgen.Compact(execution), "failed", "DEVICE_FAILED"}}, rows)
	}
}

func (r *writerRig) mixedHistory(t *testing.T, now, cut time.Time) mq.PubAck {
	t.Helper()
	events := make([]mq.Event, 0, 1011)
	for i := range 1000 {
		events = append(events, mq.Event{
			ID: idgen.New(), Subject: mq.EventSubject(0, mq.EventTypeLog, r.tenant, r.product),
			Type: mq.CETypeLogReported, Time: now, Tenant: r.tenant, Data: []byte{0x0a, 0x03, 0xff},
		})
		if i%100 == 0 {
			events = append(events, r.archiveProperty(t, now.Add(-time.Duration(i)*time.Millisecond), now, 1))
		}
	}
	events = append(events, r.archiveProperty(t, cut.Add(-2500*time.Millisecond), now, 500))
	results, err := r.publish.PublishBatch(t.Context(), events)
	require.NoError(t, err)
	require.Len(t, results, len(events))
	for i, result := range results {
		require.NoError(t, result.Err)
		require.False(t, result.Ack.Duplicate)
		require.EqualValues(t, i+1, result.Ack.Sequence)
	}
	return results[len(results)-1].Ack
}

func (r *writerRig) archiveProperty(t *testing.T, start, received time.Time, n int) mq.Event {
	t.Helper()
	points := make([]*eventv1.PropertyPoint, n)
	for i := range points {
		points[i] = rpm(int64(i % 100))
		points[i].RuleEligible = new(false)
	}
	ev := r.property(start, points...)
	m, ok := ev.Payload.(*eventv1.DeviceEvent)
	require.True(t, ok)
	ev.Time, m.Backfill, m.ReceiveTime = start, true, timestamppb.New(received)
	p := m.GetProperty()
	p.SourceEpoch, p.SourcePartition, p.SourceSeq = r.cfg.Writer.Ingest.SourceEpoch, new(uint32), 1
	for i, point := range points {
		point.SampleTime = timestamppb.New(start.Add(time.Duration(i) * 10 * time.Millisecond))
	}
	return ev
}

func (r *writerRig) archiveEvidence(t *testing.T, last mq.PubAck) {
	t.Helper()
	ctx := t.Context()
	var seq int64
	require.NoError(t, r.pg.Writer.Conn(ctx).Raw(`SELECT contiguous_seq FROM ingest_progress
        WHERE stream=?`, last.Stream).Scan(&seq).Error)
	require.EqualValues(t, last.Sequence, seq)
	var gaps int64
	require.NoError(t, r.pg.App.InTx(db.WithTenant(ctx, r.tenant.String()), func(ctx context.Context) error {
		return r.pg.App.Conn(ctx).Raw("SELECT count(id) FROM coverage_gap WHERE tenant_id=?", r.tenant).Scan(&gaps).Error
	}))
	require.Zero(t, gaps)
}

func (r *writerRig) correctedLogs(t *testing.T, now time.Time) {
	t.Helper()
	m := r.event(now)
	m.Type, m.ReceiveTime = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_LOG, m.EventTime
	report := new(eventv1.DeviceLogReport)
	m.Payload = &eventv1.DeviceEvent_Log{Log: report}
	for range 40 {
		report.Entries = append(report.Entries, &eventv1.DeviceLogEntry{
			Time: timestamppb.New(time.Unix(0, 0)), Level: eventv1.DeviceLogLevel_DEVICE_LOG_LEVEL_INFO, Content: "设备启动",
		})
	}
	ev := r.deviceEvent(mq.EventTypeLog, mq.CETypeLogReported, m)
	ev.Time = now
	ack := r.send(t, ev)
	r.acked(t, ack, service.WriterTD)
	last := r.replayLog(t, ev, ack)
	r.acked(t, last, service.WriterTD)
	r.archiveEvidence(t, last)
	require.EqualValues(t, 1000, r.deadLetters(t))
	type stored struct {
		at        time.Time
		mid       string
		corrected bool
	}
	q := r.query("iot_d30", schema.DeviceLogs, tdx.Col("ts"), tdx.Col("mid"), tdx.Col("time_corrected")).
		OrderByKey(tdx.OrderAsc, "mid")
	rows, _, err := tdx.QueryRows(t.Context(), r.admin, q, func(row *sql.Rows) (stored, error) {
		var v stored
		err := row.Scan(&v.at, &v.mid, &v.corrected)
		return v, err
	})
	require.NoError(t, err)
	require.Len(t, rows, 40)
	for i, row := range rows {
		require.True(t, row.corrected)
		require.True(t, now.Add(time.Duration(i)*time.Millisecond).Equal(row.at))
		require.Equal(t, idgen.Compact(idgen.Derive(ev.ID, uint32(i))), row.mid)
	}
}

// 同一个 writer 的损坏日志只能查看元数据。原文完整的写入失败可通过 API 重放到新的 EVENTS 序号。
func (r *writerRig) replayLog(t *testing.T, ev mq.Event, ack mq.PubAck) mq.PubAck {
	t.Helper()
	api := r.run(t, "archive-api", conf.UnitAPI)
	conn, err := grpc.NewClient("passthrough:///"+api.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	client := datav1.NewDlqMessageServiceClient(conn)
	ctx := r.caller(t, &principal.Principal{
		Type: principal.TypeUser, ID: idgen.NewString(), TenantID: audit.PlatformTenantID,
		DataScope: principal.ScopeAll, PlatformAdmin: true,
	})
	for _, name := range []string{"dlqMessages/1", "dlqMessages/1000"} {
		bad, err := client.GetDlqMessage(ctx, &datav1.GetDlqMessageRequest{Name: name})
		require.NoError(t, err)
		require.Equal(t, ev.Subject, bad.GetSubject())
		require.Equal(t, mq.CETypeLogReported, bad.GetEventType())
		require.NotEmpty(t, bad.GetReason())
		require.Empty(t, bad.GetPayload())
		require.Empty(t, bad.GetPayloadJson())
		require.False(t, bad.GetReplayable())
		_, err = client.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: name})
		dlqReason(t, err, "DLQ_MESSAGE_NOT_REPLAYABLE")
	}
	letter := r.send(t, archiveFailure(ev, ack))
	name := "dlqMessages/" + strconv.FormatUint(letter.Sequence, 10)
	row, err := client.GetDlqMessage(ctx, &datav1.GetDlqMessageRequest{Name: name})
	require.NoError(t, err)
	require.True(t, row.GetReplayable())
	require.Contains(t, row.GetPayloadJson(), r.device.String())
	require.NotContains(t, row.GetPayloadJson(), "设备启动")
	result, err := client.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: name})
	require.NoError(t, err)
	require.Equal(t, int32(1), result.GetReplayCount())
	st, err := r.conn.JetStream().Stream(ctx, ack.Stream)
	require.NoError(t, err)
	replay, err := st.GetLastMsgForSubject(ctx, ev.Subject)
	require.NoError(t, err)
	require.Equal(t, ack.Sequence+1, replay.Sequence)
	require.Equal(t, ev.ID.String()+"-r1", replay.Header.Get(mq.HeaderMsgID))
	return mq.PubAck{Stream: ack.Stream, Sequence: replay.Sequence}
}
