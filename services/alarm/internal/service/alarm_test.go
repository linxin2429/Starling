package service

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func TestAlarm(t *testing.T) {
	f, s := fixture(t)
	ctx := f.Context(t)
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	raw := f.Signal(p, 1, biz.Raise)
	req := &v1.ApplySignalRequest{TenantId: p.TenantID, Signal: contract.Signal(raw), RequestId: reqID()}
	_, err := s.ApplySignal(ctx, req)
	require.ErrorIs(t, err, biz.ErrDenied)
	rule := as(t, "rule")
	applied, err := s.ApplySignal(rule, req)
	require.NoError(t, err)
	require.Equal(t, biz.Raised, applied.GetReason())
	f.Drain(t)
	read := &v1.GetSignalResultRequest{TenantId: p.TenantID, ActionId: raw.ActionID}
	status, err := s.GetSignalResult(rule, read)
	require.NoError(t, err)
	require.Equal(t, applied.GetAlarmId(), status.GetAlarmId())
	req.Signal.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 0x01})
	_, err = s.ApplySignal(rule, req)
	require.ErrorIs(t, err, biz.ErrInvalid)
	s.SignalBytes = 1
	_, err = s.ApplySignal(rule, req)
	require.ErrorIs(t, err, biz.ErrQuota)
	lst, err := s.ListAlarms(ctx, &v1.ListAlarmsRequest{DeviceIds: []string{f.Device}})
	require.NoError(t, err)
	require.Equal(t, int32(1), lst.GetTotalSize())
	a, err := s.GetAlarm(ctx, &v1.GetAlarmRequest{Name: lst.GetAlarms()[0].GetName()})
	require.NoError(t, err)
	require.NotEmpty(t, a.GetRaiseTime())
	ack := &v1.AcknowledgeAlarmRequest{Name: a.GetName(), Etag: a.GetEtag(), RequestId: reqID()}
	a, err = s.AcknowledgeAlarm(ctx, ack)
	require.NoError(t, err)
	ack.RequestId = reqID()
	_, err = s.AcknowledgeAlarm(ctx, ack)
	require.ErrorIs(t, err, biz.ErrConflict)
	a, err = s.AddAlarmNote(ctx, &v1.AddAlarmNoteRequest{Name: a.GetName(), Etag: a.GetEtag(), RequestId: reqID(), Content: "检查风机"})
	require.NoError(t, err)
	checkRecords(t, f, s, applied.GetAlarmId())
	a, err = s.ClearAlarm(ctx, &v1.ClearAlarmRequest{Name: a.GetName(), Etag: a.GetEtag(), RequestId: reqID(), Reason: "已恢复"})
	require.NoError(t, err)
	a, err = s.CloseAlarm(ctx, &v1.CloseAlarmRequest{Name: a.GetName(), Etag: a.GetEtag(), RequestId: reqID(), Conclusion: "已完成"})
	require.NoError(t, err)
	require.Equal(t, "已完成", a.GetConclusion())
}

func checkRecords(t *testing.T, f *testutil.Fixture, s *Server, id string) {
	t.Helper()
	ctx := f.Context(t)
	f.Clock.Advance(time.Second)
	now := f.Clock.Now()
	req := &v1.ListAlarmRecordsRequest{
		AlarmId: id, StartTime: contract.Stamp(now.Add(-time.Hour)), EndTime: contract.Stamp(now), PageSize: 1,
	}
	page, err := s.ListAlarmRecords(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, page.GetNextPageToken())
	req.PageToken = page.GetNextPageToken()
	_, err = s.ListAlarmRecords(ctx, req)
	require.NoError(t, err)
	req.AlarmId = idgen.NewString()
	_, err = s.ListAlarmRecords(ctx, req)
	require.Error(t, err)
	req.PageSize, req.PageToken, req.AlarmId = 100, "", id
	page, err = s.ListAlarmRecords(ctx, req)
	require.NoError(t, err)
	var body string
	for _, r := range page.GetAlarmRecords() {
		if r.GetNote() == "" {
			continue
		}
		note, err := s.GetAlarmNote(ctx, &v1.GetAlarmNoteRequest{Name: r.GetNote(), CreateTime: r.GetCreateTime()})
		require.NoError(t, err)
		require.Equal(t, id, note.GetAlarmId())
		body = note.GetContent()
	}
	require.Equal(t, "检查风机", body)
	stats, err := s.GetAlarmStatistics(ctx, &v1.GetAlarmStatisticsRequest{
		StartTime: req.GetStartTime(), EndTime: req.GetEndTime(), GroupBy: "HOUR",
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), stats.GetSummary().GetInstanceCount())
}

func TestDeliveryReview(t *testing.T) {
	f, s := fixture(t)
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	require.Len(t, f.Memory.Notices, 1)
	for id := range f.Memory.Notices {
		n := f.Memory.Notices[id]
		auth := &v1.CheckNotificationAuthorizationRequest{
			TenantId: p.TenantID, ActionId: n.ActionID, NotificationId: n.ID,
			RouteId: n.Route.ID, RouteRevision: n.Route.Revision, RequestDigest: n.Digest,
		}
		_, err := s.CheckNotificationAuthorization(as(t, "rule"), auth)
		require.ErrorIs(t, err, biz.ErrDenied)
		allowed, err := s.CheckNotificationAuthorization(as(t, "notify"), auth)
		require.NoError(t, err)
		require.True(t, allowed.GetAuthorized())
		require.Equal(t, p.ID, allowed.GetMergeScope())
		require.Equal(t, n.Mid, allowed.GetOriginalMid())
		require.Equal(t, "TRIGGER", allowed.GetEventType())
		require.False(t, allowed.GetStorm())
		r, err := f.Receipt(t.Context(), n, "")
		require.NoError(t, err)
		r.State, r.Retryable = "FAILED", 1
		require.NoError(t, s.Engine.Delivery(t.Context(), p.TenantID, r))
		_, err = s.RetryAlarmNotification(f.Context(t), &v1.RetryAlarmNotificationRequest{
			Name: "alarmNotifications/" + id, ExpectedRevision: 1,
		})
		require.NoError(t, err)
	}
}

func TestInstanceChanges(t *testing.T) {
	f, s := fixture(t)
	ctx := as(t, "rule")
	q := &v1.ListInstanceChangesRequest{TenantId: f.User.TenantID, PageSize: 1}
	empty, err := s.ListInstanceChanges(ctx, q)
	require.NoError(t, err)
	require.Zero(t, empty.GetLastSeq())
	for range 3 {
		b, err := proto.Marshal(&eventv1.DomainEvent{Id: idgen.NewString(), Source: "alarm", TenantId: q.GetTenantId()})
		require.NoError(t, err)
		f.Memory.Changes = append(f.Memory.Changes, b)
	}
	a, err := s.ListInstanceChanges(ctx, q)
	require.NoError(t, err)
	require.Equal(t, int64(3), a.GetThroughSeq())
	require.NotEmpty(t, a.GetNextPageToken())
	q.PageToken, q.ThroughSeq = a.GetNextPageToken(), 1
	_, err = s.ListInstanceChanges(ctx, q)
	require.Error(t, err)
	q.ThroughSeq, q.PageSize = 0, 0
	b, err := s.ListInstanceChanges(ctx, q)
	require.NoError(t, err)
	require.Empty(t, b.GetNextPageToken())
	require.Len(t, b.GetChanges(), 2)
	f.Memory.Changes[2] = []byte("corrupt")
	_, err = s.ListInstanceChanges(ctx, q)
	require.Error(t, err)
	scene := f.Definition()
	scene.Spec = biz.Spec{Kind: biz.Scene, ProductID: f.Product, DeviceIDs: []string{f.Device}, Signals: []biz.SignalKind{biz.Raise}}
	p := f.Publish(t, f.Create(t, biz.Policy, scene))
	target, err := s.GetSignalTarget(ctx, &v1.GetSignalTargetRequest{TenantId: p.TenantID, PolicyId: p.ID, Revision: p.Active})
	require.NoError(t, err)
	require.Equal(t, []string{f.Device}, target.GetDeviceIds())
}

func TestExport(t *testing.T) {
	f, s := fixture(t)
	ctx := f.Context(t)
	now := f.Clock.Now()
	q := &v1.CreateAlarmExportTaskRequest{RequestId: reqID(), AlarmExportTask: &v1.AlarmExportTask{
		Kind: biz.Records, Query: &v1.AlarmExportQuery{
			StartTime: contract.Stamp(now.Add(-time.Minute)), EndTime: contract.Stamp(now),
		},
	}}
	task, err := s.CreateAlarmExportTask(ctx, q)
	require.NoError(t, err)
	list, err := s.ListAlarmExportTasks(ctx, &v1.ListAlarmExportTasksRequest{})
	require.NoError(t, err)
	require.Len(t, list.GetAlarmExportTasks(), 1)
	get := &v1.GetAlarmExportTaskRequest{Name: task.GetName()}
	task, err = s.GetAlarmExportTask(ctx, get)
	require.NoError(t, err)
	_, err = s.GenerateAlarmExportTaskDownloadUrl(ctx, &v1.GenerateAlarmExportTaskDownloadUrlRequest{
		Name: task.GetName(), RequestId: reqID(),
	})
	require.ErrorIs(t, err, biz.ErrFile)
	task, err = s.CancelAlarmExportTask(ctx, &v1.CancelAlarmExportTaskRequest{Name: task.GetName(), RequestId: reqID()})
	require.NoError(t, err)
	require.True(t, task.GetCancelRequested())
}

func TestSnapshotFilters(t *testing.T) {
	f, s := fixture(t)
	at := f.Clock.Now()
	from, end := contract.Stamp(at.Add(-time.Hour)), contract.Stamp(at)
	for _, filter := range []string{`state = "FIRING"`, `update_time > "2026-01-01T00:00:00Z"`} {
		_, err := s.GetAlarmStatistics(f.Context(t), &v1.GetAlarmStatisticsRequest{
			StartTime: from, EndTime: end, Filter: filter,
		})
		require.Error(t, err)
		_, err = exportQuery(&v1.AlarmExportQuery{StartTime: from, EndTime: end, Filter: filter}, biz.Stats)
		require.Error(t, err)
	}
	_, err := exportQuery(&v1.AlarmExportQuery{StartTime: from, EndTime: end, Filter: "level >= 2"}, biz.Stats)
	require.NoError(t, err)
}

func TestSuppressionRecord(t *testing.T) {
	f, s := fixture(t)
	now := f.Clock.Now()
	end := now.Add(30 * time.Minute)
	id := idgen.NewString()
	matches := make([]biz.Match, 101)
	for i := range matches {
		matches[i] = biz.Match{ReferenceID: idgen.NewString(), Revision: 1, Reason: biz.Silenced, End: end}
	}
	f.Memory.History = []biz.Record{{
		ID: idgen.NewString(), PolicyID: idgen.NewString(), AlarmID: id,
		Level: 4, Stage: 2, Matches: matches, Disposition: biz.Silenced, RecheckAt: end,
		Object: biz.Object{DeviceID: f.Device, ProductID: f.Product}, CreatedAt: now,
	}}
	f.Clock.Advance(time.Minute)
	query := &v1.ListAlarmRecordsRequest{
		AlarmId: id, StartTime: contract.Stamp(now), EndTime: contract.Stamp(f.Clock.Now()), DeviceIds: []string{f.Device},
	}
	list, err := s.ListAlarmRecords(f.Context(t), query)
	require.NoError(t, err)
	require.Len(t, list.GetAlarmRecords(), 1)
	record := list.GetAlarmRecords()[0]
	require.Equal(t, int32(2), record.GetStage())
	require.Equal(t, int32(4), record.GetLevel())
	require.True(t, record.GetMatchesTruncated())
	require.Len(t, record.GetMatches(), 100)
	require.Equal(t, end, record.GetRecheckTime().AsTime())
	require.Equal(t, matches[0].ReferenceID, record.GetMatches()[0].GetReferenceId())
	f.Limited = true
	list, err = s.ListAlarmRecords(f.Context(t), query)
	require.NoError(t, err)
	record = list.GetAlarmRecords()[0]
	require.Len(t, record.GetMatches(), 1)
	require.Empty(t, record.GetMatches()[0].GetReferenceId())
	require.Nil(t, record.GetRecheckTime())
}

func TestHistoryBoundary(t *testing.T) {
	f, s := fixture(t)
	ctx := f.Context(t)
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	id := f.Apply(t, f.Signal(p, 1, biz.Raise)).AlarmID
	req := &v1.GetAlarmRequest{Name: "alarms/" + id}
	current, err := s.GetAlarm(ctx, req)
	require.NoError(t, err)
	require.False(t, current.GetHistoryTruncated())
	require.True(t, proto.Equal(current.GetRaiseTime(), current.GetHistoryStartTime()))
	f.Clock.Advance(f.Engine.Config.Retention + time.Minute)
	past, err := s.GetAlarm(ctx, req)
	require.NoError(t, err)
	require.True(t, past.GetHistoryTruncated())
	require.Equal(t, current.GetRaiseTime().AsTime().Add(time.Minute), past.GetHistoryStartTime().AsTime())
	require.Equal(t, current.GetHitCount(), past.GetHitCount())
	require.True(t, proto.Equal(current.GetFirstEvidence(), past.GetFirstEvidence()))
}
