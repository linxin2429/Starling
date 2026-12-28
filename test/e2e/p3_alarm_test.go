//go:build e2e

package e2e

import (
	"crypto/sha256"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/clock"
)

// 在将来的单独时段验证班表、临时替班与静默修订，避免影响当前冷柜的实际收件判定。
func (c *coldTenant) schedules(t *testing.T) {
	t.Helper()
	base := clock.Real().Now().UTC().Truncate(24 * time.Hour)
	from := base.Add(36 * time.Hour)
	start, end := timestamppb.New(from), timestamppb.New(from.Add(time.Hour))
	var silence alarmv1.AlarmSilence
	c.owner.p3Post(t, "alarmSilences", &alarmv1.AlarmSilence{
		DisplayName: "计划维护", PolicyId: p3ID(t, c.policy.GetName()), DeviceIds: []string{c.b},
		Levels: []int32{3}, StartTime: start, EndTime: end, Reason: "预约检修",
	}, &silence)
	path := "/api/v1/" + silence.GetName()
	edit := &alarmv1.AlarmSilence{Etag: silence.GetEtag(), Reason: "计划检修时段变更"}
	c.owner.call(t, http.MethodPatch, path+"?updateMask=reason", edit).decode(t, &silence)
	require.Equal(t, edit.GetReason(), silence.GetReason())
	require.NotEqual(t, edit.GetEtag(), silence.GetEtag())
	stale := c.owner.call(t, http.MethodDelete, path+"?etag="+url.QueryEscape(edit.GetEtag()), nil)
	require.Equal(t, http.StatusConflict, stale.status)
	removed := c.owner.call(t, http.MethodDelete, path+"?etag="+url.QueryEscape(silence.GetEtag()), nil)
	require.Equal(t, 2, removed.status/100, removed.body.Reason)
	var silences alarmv1.ListAlarmSilencesResponse
	c.owner.call(t, http.MethodGet, "/api/v1/alarmSilences", nil).decode(t, &silences)
	require.Empty(t, silences.GetAlarmSilences())
	c.onCall(t, base, start, end)
}

func (c *coldTenant) onCall(t *testing.T, base time.Time, start, end *timestamppb.Timestamp) {
	t.Helper()
	monday := base.AddDate(0, 0, -(int(base.Weekday())+6)%7)
	regular, relief := []string{c.userID}, []string{c.scoped.p3User(t)}
	swapStart := timestamppb.New(start.AsTime().Add(15 * time.Minute))
	swapEnd := timestamppb.New(start.AsTime().Add(45 * time.Minute))
	draft := &alarmv1.OnCallGroup{
		DisplayName: "冷柜值班", TimeZone: "UTC", TzdbVersion: "UTC", AnchorDate: monday.AddDate(0, 0, -7).Format(time.DateOnly), Weeks: 1,
		Exceptions: []*alarmv1.OnCallInterval{{StartTime: swapStart, EndTime: swapEnd, UserIds: relief}},
	}
	for weekday := int32(1); weekday <= 7; weekday++ {
		draft.Shifts = append(draft.Shifts, &alarmv1.OnCallShift{
			Week: 1, Weekday: weekday, StartMinute: 0, EndMinute: 1440, UserIds: regular,
		})
	}
	var group alarmv1.OnCallGroup
	c.owner.p3Post(t, "onCallGroups", draft, &group)
	var preview alarmv1.PreviewOnCallGroupResponse
	c.owner.p3Post(t, group.GetName()+":preview", &alarmv1.PreviewOnCallGroupRequest{
		StartTime: start, EndTime: end,
	}, &preview)
	require.Len(t, preview.GetIntervals(), 3)
	times := []*timestamppb.Timestamp{start, swapStart, swapEnd, end}
	for i, want := range [][]string{regular, relief, regular} {
		slot := preview.GetIntervals()[i]
		require.Equal(t, want, slot.GetUserIds())
		require.Equal(t, times[i].AsTime(), slot.GetStartTime().AsTime())
		require.Equal(t, times[i+1].AsTime(), slot.GetEndTime().AsTime())
	}
	c.owner.p3Post(t, group.GetName()+":publish", &alarmv1.PublishOnCallGroupRequest{Etag: group.GetEtag()}, &group)
	require.Positive(t, group.GetRevision())
	require.NotNil(t, group.GetEffectiveTime())
}

func (c *coldTenant) exportAlarms(t *testing.T, start time.Time, outsider tenantAPI) {
	t.Helper()
	updates := c.owner.pushClients(t, p3TaskSubscription())
	for _, kind := range []string{"RECORDS", "STATISTICS"} {
		var task alarmv1.AlarmExportTask
		query := &alarmv1.AlarmExportQuery{
			StartTime: timestamppb.New(start.Add(-time.Second)), EndTime: timestamppb.New(clock.Real().Now().UTC()),
		}
		if kind == "RECORDS" {
			query.AlarmId = p3ID(t, c.alarm.GetName())
		}
		c.owner.p3Post(t, "alarmExportTasks", &alarmv1.AlarmExportTask{Kind: kind, Query: query}, &task)
		c.owner.p3Await(t, task.GetName(), &task, func() bool { return task.GetState() >= alarmv1.AlarmExportTask_STATE_SUCCEEDED })
		require.Equal(t, alarmv1.AlarmExportTask_STATE_SUCCEEDED, task.GetState(), task.GetError().GetMessage())
		require.EqualValues(t, 100, task.GetProgressPercent())
		require.Equal(t, kind, task.GetKind())
		updates.p3TaskSucceeded(t, task.GetName())
		outsider.p3Hidden(t, task.GetName(), "ALARM_EXPORT_TASK_NOT_FOUND")
		var link alarmv1.GenerateAlarmExportTaskDownloadUrlResponse
		c.owner.p3Post(t, task.GetName()+":generateDownloadUrl", &alarmv1.GenerateAlarmExportTaskDownloadUrlRequest{}, &link)
		raw := p3Download(t, link.GetDownloadUrl(), link.GetExpireTime(), c.tenantID, 15*time.Minute)
		digest := sha256.Sum256(raw)
		require.Equal(t, digest[:], task.GetResult().GetSha256())
		require.EqualValues(t, len(raw), task.GetResult().GetSizeBytes())
		rows := deviceCSV(t, raw)
		require.GreaterOrEqual(t, len(rows), 2)
		require.EqualValues(t, len(rows)-1, task.GetResult().GetRowCount())
		if kind == "RECORDS" {
			c.verifyAlarmRecordsCSV(t, rows)
		} else {
			verifyAlarmStatisticsCSV(t, rows)
		}
	}
}

func (c *coldTenant) verifyAlarmRecordsCSV(t *testing.T, rows [][]string) {
	t.Helper()
	require.Equal(t, []string{
		"record_id", "created_at", "alarm_id", "policy_id", "policy_revision", "product_id", "device_id", "action_id",
		"mid", "root_mid", "change", "reason", "actor", "hit_count", "revision", "notification_id",
	}, rows[0])
	seen := map[string]bool{}
	changes := map[string]int{}
	var previous time.Time
	for _, row := range rows[1:] {
		require.False(t, seen[row[0]])
		seen[row[0]] = true
		stamp, err := time.Parse(time.RFC3339Nano, row[1])
		require.NoError(t, err)
		require.False(t, stamp.Before(previous))
		previous = stamp
		require.Equal(t, p3ID(t, c.alarm.GetName()), row[2])
		require.Equal(t, c.alarm.GetPolicyId(), row[3])
		require.NotContains(t, strings.Join(row, ","), coldNote)
		changes[row[10]]++
		if row[10] == "RAISED" || row[10] == "CLEARED" {
			require.Equal(t, strconv.FormatInt(c.alarm.GetOpeningRevision(), 10), row[4])
			require.Equal(t, c.b, row[6])
			require.NotEmpty(t, row[7])
		}
	}
	require.Equal(t, 1, changes["RAISED"])
	require.Equal(t, 1, changes["CLEARED"])
	require.Equal(t, 1, changes["CLOSED"])
}

func verifyAlarmStatisticsCSV(t *testing.T, rows [][]string) {
	t.Helper()
	require.Len(t, rows, 2)
	require.Equal(t, []string{
		"key", "instance_count", "active_count", "hit_count", "acknowledged_count", "cleared_count", "automatic_count",
		"manual_count", "unacknowledged_count", "acknowledge_sum_ms", "clear_sum_ms", "mtta_ms", "mttr_ms",
	}, rows[0])
	require.Equal(t, []string{"ALL", "1", "0", "1", "1", "1", "1", "0", "0"}, rows[1][:9])
}
