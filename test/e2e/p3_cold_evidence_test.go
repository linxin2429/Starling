//go:build e2e

package e2e

import (
	"context"
	"net/http"
	"net/url"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/test/internal/pushclient"
)

const coldNote = "已核实 B 冷柜温度，等待自动恢复。"

func (c *coldTenant) acknowledge(t *testing.T) {
	t.Helper()
	var list alarmv1.ListAlarmsResponse
	c.owner.p3Await(t, "alarms", &list, func() bool { return len(list.GetAlarms()) > 0 })
	require.Len(t, list.GetAlarms(), 1)
	require.EqualValues(t, 1, list.GetTotalSize())
	a := list.GetAlarms()[0]
	require.Equal(t, alarmv1.AlarmState_ALARM_STATE_FIRING, a.GetState())
	require.Equal(t, c.b, a.GetObject().GetDevice().GetDeviceId())
	require.Equal(t, p3ID(t, c.product.product.GetName()), a.GetObject().GetDevice().GetProductId())
	require.Equal(t, p3ID(t, c.policy.GetName()), a.GetPolicyId())
	require.Equal(t, c.policy.GetActiveRevision(), a.GetOpeningRevision())
	require.EqualValues(t, 1, a.GetHitCount())
	require.EqualValues(t, 3, a.GetLevel())
	var ack, again alarmv1.Alarm
	req := &alarmv1.AcknowledgeAlarmRequest{Etag: a.GetEtag(), RequestId: uuid.NewV4().String()}
	c.owner.p3Post(t, a.GetName()+":acknowledge", req, &ack)
	require.Equal(t, alarmv1.AlarmState_ALARM_STATE_ACKNOWLEDGED, ack.GetState())
	require.NotNil(t, ack.GetAcknowledgeTime())
	c.owner.p3Post(t, a.GetName()+":acknowledge", req, &again)
	require.True(t, proto.Equal(&ack, &again))
	stale := c.owner.call(t, http.MethodPost, "/api/v1/"+a.GetName()+":addNote", &alarmv1.AddAlarmNoteRequest{
		Etag: a.GetEtag(), Content: coldNote,
	})
	require.Equal(t, http.StatusConflict, stale.status)
	require.Equal(t, "CONFLICT", stale.body.Reason)
	c.owner.p3Post(t, a.GetName()+":addNote", &alarmv1.AddAlarmNoteRequest{
		Etag: ack.GetEtag(), RequestId: uuid.NewV4().String(), Content: coldNote,
	}, &again)
	c.alarm = &again
}

// 获取设备应答中的报文 ID 对应的原始 mid，按持续段首样本独立复核两次业务联动的根。
func (c *coldTenant) inputRoots(t *testing.T, start time.Time) map[string]string {
	t.Helper()
	require.Len(t, c.reports, 8)
	window := dataRange(start.Add(-time.Second), clock.Real().Now().Add(time.Second))
	var logs datav1.ListMessageLogsResponse
	ids := make(map[string]string)
	c.owner.p3Await(t, "devices/"+c.b+"/messageLogs?"+window.Encode(), &logs, func() bool {
		for _, row := range logs.GetMessageLogs() {
			if row.GetMethod() == "thing.property.post" && !row.GetDuplicate() {
				ids[row.GetDeviceMessageId()] = row.GetMid()
			}
		}
		return len(ids) >= len(c.reports)
	})
	require.Len(t, ids, len(c.reports))
	for i, key := range c.reports {
		require.NotEmpty(t, ids[key])
		t.Logf("冷柜 B 采样 %d P3_SUCCESS_MID=%s", i+1, ids[key])
	}
	return map[string]string{"RAISED": ids[c.reports[0]], "CLEARED": ids[c.reports[6]]}
}

func (c *coldTenant) evidence(t *testing.T, start time.Time, window url.Values) map[string]bool {
	t.Helper()
	roots := c.inputRoots(t, start)
	id := p3ID(t, c.alarm.GetName())
	query := window.Encode() + "&alarmId=" + id
	var result alarmv1.ListAlarmRecordsResponse
	c.owner.p3Await(t, "alarmRecords?"+query, &result, func() bool {
		notifications := map[string]bool{}
		for _, r := range result.GetAlarmRecords() {
			if r.GetChange() == "NOTIFICATION" && r.GetNotificationId() != "" {
				notifications[r.GetNotificationId()] = true
			}
		}
		return len(notifications) >= 2
	})
	require.Empty(t, result.GetNextPageToken())
	changes := map[string]int{}
	actions, notifications := map[string]bool{}, map[string]bool{}
	for _, r := range result.GetAlarmRecords() {
		require.Equal(t, id, r.GetAlarmId())
		require.Equal(t, c.alarm.GetPolicyId(), r.GetPolicyId())
		changes[r.GetChange()]++
		switch r.GetChange() {
		case "NOTIFICATION":
			require.NotEmpty(t, r.GetNotificationId())
			require.False(t, notifications[r.GetNotificationId()], "同一请求重复生成了通知流水")
			notifications[r.GetNotificationId()] = true
		case "RAISED", "CLEARED":
			require.Equal(t, c.policy.GetBindingId(), r.GetBindingId())
			require.Equal(t, c.policy.GetVersionId(), r.GetVersionId())
			require.Equal(t, c.policy.GetActiveRevision(), r.GetPolicyRevision())
			require.Equal(t, c.b, r.GetObject().GetDevice().GetDeviceId())
			require.NotEmpty(t, r.GetActionId())
			require.NotEmpty(t, r.GetMid())
			require.NotEmpty(t, r.GetCausationMid())
			require.Equal(t, roots[r.GetChange()], r.GetRootMid(), r.GetChange())
			require.False(t, actions[r.GetActionId()])
			actions[r.GetActionId()] = true
			c.lookupEvidence(t, r, window)
			t.Logf("冷柜 %s ROOT_MID=%s ACTION_ID=%s MID=%s", r.GetChange(), r.GetRootMid(), r.GetActionId(), r.GetMid())
		case "NOTE":
			require.NotEmpty(t, r.GetNote())
			var note alarmv1.AlarmNote
			path := "/api/v1/" + r.GetNote() + "?createTime=" + url.QueryEscape(r.GetCreateTime().AsTime().Format(time.RFC3339Nano))
			c.owner.call(t, http.MethodGet, path, nil).decodePrivate(t, &note)
			require.Equal(t, coldNote, note.GetContent())
			require.Equal(t, id, note.GetAlarmId())
		case "ACKNOWLEDGED", "CLOSED":
			require.Equal(t, "user:"+c.userID, r.GetActor())
		}
	}
	for _, change := range []string{"RAISED", "CLEARED", "ACKNOWLEDGED", "NOTE", "CLOSED"} {
		require.Equal(t, 1, changes[change], change)
	}
	require.Len(t, notifications, 2)
	require.Len(t, actions, 2)
	return notifications
}

// 通过 SDK 原始发布能力发一条类型错误的温度值，记录 processor 实际拒绝路径。只输出关联标识。
func (c *coldTenant) invalidTemperature(t *testing.T) {
	t.Helper()
	id := idgen.NewString()
	at := clock.Real().Now()
	body, err := alink.EncodeRequest(alink.Request{
		ID: id, Timestamp: alink.NewTimestamp(at), Params: []byte(`{"temp":"not-a-number"}`),
	})
	require.NoError(t, err)
	name := topic.Build(topic.KindPropertyPost, c.product.product.GetProductKey(), "freezer-B", "")
	receipt, err := c.clients[1].Publish(probeCtx(t), name, body)
	require.NoError(t, err)
	require.True(t, receipt.Committed)
	var logs datav1.ListMessageLogsResponse
	var rejected *datav1.MessageLog
	window := dataRange(at.Add(-time.Second), at.Add(time.Minute))
	c.owner.p3Await(t, "devices/"+c.b+"/messageLogs?"+window.Encode(), &logs, func() bool {
		for _, row := range logs.GetMessageLogs() {
			if row.GetDeviceMessageId() == id {
				rejected = row
				return true
			}
		}
		return false
	})
	require.EqualValues(t, alink.CodePropertyType, rejected.GetCode())
	require.Equal(t, "tsl_rejected", rejected.GetReason())
	require.Zero(t, rejected.GetEventCount())
	_, err = idgen.Parse(rejected.GetMid())
	require.NoError(t, err)
	t.Logf("冷柜拒绝非法温度 P3_FAILURE_MID=%s", rejected.GetMid())
}

func (c *coldTenant) lookupEvidence(t *testing.T, want *alarmv1.AlarmRecord, window url.Values) {
	t.Helper()
	for key, value := range map[string]string{"mid": want.GetMid(), "rootMid": want.GetRootMid(), "actionId": want.GetActionId()} {
		var filtered alarmv1.ListAlarmRecordsResponse
		path := "/api/v1/alarmRecords?" + window.Encode() + "&" + key + "=" + value
		c.owner.call(t, http.MethodGet, path, nil).decode(t, &filtered)
		found := false
		for _, record := range filtered.GetAlarmRecords() {
			if record.GetName() == want.GetName() {
				require.True(t, proto.Equal(record, want))
				found = true
			}
		}
		require.True(t, found, "按 %s 反查应包含原转换", key)
	}
}

func (c *coldTenant) delivery(t *testing.T, ids map[string]bool, window url.Values, outsider tenantAPI) {
	t.Helper()
	const delivered = notifyv1.NotificationState_NOTIFICATION_STATE_DELIVERED
	var result notifyv1.ListNotificationsResponse
	c.owner.p3Await(t, "notifications?"+window.Encode(), &result, func() bool {
		var received int
		for _, n := range result.GetNotifications() {
			if n.GetState() == delivered {
				received++
			}
		}
		return received >= 2
	})
	require.Len(t, result.GetNotifications(), 2)
	require.Empty(t, result.GetNextPageToken())
	for _, notification := range result.GetNotifications() {
		id := p3ID(t, notification.GetName())
		require.True(t, ids[id])
		delete(ids, id)
		require.Equal(t, delivered, notification.GetState())
		require.Equal(t, "ALARM", notification.GetSource())
		require.Equal(t, c.route.GetName(), notification.GetRoute())
		require.Equal(t, c.route.GetRevision(), notification.GetRouteRevision())
		require.NotEmpty(t, notification.GetRootMid())
		require.EqualValues(t, 1, notification.GetCounts().GetTotal())
		require.EqualValues(t, 1, notification.GetCounts().GetDelivered())
		require.EqualValues(t, 1, notification.GetCounts().GetEverAccepted())
		require.Zero(t, notification.GetReceiptPending())
		path := "/api/v1/" + notification.GetName()
		var detail notifyv1.Notification
		c.owner.call(t, http.MethodGet, path, nil).decodePrivate(t, &detail)
		require.True(t, proto.Equal(notification, &detail))
		outsider.p3Hidden(t, notification.GetName(), p3NotifyMissing)
		var records notifyv1.ListDeliveriesResponse
		c.owner.call(t, http.MethodGet, path+"/deliveries?"+window.Encode(), nil).decodePrivate(t, &records)
		require.Len(t, records.GetDeliveries(), 1)
		target := records.GetDeliveries()[0]
		require.Equal(t, p3Inbox, target.GetChannelType())
		require.Equal(t, delivered, target.GetState())
		require.False(t, target.GetRetryable())
	}
	require.Empty(t, ids)
}

func (c *coldTenant) verify(t *testing.T, start time.Time, outsider tenantAPI) {
	t.Helper()
	c.owner.p3Await(t, c.alarm.GetName(), c.alarm, func() bool {
		return c.alarm.GetState() == alarmv1.AlarmState_ALARM_STATE_CLEARED
	})
	require.Equal(t, "AUTO", c.alarm.GetClearMode())
	require.NotNil(t, c.alarm.GetClearTime())
	require.EqualValues(t, 1, c.alarm.GetHitCount())
	require.NotNil(t, c.alarm.GetFirstEvidence())
	require.NotNil(t, c.alarm.GetLastEvidence())
	c.owner.p3Post(t, c.alarm.GetName()+":close", &alarmv1.CloseAlarmRequest{
		Etag: c.alarm.GetEtag(), RequestId: uuid.NewV4().String(), Conclusion: "RECOVERED",
	}, c.alarm)
	require.Equal(t, alarmv1.AlarmState_ALARM_STATE_CLOSED, c.alarm.GetState())
	require.Equal(t, "RECOVERED", c.alarm.GetConclusion())
	var inbox notifyv1.ListInboxMessagesResponse
	c.owner.p3Await(t, "inboxMessages", &inbox, func() bool { return len(inbox.GetInboxMessages()) >= 2 })
	messages := inbox.GetInboxMessages()
	require.Len(t, messages, 2)
	require.NotEqual(t, messages[0].GetName(), messages[1].GetName())
	window := dataRange(start.Add(-time.Second), clock.Real().Now().Add(time.Second))
	ids := c.evidence(t, start, window)
	c.delivery(t, ids, window, outsider)
	c.scope(t, outsider, window)
	c.pushed(t, messages)
	c.owner.p3Unread(t, 2, 0)
	for i, message := range messages {
		c.owner.p3CheckInbox(t, message, c.scoped, c.reader, outsider)
		c.owner.p3Unread(t, 1-int32(i), 0)
	}
	for _, other := range []tenantAPI{c.reader, c.scoped} {
		other.p3Unread(t, 0, 0)
	}
	c.noPrivateFrames(t)
	c.owner.p3Post(t, c.policy.GetName()+":disable", &alarmv1.DisableAlarmPolicyRequest{
		Etag: c.policy.GetEtag(), RequestId: uuid.NewV4().String(),
	}, c.policy)
}

func (c *coldTenant) scope(t *testing.T, outsider tenantAPI, window url.Values) {
	t.Helper()
	outsider.p3Hidden(t, c.policy.GetName(), "ALARM_POLICY_NOT_FOUND")
	outsider.p3Hidden(t, c.route.GetName(), p3NotifyMissing)
	for _, other := range []tenantAPI{c.scoped, outsider} {
		other.p3Hidden(t, c.alarm.GetName(), "ALARM_NOT_FOUND")
	}
	forbidden := c.reader.call(t, http.MethodGet, "/api/v1/"+c.alarm.GetName(), nil)
	require.Equal(t, http.StatusForbidden, forbidden.status)
	require.Equal(t, "PERMISSION_DENIED", forbidden.body.Reason)
	var visible alarmv1.ListAlarmsResponse
	c.scoped.call(t, http.MethodGet, "/api/v1/alarms?deviceIds="+c.a, nil).decode(t, &visible)
	require.Empty(t, visible.GetAlarms())
	require.Zero(t, visible.GetTotalSize())
	window.Set("endTime", clock.Real().Now().UTC().Format(time.RFC3339Nano))
	path := "/api/v1/alarms:statistics?" + window.Encode()
	var totals alarmv1.AlarmStatistics
	c.owner.call(t, http.MethodGet, path, nil).decode(t, &totals)
	summary := totals.GetSummary()
	require.EqualValues(t, 1, summary.GetInstanceCount())
	require.EqualValues(t, 1, summary.GetAcknowledgedCount())
	require.EqualValues(t, 1, summary.GetClearedCount())
	require.EqualValues(t, 1, summary.GetAutomaticCount())
	require.Zero(t, summary.GetActiveCount())
	c.scoped.call(t, http.MethodGet, path+"&deviceIds="+c.a, nil).decode(t, &totals)
	require.Zero(t, totals.GetSummary().GetInstanceCount())
}

// 实际到达时间由 WS、SSE 客户端各自记录。REST 基线只用于核对对象和修订，不替代推送证据。
func (c *coldTenant) pushed(t *testing.T, messages []*notifyv1.InboxMessage) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for i, link := range c.authorized {
		expected := map[string]int64{}
		for _, m := range messages {
			expected[m.GetName()] = m.GetRevision()
		}
		changes := map[pushv1.AlarmUpdate_Change]bool{}
		var revision int64
		for len(expected) > 0 || !changes[pushv1.AlarmUpdate_CHANGE_CLOSED] {
			select {
			case <-ctx.Done():
				t.Fatalf("推送通道 %d 未完整接收到开警、恢复、处置和收件变化", i)
			case entry := <-link.inbox:
				require.NoError(t, entry.err)
				require.NoError(t, pushclient.FrameError(entry.frame))
				require.Nil(t, entry.frame.GetDataLoss())
				if u := entry.frame.GetAlarm(); u != nil {
					require.Equal(t, c.alarm.GetName(), u.GetAlarm())
					require.Equal(t, "devices/"+c.b, u.GetDevice())
					require.False(t, u.GetPlatform())
					require.Greater(t, u.GetRevision(), revision)
					revision = u.GetRevision()
					require.NotNil(t, u.GetUpdateTime())
					require.LessOrEqual(t, entry.at.Sub(u.GetUpdateTime().AsTime()), 5*time.Second)
					changes[u.GetChange()] = true
				}
				if m := entry.frame.GetInbox(); m != nil {
					require.Equal(t, pushv1.InboxUpdate_CHANGE_CREATED, m.GetChange())
					require.Contains(t, expected, m.GetInboxMessage())
					require.Equal(t, expected[m.GetInboxMessage()], m.GetRevision())
					delete(expected, m.GetInboxMessage())
				}
			}
		}
		require.True(t, changes[pushv1.AlarmUpdate_CHANGE_RAISED])
		require.True(t, changes[pushv1.AlarmUpdate_CHANGE_CLEARED])
		require.Equal(t, c.alarm.GetRevision(), revision)
	}
}

func (c *coldTenant) noPrivateFrames(t *testing.T) {
	t.Helper()
	// 从订阅生效到两封信已读和删除均已结束，检查同一输入在两个不可见身份上的整个接收区间。
	for _, pair := range []pushPair{c.denied, c.limited} {
		for _, link := range pair {
			for range len(link.inbox) {
				entry := <-link.inbox
				require.NoError(t, entry.err)
				require.NoError(t, pushclient.FrameError(entry.frame))
				require.Nil(t, entry.frame.GetDataLoss())
				require.Nil(t, entry.frame.GetAlarm())
				require.Nil(t, entry.frame.GetInbox())
			}
		}
	}
}
