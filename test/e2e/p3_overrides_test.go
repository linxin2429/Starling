//go:build e2e

package e2e

import (
	"net/http"
	"strconv"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// TestP3AlarmOverrides 先让 B 缺少第三和第四个样本，再运行独立的策略交接。
// 第二轮两台设备均越限，只修改 B 的参数。A 在新修订中必须保留原计时，B 的旧计时必须失效。
func TestP3AlarmOverrides(t *testing.T) {
	c := newColdTenant(t, newGateway(t))
	step := coldInterval(t)
	c.policy = c.draft(t, step)
	c.submit(t)
	c.waitActive(t)
	original := c.policy.GetActiveRevision()
	c.missingPair(t, step)
	c.editOverride(t)
	c.switchOverride(t, step)
	version := c.policy.GetActiveRevision()
	require.Greater(t, version, original)
	checkColdOverride(t, c.overrideAt(t, version), c.b, 9, 0)
	checkColdOverride(t, c.overrideAt(t, original), c.b, 6, 4)
	c.owner.p3Post(t, c.policy.GetName()+":rollback", &alarmv1.RollbackAlarmPolicyRequest{
		Etag: c.policy.GetEtag(), Revision: original, RequestId: uuid.NewV4().String(),
	}, c.policy)
	require.Greater(t, c.policy.GetDesiredRevision(), version)
	c.waitActive(t)
	checkColdOverride(t, c.overrideAt(t, c.policy.GetActiveRevision()), c.b, 6, 4)
	c.owner.p3Post(t, c.policy.GetName()+":disable", &alarmv1.DisableAlarmPolicyRequest{
		Etag: c.policy.GetEtag(), RequestId: uuid.NewV4().String(),
	}, c.policy)
}

func (c *coldTenant) missingPair(t *testing.T, step time.Duration) {
	t.Helper()
	start := clock.Real().Now().UTC().Truncate(time.Millisecond)
	for i := range 8 {
		at := start.Add(time.Duration(i) * step)
		p3At(t, at)
		fields := device.Properties{"temp": coldTemperature(i), "seq": int64(i + 1)}
		p3Report(t, c.clients[0], at, fields)
		if i != 2 && i != 3 {
			p3Report(t, c.clients[1], at, fields)
		}
	}
	c.empty(t)
}

func (c *coldTenant) overrideAt(t *testing.T, revision int64) []*alarmv1.AlarmOverride {
	t.Helper()
	path := "/api/v1/" + c.policy.GetName() + "/alarmOverrides?revision=" + strconv.FormatInt(revision, 10)
	var list alarmv1.ListAlarmOverridesResponse
	c.owner.call(t, http.MethodGet, path, nil).decodePrivate(t, &list)
	require.Empty(t, list.GetNextPageToken())
	require.EqualValues(t, len(list.GetAlarmOverrides()), list.GetTotalSize())
	return list.GetAlarmOverrides()
}

func checkColdOverride(t *testing.T, rows []*alarmv1.AlarmOverride, id string, upper, lower float64) {
	t.Helper()
	require.Len(t, rows, 1)
	want := &alarmv1.AlarmOverride{DeviceId: id, Parameters: &alarmv1.AlarmParameters{Threshold: new(upper), ClearThreshold: new(lower)}}
	require.True(t, proto.Equal(want, rows[0]), "覆盖项必须保留原始稀疏字段，明确区分零与未提供")
}

func (c *coldTenant) editOverride(t *testing.T) {
	t.Helper()
	edit := c.policy.GetName() + ":batchUpdateOverrides"
	version, etag := c.policy.GetActiveRevision(), c.policy.GetEtag()
	erase := &alarmv1.AlarmOverride{DeviceId: c.b}
	next := &alarmv1.AlarmOverride{DeviceId: c.b, Parameters: &alarmv1.AlarmParameters{Threshold: new(9.0), ClearThreshold: new(0.0)}}
	write := func(token string, edits ...*alarmv1.AlarmOverride) gwReply {
		return c.owner.call(t, http.MethodPost, "/api/v1/"+edit, &alarmv1.BatchUpdateAlarmOverridesRequest{
			Etag: token, Overrides: edits, RequestId: uuid.NewV4().String(),
		})
	}
	bad := write(etag, erase, next)
	require.Equal(t, http.StatusBadRequest, bad.status, bad.body.Reason)
	require.Equal(t, "ALARM_OVERRIDE_INVALID", bad.body.Reason)
	checkColdOverride(t, c.overrideAt(t, 0), c.b, 6, 4)
	var reply alarmv1.BatchUpdateAlarmOverridesResponse
	write(etag, erase).decodePrivate(t, &reply)
	require.NotEqual(t, etag, reply.GetAlarmPolicy().GetEtag())
	require.Empty(t, c.overrideAt(t, 0))
	checkColdOverride(t, c.overrideAt(t, version), c.b, 6, 4)
	stale := write(etag, next)
	require.Equal(t, http.StatusConflict, stale.status, stale.body.Reason)
	require.Equal(t, errorx.ReasonConflict, stale.body.Reason)
	require.Empty(t, c.overrideAt(t, 0))
	write(reply.GetAlarmPolicy().GetEtag(), next).decodePrivate(t, &reply)
	c.policy = reply.GetAlarmPolicy()
	checkColdOverride(t, c.overrideAt(t, 0), c.b, 9, 0)
	require.Equal(t, version, c.policy.GetActiveRevision())
	var preview alarmv1.PreviewAlarmPolicyResponse
	c.owner.p3Post(t, c.policy.GetName()+":preview", &alarmv1.PreviewAlarmPolicyRequest{}, &preview)
	require.EqualValues(t, 2, preview.GetObjectCount())
	require.EqualValues(t, 1, preview.GetResetCount())
	require.Equal(t, []string{"WAIT_RESET"}, preview.GetDiagnostics())
	require.Zero(t, preview.GetActiveCount())
	require.False(t, preview.GetTruncated())
}

func (c *coldTenant) switchOverride(t *testing.T, step time.Duration) {
	t.Helper()
	start := clock.Real().Now().UTC().Truncate(time.Millisecond)
	for i := range 8 {
		at := start.Add(time.Duration(i) * step)
		p3At(t, at)
		temperature := 9.0
		if i >= 6 {
			temperature = 4
		}
		p3Report(t, c.clients[0], at, device.Properties{"temp": temperature, "seq": int64(i + 9)})
		p3Report(t, c.clients[1], at, device.Properties{"temp": coldTemperature(i), "seq": int64(i + 9)})
		switch i {
		case 3:
			c.submit(t)
		case 4:
			c.waitActive(t)
			cutover := c.policy.GetEffectiveTime().AsTime()
			t.Logf("仅修改 B 覆盖，实际切换早于 A 的原截止 %s", start.Add(5*step).Sub(cutover))
			require.True(t, cutover.After(start) && cutover.Before(start.Add(5*step)))
			c.empty(t)
		}
	}
	var list alarmv1.ListAlarmsResponse
	c.owner.p3Await(t, "alarms", &list, func() bool {
		return len(list.GetAlarms()) > 0 && list.GetAlarms()[0].GetState() == alarmv1.AlarmState_ALARM_STATE_CLEARED
	})
	require.Len(t, list.GetAlarms(), 1)
	require.EqualValues(t, 1, list.GetTotalSize())
	raised := list.GetAlarms()[0]
	require.Equal(t, c.a, raised.GetObject().GetDevice().GetDeviceId())
	require.Equal(t, c.policy.GetActiveRevision(), raised.GetOpeningRevision())
	require.Equal(t, c.policy.GetActiveRevision(), raised.GetLastSignalRevision())
	require.EqualValues(t, 1, raised.GetHitCount())
	require.Equal(t, "AUTO", raised.GetClearMode())
	require.Equal(t, start, raised.GetFirstEvidence().GetFirstTime().AsTime())
	require.False(t, raised.GetRaiseTime().AsTime().Before(start.Add(5*step)))
	require.Equal(t, start.Add(6*step), raised.GetLastEvidence().GetFirstTime().AsTime())
	var inbox notifyv1.ListInboxMessagesResponse
	c.owner.p3Await(t, "inboxMessages", &inbox, func() bool { return len(inbox.GetInboxMessages()) >= 2 })
	require.Len(t, inbox.GetInboxMessages(), 2)
}
