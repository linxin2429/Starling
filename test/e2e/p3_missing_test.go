//go:build e2e

package e2e

import (
	"net/http"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// TestP3MissingPoint 验证在线设备的单点缺报。湿度一直上报，另一台设备持续正常上报温度。
func TestP3MissingPoint(t *testing.T) {
	duplicate := p3TimerEnabled(t)
	step := time.Second
	if interval := os.Getenv("IOT_E2E_P3_MISSING_INTERVAL"); interval != "" {
		require.Equal(t, "10s", interval, "指定原时长验收时每 10 秒上报湿度")
		step = 10 * time.Second
	}
	tenant, owner := newGateway(t).tenantAdmin(t)
	product := p3Product(t, owner, false)
	a, first := p3Connect(t, product, owner, "freezer-A")
	b, second := p3Connect(t, product, owner, "freezer-B")
	c := &coldTenant{
		tenantID: tenant.id, tenantCode: tenant.code, owner: owner, product: product,
		a: p3ID(t, a.GetName()), b: p3ID(t, b.GetName()),
	}
	c.policy = c.missingDraft(t, 10*time.Second)
	c.simulateMissing(t)
	if step != 10*time.Second {
		c.policy = c.missingDraft(t, step)
	}
	c.submit(t)
	c.waitActive(t)
	var timer *p3Timer
	if duplicate {
		timer = c.watchRaise(t)
	}
	start := clock.Real().Now().UTC().Truncate(time.Millisecond)
	require.Less(t, start.Sub(c.policy.GetEffectiveTime().AsTime()), 5*step, "已超过首报宽限的准备窗口")
	due := start.Add(15*step + step/2)
	for i := range 18 {
		at := start.Add(time.Duration(i) * step)
		p3At(t, at)
		p3Report(t, first, at, device.Properties{"humidity": 60.5, "temp": 6.5})
		fields := device.Properties{"humidity": 62.5}
		if i == 6 || i == 17 {
			fields["temp"] = 7.5
		}
		p3Report(t, second, at, fields)
		switch i {
		case 14:
			c.empty(t)
			if timer != nil {
				timer.freeze(t, due, step)
			}
		case 16:
			if timer != nil {
				timer.capture(t, step)
			}
		}
	}
	product.state(t, a, devicev1.Device_STATE_ONLINE)
	product.state(t, b, devicev1.Device_STATE_ONLINE)
	c.checkMissing(t, start, due, timer)
}

func (c *coldTenant) missingDraft(t *testing.T, step time.Duration) *alarmv1.AlarmPolicy {
	t.Helper()
	var policy alarmv1.AlarmPolicy
	c.owner.p3Post(t, "alarmPolicies", &alarmv1.AlarmPolicy{
		DisplayName: "仅监测温度缺报 " + step.String(), Level: 2, Spec: &alarmv1.AlarmPolicySpec{
			Kind:      alarmv1.AlarmKind_ALARM_KIND_MISSING_POINT,
			ProductId: p3ID(t, c.product.product.GetName()), ModelVersion: c.product.product.GetThingModelVersion(),
			DeviceIds: []string{c.a, c.b}, Identifier: "temp", Unit: "℃",
			Parameters: &alarmv1.AlarmParameters{
				RaiseAfter: durationpb.New(9 * step), FirstGrace: durationpb.New(12 * step), Lateness: durationpb.New(step / 2),
			},
		},
	}, &policy)
	return &policy
}

// 以固定 90 秒间隔、120 秒首报宽限、5 秒乱序预算分别检查 155 秒边界及恢复。
// 第 110 和 140 秒的模拟点、补传点都不具备有效上报资格。
func (c *coldTenant) simulateMissing(t *testing.T) {
	t.Helper()
	start := clock.Real().Now().UTC().Truncate(time.Second).Add(-4 * time.Minute)
	for _, tc := range []struct {
		end   time.Duration
		total int
	}{
		{155*time.Second - time.Millisecond, 0}, {155 * time.Second, 1}, {176 * time.Second, 2},
	} {
		request := &alarmv1.TestAlarmPolicyRequest{EndTime: timestamppb.New(start.Add(tc.end))}
		for _, item := range []struct {
			id     string
			second int
		}{
			{c.a, 0}, {c.a, 60}, {c.b, 60}, {c.b, 110}, {c.a, 120}, {c.b, 140}, {c.b, 170},
		} {
			elapsed := time.Duration(item.second) * time.Second
			if elapsed > tc.end {
				continue
			}
			at := timestamppb.New(start.Add(elapsed))
			request.Samples = append(request.Samples, &alarmv1.AlarmSample{
				DeviceId: item.id, Identifier: "temp", EventTime: at, ReceiveTime: at, Value: 7.5,
				Simulated: item.second == 110, Backfill: item.second == 140,
			})
		}
		var resp alarmv1.TestAlarmPolicyResponse
		c.owner.p3Post(t, c.policy.GetName()+":test", request, &resp)
		require.NotNil(t, resp.GetSimulation())
		require.False(t, resp.GetSimulation().GetTruncated())
		signals := resp.GetSimulation().GetSignals()
		require.Len(t, signals, tc.total, tc.end.String())
		for i, s := range signals {
			require.Equal(t, c.b, s.GetObject().GetDevice().GetDeviceId())
			require.Equal(t, []alarmv1.SignalKind{alarmv1.SignalKind_SIGNAL_KIND_RAISE, alarmv1.SignalKind_SIGNAL_KIND_CLEAR}[i], s.GetSignal())
			require.Equal(t, start.Add(time.Duration(150+20*i)*time.Second), s.GetEventTime().AsTime())
		}
	}
	c.empty(t)
}

func (c *coldTenant) checkMissing(t *testing.T, start, due time.Time, timer *p3Timer) {
	t.Helper()
	var page alarmv1.ListAlarmsResponse
	c.owner.p3Await(t, "alarms", &page, func() bool {
		return len(page.GetAlarms()) > 0 && page.GetAlarms()[0].GetState() == alarmv1.AlarmState_ALARM_STATE_CLEARED
	})
	require.Len(t, page.GetAlarms(), 1)
	a := page.GetAlarms()[0]
	require.Equal(t, c.b, a.GetObject().GetDevice().GetDeviceId())
	require.Equal(t, p3ID(t, c.policy.GetName()), a.GetPolicyId())
	require.EqualValues(t, 1, a.GetHitCount())
	require.Equal(t, "AUTO", a.GetClearMode())
	require.False(t, a.GetRaiseTime().AsTime().Before(due), "不应在最大间隔和乱序预算耗尽前开警")
	require.True(t, a.GetClearTime().AsTime().After(a.GetRaiseTime().AsTime()))
	if timer != nil {
		timer.redeliver(t)
		timer.waitForAcks(t)
	}
	var refreshed alarmv1.ListAlarmsResponse
	c.owner.call(t, http.MethodGet, "/api/v1/alarms", nil).decodePrivate(t, &refreshed)
	require.Len(t, refreshed.GetAlarms(), 1)
	require.Equal(t, a.GetName(), refreshed.GetAlarms()[0].GetName())
	require.Equal(t, a.GetRevision(), refreshed.GetAlarms()[0].GetRevision())
	window := dataRange(start.Add(-time.Second), clock.Real().Now().Add(time.Second))
	window.Set("alarmId", p3ID(t, a.GetName()))
	var records alarmv1.ListAlarmRecordsResponse
	c.owner.call(t, http.MethodGet, "/api/v1/alarmRecords?"+window.Encode(), nil).decodePrivate(t, &records)
	require.Empty(t, records.GetNextPageToken())
	counts := map[string]int{}
	for _, r := range records.GetAlarmRecords() {
		require.Equal(t, c.b, r.GetObject().GetDevice().GetDeviceId())
		counts[r.GetChange()]++
	}
	require.Equal(t, 1, counts["RAISED"])
	require.Equal(t, 1, counts["CLEARED"])
	require.Zero(t, counts["COUNT"])
	c.owner.p3Post(t, c.policy.GetName()+":disable", &alarmv1.DisableAlarmPolicyRequest{
		Etag: c.policy.GetEtag(), RequestId: uuid.NewV4().String(),
	}, c.policy)
	c.owner.p3Unread(t, 0, 0)
}
