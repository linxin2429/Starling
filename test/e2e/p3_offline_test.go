//go:build e2e

package e2e

import (
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// TestP3OfflineDuration 验证离线时长告警。断开时刻由接入节点给出，精度高于规则状态，派发前还要向 device 核对。
// B 断开超过时长后只开一次警，重新上线后自动恢复。A 一直在线，不应出现告警。
func TestP3OfflineDuration(t *testing.T) {
	const raiseAfter = 3 * time.Second
	tenant, owner := newGateway(t).tenantAdmin(t)
	product := p3Product(t, owner, false)
	a, _ := p3Connect(t, product, owner, "freezer-A")
	b, cfg := product.device(t, "freezer-B")
	connect := func() func() {
		client, err := device.New(cfg)
		require.NoError(t, err)
		stop := sdkRun(t, client)
		product.state(t, b, devicev1.Device_STATE_ONLINE)
		return stop
	}
	stop := connect()
	c := &coldTenant{
		tenantID: tenant.id, tenantCode: tenant.code, owner: owner, product: product,
		a: p3ID(t, a.GetName()), b: p3ID(t, b.GetName()), policy: &alarmv1.AlarmPolicy{},
	}
	owner.p3Post(t, "alarmPolicies", &alarmv1.AlarmPolicy{
		DisplayName: "离线时长", Level: 2, Spec: &alarmv1.AlarmPolicySpec{
			Kind:      alarmv1.AlarmKind_ALARM_KIND_OFFLINE_DURATION,
			ProductId: p3ID(t, product.product.GetName()), DeviceIds: []string{c.a, c.b},
			Parameters: &alarmv1.AlarmParameters{RaiseAfter: durationpb.New(raiseAfter)},
		},
	}, c.policy)
	c.submit(t)
	c.waitActive(t)
	c.empty(t)

	offline := clock.Real().Now()
	stop()
	product.state(t, b, devicev1.Device_STATE_OFFLINE)
	var page alarmv1.ListAlarmsResponse
	owner.p3Await(t, "alarms", &page, func() bool { return len(page.GetAlarms()) > 0 })
	require.Len(t, page.GetAlarms(), 1)
	raised := page.GetAlarms()[0]
	require.Equal(t, c.b, raised.GetObject().GetDevice().GetDeviceId())
	require.Equal(t, p3ID(t, c.policy.GetName()), raised.GetPolicyId())
	require.False(t, raised.GetRaiseTime().AsTime().Before(offline.Add(raiseAfter)), "不应在离线时长届满前开警")

	connect()
	owner.p3Await(t, "alarms", &page, func() bool {
		return len(page.GetAlarms()) == 1 && page.GetAlarms()[0].GetState() == alarmv1.AlarmState_ALARM_STATE_CLEARED
	})
	require.Equal(t, raised.GetName(), page.GetAlarms()[0].GetName())
	require.EqualValues(t, 1, page.GetAlarms()[0].GetHitCount())
	owner.p3Post(t, c.policy.GetName()+":disable", &alarmv1.DisableAlarmPolicyRequest{
		Etag: c.policy.GetEtag(), RequestId: uuid.NewV4().String(),
	}, c.policy)
}
