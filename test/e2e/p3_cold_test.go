//go:build e2e

package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// coldTenant 的 owner 拥有 A、B 的访问权且是唯一收件人。scoped 创建 A，reader 无告警权限。
type coldTenant struct {
	owner, scoped, reader        tenantAPI
	product                      *sdkTestProduct
	tenantID, tenantCode, userID string
	a, b                         string
	clients                      [2]*device.Client
	route                        *notifyv1.NotificationRoute
	policy                       *alarmv1.AlarmPolicy
	alarm                        *alarmv1.Alarm
	authorized, limited, denied  pushPair
	reports                      []string
}

func newColdTenant(t *testing.T, g *gateway) *coldTenant {
	t.Helper()
	tenant, owner := g.tenantAdmin(t)
	c := &coldTenant{owner: owner, tenantID: tenant.id, tenantCode: tenant.code, userID: owner.p3User(t)}
	c.scoped = owner.tenantOperator(t, tenant, &iamv1.Role{
		Code: "freezer_a", DisplayName: "仅管理冷柜 A", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
		Permissions: []string{"device:device:create", "device:device:read", "alarm:alarm:read", "alarm:alarm:statistics"},
	})
	c.reader = owner.tenantOperator(t, tenant, &iamv1.Role{
		Code: "inventory", DisplayName: "仅查看设备", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
		Permissions: []string{"device:device:read"},
	})
	c.product = p3Product(t, owner, true)
	a, ca := p3Connect(t, c.product, c.scoped, "freezer-A")
	b, cb := p3Connect(t, c.product, owner, "freezer-B")
	c.a = p3ID(t, a.GetName())
	c.b = p3ID(t, b.GetName())
	c.clients = [2]*device.Client{ca, cb}
	require.Equal(t, http.StatusOK, c.scoped.call(t, http.MethodGet, "/api/v1/"+a.GetName(), nil).status)
	c.scoped.p3Hidden(t, b.GetName(), "DEVICE_NOT_FOUND")
	c.route = owner.p3InboxRoute(t, c.userID)
	return c
}

func (c *coldTenant) spec(t *testing.T, interval time.Duration) *alarmv1.AlarmPolicySpec {
	t.Helper()
	return &alarmv1.AlarmPolicySpec{
		Kind:      alarmv1.AlarmKind_ALARM_KIND_THRESHOLD,
		ProductId: p3ID(t, c.product.product.GetName()), ModelVersion: c.product.product.GetThingModelVersion(),
		Identifier: "temp", Unit: "℃",
		Parameters: &alarmv1.AlarmParameters{
			Threshold: new(8.0), ClearThreshold: new(5.0), RaiseAfter: durationpb.New(5 * interval),
			ClearAfter: durationpb.New(interval), MaxGap: durationpb.New(3 * interval / 2), Lateness: durationpb.New(0),
		},
	}
}

func (c *coldTenant) draft(t *testing.T, interval time.Duration) *alarmv1.AlarmPolicy {
	t.Helper()
	var template alarmv1.AlarmTemplate
	c.owner.p3Post(t, "alarmTemplates", &alarmv1.AlarmTemplate{
		DisplayName: "冷柜温度 " + interval.String(), Spec: c.spec(t, interval), Overridable: []string{"threshold", "clear_threshold"},
	}, &template)
	c.owner.p3Post(t, template.GetName()+":publish", &alarmv1.PublishAlarmTemplateRequest{Etag: template.GetEtag()}, &template)
	require.Positive(t, template.GetRevision())
	var policy alarmv1.AlarmPolicy
	c.owner.p3Post(t, "alarmPolicies", &alarmv1.AlarmPolicy{
		DisplayName: "冷柜越限 " + interval.String(), Level: 3,
		TemplateId: p3ID(t, template.GetName()), TemplateRevision: template.GetRevision(),
		Route: &alarmv1.AlarmRoute{RouteId: p3ID(t, c.route.GetName()), RouteRevision: c.route.GetRevision()}, NotifyClear: true,
		Spec: &alarmv1.AlarmPolicySpec{
			DeviceIds: []string{c.a, c.b},
			Overrides: []*alarmv1.AlarmOverride{{DeviceId: c.b, Parameters: &alarmv1.AlarmParameters{Threshold: new(6.0), ClearThreshold: new(4.0)}}},
		},
	}, &policy)
	require.Zero(t, policy.GetActiveRevision())
	var preview alarmv1.PreviewAlarmPolicyResponse
	c.owner.p3Post(t, policy.GetName()+":preview", &alarmv1.PreviewAlarmPolicyRequest{}, &preview)
	require.EqualValues(t, 2, preview.GetObjectCount())
	require.Zero(t, preview.GetActiveCount())
	require.Empty(t, preview.GetDiagnostics())
	require.False(t, preview.GetTruncated())
	return &policy
}

func (c *coldTenant) rejectInvalid(t *testing.T, foreign string) {
	t.Helper()
	for _, tc := range []struct {
		name   string
		mutate func(*alarmv1.AlarmPolicySpec)
	}{
		{"恢复值反序", func(s *alarmv1.AlarmPolicySpec) { s.Parameters.ClearThreshold = new(9.0) }},
		{"物理单位不符", func(s *alarmv1.AlarmPolicySpec) { s.Unit = "℉" }},
		{"异租户冷柜", func(s *alarmv1.AlarmPolicySpec) { s.DeviceIds = []string{foreign} }},
	} {
		spec := c.spec(t, time.Minute)
		spec.DeviceIds = []string{c.a}
		tc.mutate(spec)
		r := c.owner.call(t, http.MethodPost, "/api/v1/alarmPolicies", &alarmv1.AlarmPolicy{
			DisplayName: tc.name, Level: 3, Spec: spec,
			Route: &alarmv1.AlarmRoute{RouteId: p3ID(t, c.route.GetName()), RouteRevision: c.route.GetRevision()},
		})
		if r.status/100 == 2 {
			var draft alarmv1.AlarmPolicy
			r.decode(t, &draft)
			r = c.owner.call(t, http.MethodPost, "/api/v1/"+draft.GetName()+":publish", &alarmv1.PublishAlarmPolicyRequest{Etag: draft.GetEtag()})
			var current alarmv1.AlarmPolicy
			c.owner.call(t, http.MethodGet, "/api/v1/"+draft.GetName(), nil).decode(t, &current)
			require.Zero(t, current.GetActiveRevision(), tc.name)
			require.Zero(t, current.GetDesiredRevision(), tc.name)
		}
		require.Contains(t, []int{http.StatusBadRequest, http.StatusNotFound}, r.status, tc.name)
		require.NotEmpty(t, r.body.Reason, tc.name)
	}
}

func coldTemperature(i int) float64 {
	if i < 6 {
		return 7
	}
	return 4
}

// 虚拟时间固定 420 秒，独立构造期望，不调用服务端阈值、游标或定时器实现。
func (c *coldTenant) simulate(t *testing.T, policy *alarmv1.AlarmPolicy) {
	t.Helper()
	start := clock.Real().Now().UTC().Truncate(time.Second).Add(-10 * time.Minute)
	for _, tc := range []struct {
		name                     string
		gap, simulated, backfill bool
	}{
		{name: "连续"},
		{name: "缺第三和第四个点", gap: true},
		{name: "仅模拟输入", simulated: true},
		{name: "仅补发输入", backfill: true},
	} {
		req := &alarmv1.TestAlarmPolicyRequest{EndTime: timestamppb.New(start.Add(420 * time.Second))}
		for i := range 8 {
			at := timestamppb.New(start.Add(time.Duration(i) * time.Minute))
			for _, id := range []string{c.a, c.b} {
				if tc.gap && id == c.b && (i == 2 || i == 3) {
					continue
				}
				req.Samples = append(req.Samples, &alarmv1.AlarmSample{
					DeviceId: id, Identifier: "temp", EventTime: at, ReceiveTime: at, Value: coldTemperature(i),
					Simulated: tc.simulated, Backfill: tc.backfill,
				})
			}
		}
		var result alarmv1.TestAlarmPolicyResponse
		c.owner.p3Post(t, policy.GetName()+":test", req, &result)
		require.NotNil(t, result.GetSimulation(), tc.name)
		require.False(t, result.GetSimulation().GetTruncated(), tc.name)
		signals := result.GetSimulation().GetSignals()
		if tc.gap || tc.simulated || tc.backfill {
			require.Empty(t, signals, tc.name)
			continue
		}
		require.Len(t, signals, 2)
		for i, want := range []alarmv1.SignalKind{alarmv1.SignalKind_SIGNAL_KIND_RAISE, alarmv1.SignalKind_SIGNAL_KIND_CLEAR} {
			require.Equal(t, c.b, signals[i].GetObject().GetDevice().GetDeviceId())
			require.Equal(t, want, signals[i].GetSignal())
			require.Equal(t, start.Add(time.Duration(5+2*i)*time.Minute), signals[i].GetEventTime().AsTime())
		}
	}
	var untouched alarmv1.AlarmPolicy
	c.owner.call(t, http.MethodGet, "/api/v1/"+policy.GetName(), nil).decode(t, &untouched)
	require.True(t, proto.Equal(policy, &untouched), "试跑不得修改策略")
	c.empty(t)
}

func (c *coldTenant) empty(t *testing.T) {
	t.Helper()
	var list alarmv1.ListAlarmsResponse
	c.owner.call(t, http.MethodGet, "/api/v1/alarms", nil).decode(t, &list)
	require.Empty(t, list.GetAlarms())
	c.owner.p3Unread(t, 0, 0)
}

func (c *coldTenant) publish(t *testing.T, interval time.Duration) {
	t.Helper()
	policy := c.draft(t, time.Minute)
	c.simulate(t, policy)
	if interval != time.Minute {
		policy = c.draft(t, interval)
	}
	c.policy = policy
	c.submit(t)
}

func (c *coldTenant) submit(t *testing.T) {
	t.Helper()
	c.owner.p3Post(t, c.policy.GetName()+":publish", &alarmv1.PublishAlarmPolicyRequest{
		Etag: c.policy.GetEtag(), RequestId: uuid.NewV4().String(),
	}, c.policy)
	require.Positive(t, c.policy.GetDesiredRevision())
}

func (c *coldTenant) waitActive(t *testing.T) {
	t.Helper()
	desired := c.policy.GetDesiredRevision()
	c.owner.p3Await(t, c.policy.GetName(), c.policy, func() bool {
		return c.policy.GetSyncStatus() == "ACTIVE" && c.policy.GetActiveRevision() == desired && c.policy.GetEffectiveTime() != nil
	})
	require.Equal(t, desired, c.policy.GetDesiredRevision())
	require.NotEmpty(t, c.policy.GetBindingId())
	require.NotEmpty(t, c.policy.GetVersionId())
	p3At(t, c.policy.GetEffectiveTime().AsTime())
}

func (c *coldTenant) subscribe(t *testing.T) {
	t.Helper()
	const alarm = pushv1.UpdateType_UPDATE_TYPE_ALARM
	const inbox = pushv1.UpdateType_UPDATE_TYPE_INBOX
	sub := &pushv1.Subscription{
		SubscriptionId: "cold", Devices: []string{"devices/" + c.a, "devices/" + c.b}, Types: []pushv1.UpdateType{alarm, inbox},
	}
	c.authorized = c.owner.pushClients(t, sub)
	c.limited = c.scoped.startPushClients(t, sub)
	c.limited.expect(t, 20*time.Second, func(f *pushv1.ServerFrame) bool {
		s := f.GetSubscription()
		if s == nil {
			return false
		}
		require.ElementsMatch(t, sub.GetTypes(), s.GetActiveTypes())
		require.Empty(t, s.GetDeniedTypes())
		require.Equal(t, []string{"devices/" + c.b}, s.GetUnavailableDevices())
		return true
	})
	c.denied = c.reader.startPushClients(t, sub)
	c.denied.expect(t, 20*time.Second, func(f *pushv1.ServerFrame) bool {
		s := f.GetSubscription()
		if s == nil {
			return false
		}
		require.Equal(t, []pushv1.UpdateType{inbox}, s.GetActiveTypes())
		require.Equal(t, []pushv1.UpdateType{alarm}, s.GetDeniedTypes())
		return true
	})
}

func coldInterval(t *testing.T) time.Duration {
	t.Helper()
	if raw := os.Getenv("IOT_E2E_P3_COLD_INTERVAL"); raw != "" {
		step, err := time.ParseDuration(raw)
		require.NoError(t, err)
		require.GreaterOrEqual(t, step, 2*time.Second)
		require.LessOrEqual(t, step, time.Minute)
		require.Zero(t, step%(2*time.Millisecond), "1.5 倍最大采样间隔应落在毫秒边界")
		return step
	}
	return 4 * time.Second
}

// coldGate 供双副本验收使用。两个租户的策略均已生效、首个样本尚未发送时，把租户 ID 的 SHA-256 逐行交给外部检查程序，
// 只有它确认两个规则副本对两个租户都持有一致的目录租约后才放行。
func coldGate(t *testing.T, callers []*coldTenant) {
	t.Helper()
	path := os.Getenv("IOT_E2E_P3_COLD_GATE")
	if path == "" {
		return
	}
	require.True(t, filepath.IsAbs(path), "检查程序须为绝对路径")
	var input strings.Builder
	for _, c := range callers {
		sum := sha256.Sum256([]byte(uuid.MustParse(c.tenantID).String()))
		input.WriteString(hex.EncodeToString(sum[:]) + "\n")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path)
	cmd.Stdin = strings.NewReader(input.String())
	raw, err := cmd.Output()
	require.NoError(t, err, "双副本检查未放行")
	type report struct {
		OK         bool   `json:"ok"`
		Action     string `json:"action"`
		Containers int    `json:"containers"`
		Healthy    int    `json:"healthy"`
		Catalogs   int    `json:"catalogs"`
		Active     int    `json:"active"`
		Leases     int    `json:"leases"`
		Aligned    int    `json:"aligned"`
	}
	var got report
	require.NoError(t, json.Unmarshal(raw, &got))
	require.Equal(t, report{
		OK: true, Action: "check", Containers: 2, Healthy: 2, Catalogs: 2, Active: 2, Leases: 4, Aligned: 4,
	}, got)
}

func TestP3ColdChain(t *testing.T) {
	redeliver := p3TimerEnabled(t)
	g := newGateway(t)
	interval := coldInterval(t)
	first, second := newColdTenant(t, g), newColdTenant(t, g)
	first.rejectInvalid(t, second.b)
	first.publish(t, interval)
	second.publish(t, interval)
	callers := []*coldTenant{first, second}
	for _, c := range callers {
		c.waitActive(t)
		c.subscribe(t)
	}
	first.schedules(t)
	var timer *p3Timer
	if redeliver {
		timer = first.watchRaise(t)
	}
	coldGate(t, callers)
	start := clock.Real().Now().UTC().Truncate(time.Millisecond)
	for i := range 8 {
		at := start.Add(time.Duration(i) * interval)
		p3At(t, at)
		if timer != nil && i == 5 {
			timer.capture(t, interval)
		}
		for _, c := range callers {
			for j, client := range c.clients {
				msg := p3Report(t, client, at, device.Properties{"temp": coldTemperature(i), "seq": int64(i + 1)})
				if j == 1 {
					c.reports = append(c.reports, msg)
				}
			}
		}
		if i == 4 {
			for _, c := range callers {
				c.empty(t)
			}
			if timer != nil {
				timer.freeze(t, start.Add(5*interval), interval)
			}
		}
		if i == 5 {
			for _, c := range callers {
				c.acknowledge(t)
			}
			if timer != nil {
				timer.redeliver(t)
			}
		}
	}
	if timer != nil {
		timer.waitForAcks(t)
	}
	first.verify(t, start, second.owner)
	second.verify(t, start, first.owner)
	first.invalidTemperature(t)
	first.exportAlarms(t, start, second.owner)
}
