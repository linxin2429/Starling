package biz

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMillisecondEligibility(t *testing.T) {
	t.Parallel()
	r := time.UnixMilli(1700000000000).Add(500 * time.Microsecond)
	require.Equal(t, time.Hour, ProductConfig{}.EffectiveThreshold())
	for _, tc := range []struct {
		delay time.Duration
		want  bool
	}{
		{-time.Millisecond, false},
		{-time.Microsecond, true},
		{0, true},
		{time.Minute, true},
		{time.Minute + time.Millisecond, false},
		{time.Hour, false},
	} {
		at := r.Add(-tc.delay)
		require.Equal(t, tc.want, Eligible(false, false, r, at, time.Minute), tc.delay)
		require.False(t, Eligible(true, false, r, at, time.Minute))
		require.False(t, Eligible(false, true, r, at, time.Minute))
	}
}

func TestPropertyEligibility(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	for _, tc := range []struct {
		name                          string
		top, point                    int64
		simulated                     bool
		eligible, backfill, corrected bool
	}{
		{name: "等于接收时间", top: 1700000000000, point: 1700000000000, eligible: true},
		{name: "时间下界", top: 1700000000000, point: 1699999940000, eligible: true},
		{name: "新报文旧点", top: 1700000000000, point: 1699999939999},
		{name: "补传报文新点", top: 1699999939999, point: 1700000000000, backfill: true},
		{name: "未来点", top: 1700000000000, point: 1700000000001},
		{name: "超前正好五分钟", top: 1700000000000, point: 1700000300000},
		{name: "已校正", top: 1700000000000, point: 1700000300001, corrected: true, eligible: true},
		{name: "模拟", top: 1700000000000, point: 1700000000000, simulated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := fmt.Sprintf(`{"id":1,"ts":%d,"rule_eligible":true,"params":{"power":{"time":%d,"value":9}}}`, tc.top, tc.point)
			e := sampleEnv(p, "thing/property/post", body)
			e.Simulated = tc.simulated
			got := evaluate(e, p)
			require.Len(t, got.events, 1)
			ev := got.events[0]
			require.Equal(t, tc.backfill, ev.Backfill)
			require.Equal(t, tc.corrected, ev.Corrected)
			require.Equal(t, tc.eligible, ev.Points[0].RuleEligible)
		})
	}
}

// 从遥测日志隔离的上报重放后，时间虽在范围内，原时段已登记缺口，不能再参与规则判断。
func TestDetachedReportIsNeverEligible(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	e := h.at(sampleEnv(h.p, "thing/property/post", `{"id":7,"params":{"power":2}}`), 1)
	e.Delivery.Detached = true
	require.NoError(t, h.run(t, e)[0].Err)
	require.Len(t, h.events, 1)
	require.False(t, h.events[0].Backfill)
	require.False(t, h.events[0].Points[0].RuleEligible)
	require.Equal(t, 1, h.points["rule.late"])
}

func TestEligibilityIndependentPerFinalPoint(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	e := h.at(sampleEnv(h.p, "thing/property/post", `{"id":7,"params":{
		"power":{"value":2,"time":1699999939999},
		"active":{"value":true,"time":1700000300001},
		"count":{"value":"123","time":1700000000001}}}`), 1)
	require.NoError(t, h.run(t, e)[0].Err)
	require.Len(t, h.events, 1)
	got := h.events[0]
	require.True(t, got.Corrected)
	require.Len(t, got.Points, 3)
	require.False(t, got.Points[0].RuleEligible)
	require.True(t, got.Points[1].RuleEligible)
	require.False(t, got.Points[2].RuleEligible)
	for _, key := range []string{"late", "future", "eligible"} {
		require.Equal(t, 1, h.points["rule."+key])
	}
	e = h.at(sampleEnv(h.p, "thing/batch/post", `{"id":"2","params":{"properties":{
		"power":[{"value":1,"time":1699999939999},{"value":2,"time":1700000000000}],
		"active":[{"value":true,"time":1700000000000}]}}}`), 2)
	require.NoError(t, h.run(t, e)[0].Err)
	require.Len(t, h.events, 3)
	require.True(t, h.events[1].Backfill)
	require.False(t, h.events[1].Points[0].RuleEligible)
	require.Len(t, h.events[2].Points, 2)
	require.True(t, h.events[2].Points[0].RuleEligible)
	require.True(t, h.events[2].Points[1].RuleEligible)
	require.Equal(t, 1, h.points["rule.backfill"])
	require.Equal(t, 3, h.points["rule.eligible"])
}

func TestPropertyGetUsesReceiveTime(t *testing.T) {
	t.Parallel()
	body := `{"id":"9","method":"thing.property.get","ts":1,"code":200,
	"data":{"power":{"value":5,"time":1},"active":true}}`
	for _, raw := range []bool{false, true} {
		h := newIngestDouble(t)
		e := sampleEnv(h.p, "thing/property/get_reply", body)
		if raw {
			e = sampleEnv(h.p, "thing/model/down_raw_reply", "encoded")
			h.decoded.Data = []byte(body)
		}
		e = h.at(e, 4)
		require.NoError(t, h.run(t, e)[0].Err)
		require.Len(t, h.events, 2)
		require.NotNil(t, h.events[0].Command)
		require.Len(t, h.events[1].Points, 1)
		pt := h.events[1].Points[0]
		require.Equal(t, e.ReceiveTime, pt.Time)
		require.True(t, pt.RuleEligible)
		require.Equal(t, e.Delivery.SourcePosition, h.events[1].Source)
	}
}
