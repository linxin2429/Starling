//go:build e2e

package e2e

import (
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// 使用固定的相对秒数，所有时间戳均在产品发布、创建设备、首次上线之后。
// 回读原始属性后才开始分析，完整性边界不由未知段或空页代替。
type p3Analysis struct {
	owner, scoped, outsider         tenantAPI
	product, states, integer, empty string
	start                           time.Time
}

func TestP3DataAnalysis(t *testing.T) {
	g := newGateway(t)
	tenant, owner := g.tenantAdmin(t)
	_, outsider := g.tenantAdmin(t)
	scoped := owner.tenantOperator(t, tenant, &iamv1.Role{
		Code: "my_data", DisplayName: "本人历史与导出", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
		Permissions: []string{"device:device:create", "data:property:read", "data:deviceState:read", "device:device:read", "data:dataExportTask:read", "data:dataExportTask:generateDownloadUrl"},
	})
	product := p3Product(t, owner, false)
	states, first := p3Connect(t, product, owner, "data-states")
	integer, second := p3Connect(t, product, owner, "data-integer")
	empty, _ := p3Connect(t, product, scoped, "data-empty")
	a := p3Analysis{
		owner: owner, scoped: scoped, outsider: outsider, product: product.product.GetName(),
		states: states.GetName(), integer: integer.GetName(), empty: empty.GetName(),
		start: clock.Real().Now().UTC().Truncate(time.Millisecond).Add(6 * time.Second),
	}
	a.rollup(t)
	a.sample(t, first, second)
	a.analyze(t)
	a.interpolate(t)
	a.export(t, tenant.id)
}

func (a p3Analysis) at(second int) time.Time {
	return a.start.Add(time.Duration(second) * time.Second)
}

func (a p3Analysis) sample(t *testing.T, first, second *device.Client) {
	t.Helper()
	for _, point := range []struct {
		second, state int
		seq           int64
		label         string
	}{
		{-5, 1, 1<<53 + 1, "before"},
		{0, 1, 0, ""},
		{10, 0, 1<<53 + 2, "=SUM(1,2)"},
		{20, 0, 1<<53 + 3, " ＋1"},
		{20, 4, 0, ""},
		{30, 9, 0, ""},
		{40, 1, 1<<53 + 4, `引号",逗号`},
		{60, 0, 1<<53 + 5, "excluded"},
	} {
		at := a.at(point.second)
		p3At(t, at)
		if point.seq == 0 {
			p3Report(t, second, at, device.Properties{"state": point.state})
		} else {
			p3Report(t, first, at, device.Properties{"state": point.state, "seq": point.seq, "label": point.label})
		}
	}
	a.raw(t, a.states, []int{-5, 10, 20, 40, 60})
	a.raw(t, a.integer, []int{0, 20, 30})
}

func (a p3Analysis) raw(t *testing.T, name string, seconds []int) {
	t.Helper()
	q := dataRange(a.at(-5), a.at(61))
	q.Set("propertyIds", "state")
	q.Set("sortDirection", datav1.SortDirection_SORT_DIRECTION_ASCENDING.String())
	var rows datav1.ListPropertyRecordsResponse
	a.owner.p3Await(t, name+"/propertyRecords?"+q.Encode(), &rows, func() bool { return len(rows.GetPropertyRecords()) >= len(seconds) })
	require.Empty(t, rows.GetNextPageToken())
	require.Len(t, rows.GetPropertyRecords(), len(seconds))
	for i, r := range rows.GetPropertyRecords() {
		require.Equal(t, a.at(seconds[i]).UnixMilli(), r.GetTs())
	}
}

func (a p3Analysis) analyze(t *testing.T) {
	t.Helper()
	q := dataRange(a.start, a.at(60))
	q.Set("property.propertyPath", "state")
	q.Set("property.runningValues", "1")
	q.Set("maxGap", "15s")
	q.Set("countWindow.size", "2")
	q.Set("countWindow.step", "1")
	suffix := "/deviceStates:analyze?" + q.Encode()
	var out datav1.AnalyzeDeviceStatesResponse
	a.owner.call(t, http.MethodGet, "/api/v1/"+a.states+suffix, nil).decode(t, &out)
	require.Equal(t, 25*time.Second, out.GetRunningDuration().AsDuration())
	require.Equal(t, 25*time.Second, out.GetStoppedDuration().AsDuration())
	require.Equal(t, 10*time.Second, out.GetUnknownDuration().AsDuration())
	require.EqualValues(t, 1, out.GetTransitionCount())
	require.Len(t, out.GetTransitions(), 1)
	transition := out.GetTransitions()[0]
	require.Equal(t, a.at(10), transition.GetChangeTime().AsTime())
	require.EqualValues(t, 1, transition.GetPreviousState().GetIntValue())
	require.Zero(t, transition.GetCurrentState().GetIntValue())
	require.Len(t, out.GetSegments(), 5)
	for i, want := range []struct {
		start, end, observations int
		state                    int64
	}{
		{0, 10, 0, 1}, {10, 35, 2, 0}, {35, 40, 0, -1}, {40, 55, 1, 1}, {55, 60, 0, -1},
	} {
		got := out.GetSegments()[i]
		require.Equal(t, a.at(want.start), got.GetStartTime().AsTime())
		require.Equal(t, a.at(want.end), got.GetEndTime().AsTime())
		require.Equal(t, a.at(want.end).Sub(a.at(want.start)), got.GetDuration().AsDuration())
		require.EqualValues(t, want.observations, got.GetObservationCount())
		require.Equal(t, i == 0, got.GetCarriedIn())
		require.Equal(t, want.state < 0, got.GetUnknown())
		if want.state < 0 {
			require.Nil(t, got.GetState())
		} else {
			require.Equal(t, want.state, got.GetState().GetIntValue())
		}
	}
	require.Len(t, out.GetCountWindows(), 1)
	counts := out.GetCountWindows()[0]
	require.Equal(t, a.at(10), counts.GetStartTime().AsTime())
	require.Equal(t, a.at(20), counts.GetEndTime().AsTime())
	require.Zero(t, counts.GetTransitionCount())
	require.Len(t, counts.GetFrequencies(), 1)
	require.EqualValues(t, 2, counts.GetFrequencies()[0].GetCount())
	for _, denied := range []tenantAPI{a.scoped, a.outsider} {
		denied.p3Hidden(t, a.states+suffix, "DATA_DEVICE_NOT_FOUND")
	}
	a.owner.call(t, http.MethodGet, "/api/v1/"+a.empty+suffix, nil).decode(t, &out)
	require.Equal(t, time.Minute, out.GetUnknownDuration().AsDuration())
	require.Zero(t, out.GetRunningDuration().AsDuration())
	require.Zero(t, out.GetStoppedDuration().AsDuration())
	require.Zero(t, out.GetTransitionCount())
	require.Len(t, out.GetSegments(), 1)
	require.True(t, out.GetSegments()[0].GetUnknown())
}

func (a p3Analysis) interpolate(t *testing.T) {
	t.Helper()
	path := a.product + "/propertyRecords:interpolate?"
	q := dataRange(a.start, a.at(30))
	q.Set("devices", a.integer)
	q.Set("propertyPaths", "state")
	q.Set("step", "10s")
	q.Set("mode", datav1.InterpolationMode_INTERPOLATION_MODE_LINEAR.String())
	for _, gap := range []int{20, 19} {
		q.Set("maxGap", strconv.Itoa(gap)+"s")
		var result datav1.InterpolatePropertyRecordsResponse
		a.owner.call(t, http.MethodGet, "/api/v1/"+path+q.Encode(), nil).decode(t, &result)
		require.Len(t, result.GetSeries(), 1)
		series := result.GetSeries()[0]
		require.Equal(t, a.integer, series.GetDevice())
		require.Equal(t, "state", series.GetPropertyPath())
		require.Len(t, series.GetPoints(), 3)
		for i, want := range []int64{1, 3, 4} {
			point := series.GetPoints()[i]
			require.Equal(t, a.at(10*i).UnixMilli(), point.GetTs())
			if i == 1 && gap == 19 {
				require.Equal(t, datav1.InterpolationQuality_INTERPOLATION_QUALITY_MISSING, point.GetQuality())
				require.Nil(t, point.GetValue())
				continue
			}
			if i == 1 {
				require.Equal(t, datav1.InterpolationQuality_INTERPOLATION_QUALITY_LINEAR, point.GetQuality())
				require.Equal(t, a.at(0).UnixMilli(), point.GetLeftTs())
				require.Equal(t, a.at(20).UnixMilli(), point.GetRightTs())
			} else {
				require.Equal(t, datav1.InterpolationQuality_INTERPOLATION_QUALITY_OBSERVED, point.GetQuality())
			}
			require.Equal(t, want, point.GetValue().GetIntValue())
		}
	}
	// 插值不写回属性历史或最新值。
	a.raw(t, a.integer, []int{0, 20, 30})
	var latest datav1.LatestProperties
	a.owner.call(t, http.MethodGet, "/api/v1/"+a.integer+"/latestProperties", nil).decode(t, &latest)
	require.Len(t, latest.GetSamples(), 1)
	require.Equal(t, "state", latest.GetSamples()[0].GetPropertyId())
	require.EqualValues(t, 9, latest.GetSamples()[0].GetValue().GetIntValue())
	q.Add("devices", a.empty)
	a.scoped.p3Hidden(t, path+q.Encode(), "DATA_DEVICE_NOT_FOUND")
	a.outsider.p3Hidden(t, path+q.Encode(), "DATA_DEVICE_NOT_FOUND")
}

func (a p3Analysis) rollup(t *testing.T) {
	t.Helper()
	body := &datav1.RollupPolicy{Product: a.product, PropertyPaths: []string{"state"}}
	var policy datav1.RollupPolicy
	a.owner.p3Post(t, "rollupPolicies", body, &policy)
	require.Equal(t, datav1.RollupPolicy_STATE_DISABLED, policy.GetState())
	require.Positive(t, policy.GetRevision())
	require.NotEmpty(t, policy.GetEtag())
	a.outsider.p3Hidden(t, policy.GetName(), "DATA_ROLLUP_POLICY_NOT_FOUND")
	duplicate := a.owner.call(t, http.MethodPost, "/api/v1/rollupPolicies", body)
	require.Equal(t, http.StatusConflict, duplicate.status)
	require.Equal(t, "DATA_ROLLUP_POLICY_EXISTS", duplicate.body.Reason)
	path := "/api/v1/" + policy.GetName() + "?updateMask=enabled"
	enable := &datav1.RollupPolicy{Etag: policy.GetEtag(), Enabled: new(true)}
	previous := policy.GetRevision()
	a.owner.call(t, http.MethodPatch, path, enable).decode(t, &policy)
	require.True(t, policy.GetEnabled())
	require.Greater(t, policy.GetRevision(), previous)
	stale := a.owner.call(t, http.MethodPatch, path, enable)
	require.Equal(t, http.StatusConflict, stale.status)
	require.Equal(t, "CONFLICT", stale.body.Reason)
	a.owner.p3Await(t, policy.GetName(), &policy, func() bool { return policy.GetState() == datav1.RollupPolicy_STATE_ACTIVE })
	require.NotNil(t, policy.GetHourStartTime())
	require.NotNil(t, policy.GetDayStartTime())
	end := a.start.Truncate(time.Hour)
	q := dataRange(end.Add(-time.Hour), end)
	q.Set("devices", a.states)
	q.Set("propertyPaths", "state")
	q.Set("granularity", datav1.RollupGranularity_ROLLUP_GRANULARITY_HOUR.String())
	var result datav1.QueryPropertyRollupsResponse
	a.owner.call(t, http.MethodGet, "/api/v1/"+a.product+"/propertyRollups:query?"+q.Encode(), nil).decode(t, &result)
	require.Len(t, result.GetSeries(), 1)
	require.Len(t, result.GetSeries()[0].GetWindows(), 1)
	require.Equal(t, datav1.RollupQuality_ROLLUP_QUALITY_NOT_COVERED, result.GetSeries()[0].GetWindows()[0].GetQuality())
	disable := &datav1.RollupPolicy{Etag: policy.GetEtag(), Enabled: new(false)}
	a.owner.call(t, http.MethodPatch, path, disable).decode(t, &policy)
	require.False(t, policy.GetEnabled())
	var list datav1.ListRollupPoliciesResponse
	a.owner.call(t, http.MethodGet, "/api/v1/rollupPolicies", nil).decode(t, &list)
	require.Len(t, list.GetRollupPolicies(), 1)
	require.Equal(t, policy.GetName(), list.GetRollupPolicies()[0].GetName())
}
