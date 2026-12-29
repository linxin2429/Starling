package service

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
)

const usageTenantID = "019ba570-0000-7000-8000-000000000001"

func checkUsageInput(t *testing.T, req proto.Message, valid bool) {
	t.Helper()
	err := protovalidate.Validate(req)
	if valid {
		require.NoError(t, err, "%T", req)
		return
	}
	// 无效输入应命中字段约束，不允许把 CEL 编译失败当作成功拦截。
	var violation *protovalidate.ValidationError
	require.ErrorAs(t, err, &violation, "%T", req)
}

// TestUsageBatchContract 对照同一调用链验证限额与用量请求的租户边界。
func TestUsageBatchContract(t *testing.T) {
	t.Parallel()
	ids := make([]string, 101)
	for i := range ids {
		ids[i] = fmt.Sprintf("019ba570-0000-7000-8000-%012d", i+1)
	}
	for _, tc := range []struct {
		name  string
		ids   []string
		valid bool
	}{
		{"empty", nil, false},
		{"single", ids[:1], true},
		{"full", ids[:100], true},
		{"overflow", ids, false},
		{"duplicate", []string{ids[0], ids[0]}, false},
		{"invalid", []string{"invalid"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkUsageInput(t, &commonv1.BatchGetTenantUsageRequest{TenantIds: tc.ids}, tc.valid)
			checkUsageInput(t, &iamv1.BatchGetTenantQuotasRequest{TenantIds: tc.ids}, tc.valid)
			checkUsageInput(t, &datav1.ListTenantUsageRequest{TenantIds: tc.ids}, tc.valid || len(tc.ids) == 0)
			checkUsageInput(t, &datav1.ListProductStatisticsRequest{ProductIds: tc.ids}, tc.valid || len(tc.ids) == 0)
		})
	}
}

// TestUsageSummaryScopeContract 资源授权只能按 READ 扩展统计范围，保持旧调用方缺省动作的语义。
func TestUsageSummaryScopeContract(t *testing.T) {
	t.Parallel()
	scope := &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_ALL}
	req := &devicev1.SummarizeDevicesRequest{TenantId: usageTenantID, Scope: scope, GroupByProduct: true}
	checkUsageInput(t, req, true)
	scope.Action = iamv1.ResourceGrantAction_RESOURCE_GRANT_ACTION_READ
	checkUsageInput(t, req, false)
	scope.Subject = "user:" + usageTenantID
	checkUsageInput(t, req, true)
	scope.Action = iamv1.ResourceGrantAction_RESOURCE_GRANT_ACTION_CONTROL
	checkUsageInput(t, req, false)
	scope.Action = iamv1.ResourceGrantAction_RESOURCE_GRANT_ACTION_UPDATE
	checkUsageInput(t, req, false)
	req.Scope = nil
	checkUsageInput(t, req, false)
}

// TestUsageQueryContract 验证按粒度区分时间区间、日期与排名的过滤方式。
func TestUsageQueryContract(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const hour = datav1.QueryUsageRequest_GRANULARITY_HOUR
	const day = datav1.QueryUsageRequest_GRANULARITY_DAY
	const month = datav1.QueryUsageRequest_GRANULARITY_MONTH
	for _, tc := range []struct {
		name        string
		granularity datav1.QueryUsageRequest_Granularity
		duration    time.Duration
		metrics     []datav1.UsageMetric
		valid       bool
	}{
		{"hour_limit", hour, 744 * time.Hour, []datav1.UsageMetric{1, 2, 3, 4, 5, 6}, true},
		{"hour_excess", hour, 744*time.Hour + time.Second, []datav1.UsageMetric{1}, false},
		{"day_limit", day, 9600 * time.Hour, []datav1.UsageMetric{18}, true},
		{"month_limit", month, 9600 * time.Hour, []datav1.UsageMetric{18}, true},
		{"day_excess", day, 9600*time.Hour + time.Second, []datav1.UsageMetric{2}, false},
		{"month_excess", month, 9600*time.Hour + time.Second, []datav1.UsageMetric{3}, false},
		{"negative", day, -time.Second, []datav1.UsageMetric{1}, false},
		{"empty_time", day, 0, []datav1.UsageMetric{1}, false},
		{"no_metrics", hour, time.Hour, nil, false},
		{"many_metrics", hour, time.Hour, []datav1.UsageMetric{1, 2, 3, 4, 5, 6, 7}, false},
		{"duplicate", hour, time.Hour, []datav1.UsageMetric{1, 1}, false},
		{"unknown_metric", hour, time.Hour, []datav1.UsageMetric{99}, false},
		{"zero_metric", hour, time.Hour, []datav1.UsageMetric{0}, false},
		{"zero_granularity", 0, time.Hour, []datav1.UsageMetric{1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkUsageInput(t, &datav1.QueryUsageRequest{
				Metrics: tc.metrics, Granularity: tc.granularity, TimeZone: "Asia/Kathmandu",
				StartTime: timestamppb.New(start), EndTime: timestamppb.New(start.Add(tc.duration)),
			}, tc.valid)
		})
	}
	for metric, name := range datav1.UsageMetric_name {
		if metric == 0 {
			continue
		}
		key := strings.ToLower(strings.TrimPrefix(name, "USAGE_METRIC_"))
		req := &datav1.ListTenantUsageRequest{UsageDate: "2026-12-28", OrderBy: key + " desc", PageSize: 100}
		checkUsageInput(t, req, true)
		req.PageToken = "next"
		checkUsageInput(t, req, false)
	}
	checkUsageInput(t, &datav1.ListTenantUsageRequest{OrderBy: "tenant_id", PageToken: "next"}, true)
	checkUsageInput(t, &datav1.ListTenantUsageRequest{OrderBy: "unknown desc"}, false)
	checkUsageInput(t, &datav1.ListTenantUsageRequest{UsageDate: "2026-13-31"}, false)
	checkUsageInput(t, &datav1.ListTenantUsageRequest{PageSize: 101}, false)
}

// TestUsageDeviceRankingContract 验证产品必填条件、窗口和 Top N 上界。
func TestUsageDeviceRankingContract(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const rows = datav1.ListTopDevicesRequest_METRIC_PROPERTY_ROWS
	const abnormal = datav1.ListTopDevicesRequest_METRIC_ABNORMAL_MESSAGES
	for _, tc := range []struct {
		name  string
		req   *datav1.ListTopDevicesRequest
		valid bool
	}{
		{"default_window", &datav1.ListTopDevicesRequest{Metric: abnormal}, true},
		{"missing_metric", &datav1.ListTopDevicesRequest{}, false},
		{"missing_product", &datav1.ListTopDevicesRequest{Metric: rows}, false},
		{"full_day", &datav1.ListTopDevicesRequest{
			Metric: rows, ProductId: usageTenantID, TopN: new(int32(100)),
			StartTime: timestamppb.New(start), EndTime: timestamppb.New(start.Add(24 * time.Hour)),
		}, true},
		{"long_window", &datav1.ListTopDevicesRequest{
			Metric: abnormal, StartTime: timestamppb.New(start), EndTime: timestamppb.New(start.Add(25 * time.Hour)),
		}, false},
		{"partial_window", &datav1.ListTopDevicesRequest{Metric: abnormal, StartTime: timestamppb.New(start)}, false},
		{"zero", &datav1.ListTopDevicesRequest{Metric: abnormal, TopN: new(int32(0))}, false},
		{"overflow", &datav1.ListTopDevicesRequest{Metric: abnormal, TopN: new(int32(101))}, false},
	} {
		t.Run(tc.name, func(t *testing.T) { checkUsageInput(t, tc.req, tc.valid) })
	}
}

// TestUsageDashboardContract 校验创建时的必要输入与按掩码局部更新的区别。
func TestUsageDashboardContract(t *testing.T) {
	t.Parallel()
	const name = "dashboards/" + usageTenantID
	layout := &structpb.Struct{}
	create := &datav1.CreateDashboardRequest{Dashboard: &datav1.Dashboard{DisplayName: "设备概览", Layout: layout}}
	checkUsageInput(t, create, true)
	create.Dashboard.DisplayName = strings.Repeat("台", 65)
	checkUsageInput(t, create, false)
	create.Dashboard.DisplayName = ""
	checkUsageInput(t, create, false)
	create.Dashboard.DisplayName = "设备概览"
	create.Dashboard.Layout = nil
	checkUsageInput(t, create, false)
	update := &datav1.UpdateDashboardRequest{
		Dashboard:  &datav1.Dashboard{Name: name, DisplayName: "概览", Etag: "v2"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	}
	checkUsageInput(t, update, true)
	update.Dashboard.DisplayName = ""
	update.Dashboard.Layout = layout
	update.UpdateMask.Paths = []string{"layout"}
	checkUsageInput(t, update, true)
	update.UpdateMask.Paths = []string{"layout.component"}
	checkUsageInput(t, update, false)
	update.UpdateMask.Paths = []string{"create_time"}
	checkUsageInput(t, update, false)
	update.UpdateMask.Paths = []string{"*", "layout"}
	checkUsageInput(t, update, false)
	update.UpdateMask.Paths = []string{"*"}
	update.Dashboard.DisplayName = "概览"
	checkUsageInput(t, update, true)
	update.Dashboard.Name = ""
	checkUsageInput(t, update, false)
	checkUsageInput(t, &datav1.GetDashboardRequest{Name: name}, true)
	checkUsageInput(t, &datav1.DeleteDashboardRequest{Name: "dashboards/bad"}, false)
}
