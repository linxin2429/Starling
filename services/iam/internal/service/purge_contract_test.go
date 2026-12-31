package service

import (
	"fmt"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
)

const (
	purgeTestTenant = "019f0000-0000-7000-8000-000000000001"
	purgeTestID     = "019f0000-0000-7000-8000-000000000002"
)

// TestTenantPurgeRequestValidation 校验北向租户资源名、乐观锁与按字符计算的申请理由上限。
func TestTenantPurgeRequestValidation(t *testing.T) {
	t.Parallel()
	const name = "tenants/" + purgeTestTenant
	for _, tc := range []struct {
		name  string
		in    proto.Message
		valid bool
	}{
		{"申请注销", &iamv1.DeleteTenantRequest{Name: name, Etag: "etag", Reason: strings.Repeat("退", 256)}, true},
		{"错误租户名", &iamv1.DeleteTenantRequest{Name: "tenants/" + strings.Repeat("-", 36), Etag: "etag", Reason: "退订"}, false},
		{"未带理由", &iamv1.DeleteTenantRequest{Name: name, Etag: "etag"}, false},
		{"理由超长", &iamv1.DeleteTenantRequest{Name: name, Etag: "etag", Reason: strings.Repeat("退", 257)}, false},
		{"注销未带版本", &iamv1.DeleteTenantRequest{Name: name, Reason: "退订"}, false},
		{"撤回", &iamv1.UndeleteTenantRequest{Name: name, Etag: "etag", RequestId: "de3279fc-e4ed-42f3-b107-45cc443b751a"}, true},
		{"撤回未带版本", &iamv1.UndeleteTenantRequest{Name: name}, false},
		{"无效请求编号", &iamv1.UndeleteTenantRequest{Name: name, Etag: "etag", RequestId: "invalid"}, false},
		{"清除证明", &iamv1.GetTenantPurgeRequest{Name: name + "/purge"}, true},
		{"租户名不能代替证明名", &iamv1.GetTenantPurgeRequest{Name: name}, false},
		{"旧状态无注销阶段", &iamv1.TenantState{State: iamv1.Tenant_STATE_DISABLED}, true},
		{"已注销", &iamv1.TenantState{State: iamv1.Tenant_STATE_DISABLED, PurgePhase: 3}, true},
		{"清除中不能返回启用", &iamv1.TenantState{State: iamv1.Tenant_STATE_ACTIVE, PurgePhase: 2}, false},
		{"不能向旧调用方直接发送新状态", &iamv1.TenantState{State: iamv1.Tenant_STATE_DELETING, PurgePhase: 1}, false},
		{"缺少阶段也不得返回新状态", &iamv1.TenantState{State: iamv1.Tenant_STATE_DELETED}, false},
		{"启用中", &iamv1.TenantState{State: iamv1.Tenant_STATE_ACTIVE}, true},
		{"未知注销阶段", &iamv1.TenantState{State: iamv1.Tenant_STATE_DISABLED, PurgePhase: 4}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertPurgeValidation(t, tc.in, tc.valid)
		})
	}
}

// TestPurgeVerificationValidation 确保回源前仅传租户和清理编号，回源后范围与具体目标吻合。
func TestPurgeVerificationValidation(t *testing.T) {
	t.Parallel()
	payload := &commonv1.PurgeRequestedPayload{PurgeId: purgeTestID, Scope: commonv1.PurgeScope_PURGE_SCOPE_TENANT, Attempt: 1}
	assertPurgeValidation(t, payload, true)
	payload.Attempt = 0
	assertPurgeValidation(t, payload, false)
	payload.Attempt = 2
	payload.Scope = commonv1.PurgeScope_PURGE_SCOPE_UNSPECIFIED
	assertPurgeValidation(t, payload, false)

	request := &commonv1.ResolvePurgeRequest{PurgeId: purgeTestID, TenantId: purgeTestTenant}
	assertPurgeValidation(t, request, true)
	request.TenantId = ""
	assertPurgeValidation(t, request, false)

	ids := make([]string, 501)
	for i := range ids {
		ids[i] = fmt.Sprintf("019f0000-0000-7000-8000-%012x", i+3)
	}
	const (
		batch   = commonv1.PurgeScope_PURGE_SCOPE_DEVICE_BATCH
		product = commonv1.PurgeScope_PURGE_SCOPE_PRODUCT
		tenant  = commonv1.PurgeScope_PURGE_SCOPE_TENANT
	)
	for _, tc := range []struct {
		name                  string
		scope                 commonv1.PurgeScope
		ids                   []string
		productID, productKey string
		valid                 bool
	}{
		{"批次", batch, ids[:500], "", "", true},
		{"空批次", batch, nil, "", "", false},
		{"超出批次上限", batch, ids, "", "", false},
		{"重复设备", batch, []string{ids[0], ids[0]}, "", "", false},
		{"产品", product, nil, ids[0], "a1B2c3D4", true},
		{"缺少产品标识", product, nil, ids[0], "", false},
		{"设备与产品混用", product, ids[:1], ids[0], "a1B2c3D4", false},
		{"租户", tenant, nil, "", "", true},
		{"租户夹带产品", tenant, nil, "", "a1B2c3D4", false},
		{"租户夹带设备", tenant, ids[:1], "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &commonv1.ResolvePurgeResponse{
				State: commonv1.ResolvePurgeResponse_STATE_RUNNING, Round: 1, Scope: tc.scope,
				DeviceIds: tc.ids, ProductId: tc.productID, ProductKey: tc.productKey, RequestTime: timestamppb.New(tenantTestNow),
			}
			assertPurgeValidation(t, r, tc.valid)
		})
	}
}

// TestPurgeReceiptValidation 覆盖完成条件、清单去重、轮次以及受阻原因。
func TestPurgeReceiptValidation(t *testing.T) {
	t.Parallel()
	const (
		pg      = commonv1.PurgeItem_STORE_POSTGRESQL
		deleted = commonv1.PurgeItem_DISPOSITION_DELETED
	)
	items := make([]*commonv1.PurgeItem, 201)
	for i := range items {
		items[i] = &commonv1.PurgeItem{Store: pg, Object: fmt.Sprintf("object_%d", i), Disposition: deleted}
	}
	newReport := func() *commonv1.ReportPurgeRequest {
		return &commonv1.ReportPurgeRequest{
			PurgeId: purgeTestID, TenantId: purgeTestTenant, Round: 1, State: commonv1.ReportPurgeRequest_STATE_COMPLETED,
			Items: []*commonv1.PurgeItem{
				{Store: pg, Object: "device", Disposition: deleted, DeletedCount: 5},
				{
					Store: commonv1.PurgeItem_STORE_VALKEY, Object: "device", Disposition: commonv1.PurgeItem_DISPOSITION_EXPIRES,
					RemainingCount: 1, ExpireTime: timestamppb.New(tenantTestNow),
				},
			},
		}
	}
	assertPurgeValidation(t, newReport(), true)
	type report = commonv1.ReportPurgeRequest
	for _, tc := range []struct {
		name   string
		change func(*report)
		valid  bool
	}{
		{"已核实零删除", func(r *report) {
			r.Items[0].DeletedCount = 0
			r.ZeroDeletionVerified = true
		}, true},
		{"有删除不能证明零删除", func(r *report) { r.ZeroDeletionVerified = true }, false},
		{"复查中不能证明零删除", func(r *report) {
			r.State = commonv1.ReportPurgeRequest_STATE_VERIFYING
			r.Items[0].DeletedCount = 0
			r.ZeroDeletionVerified = true
		}, false},
		{"轮次缺失", func(r *report) { r.Round = 0 }, false},
		{"重复条目", func(r *report) { r.Items[1].Store = pg }, false},
		{"200 项", func(r *report) { r.Items = items[:200] }, true},
		{"201 项", func(r *report) { r.Items = items }, false},
		{"对象前缀夹带租户 ID", func(r *report) { r.Items[0].Object = purgeTestTenant + "/iam/" }, false},
		{"键名夹带紧凑设备 ID", func(r *report) { r.Items[1].Object = "iot:dp:" + strings.ReplaceAll(purgeTestID, "-", "") }, false},
		{"TDengine 产品超级表", func(r *report) {
			r.Items[0].Store = commonv1.PurgeItem_STORE_TDENGINE
			r.Items[0].Object = "iot_d90.rprop_019f0000000070008000000000000003"
		}, true},
		{"TDengine 设备子表禁止携带设备 ID", func(r *report) {
			r.Items[0].Store = commonv1.PurgeItem_STORE_TDENGINE
			r.Items[0].Object = "iot_d90.p_019f0000000070008000000000000003"
		}, false},
		{"负数", func(r *report) { r.Items[0].DeletedCount = -1 }, false},
		{"名称按字节限长", func(r *report) { r.Items[0].Object = strings.Repeat("表", 43) }, false},
		{"缺少到期时间", func(r *report) { r.Items[1].ExpireTime = nil }, false},
		{"保留必须给出期限", func(r *report) {
			r.Items[1].Disposition = commonv1.PurgeItem_DISPOSITION_RETAINED
			r.Items[1].ExpireTime = nil
		}, false},
		{"删除项仍有残留", func(r *report) { r.Items[0].RemainingCount = 1 }, false},
		{"复查中仍有残留", func(r *report) {
			r.Items[0].RemainingCount = 1
			r.State = commonv1.ReportPurgeRequest_STATE_VERIFYING
		}, true},
		{"缺少受阻原因", func(r *report) { r.State = commonv1.ReportPurgeRequest_STATE_BLOCKED }, false},
		{"原因格式错误", func(r *report) {
			r.State = commonv1.ReportPurgeRequest_STATE_BLOCKED
			r.ErrorReason = "retry later"
		}, false},
		{"原因太短", func(r *report) { r.ErrorReason = "AB" }, false},
		{"原因超长", func(r *report) { r.ErrorReason = strings.Repeat("X", 64) }, false},
		{"等待重试", func(r *report) {
			r.State = commonv1.ReportPurgeRequest_STATE_BLOCKED
			r.ErrorReason = "RESIDUE_REMAINS"
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newReport()
			tc.change(r)
			assertPurgeValidation(t, r, tc.valid)
		})
	}
}

func assertPurgeValidation(t *testing.T, msg proto.Message, valid bool) {
	t.Helper()
	err := protovalidate.Validate(msg)
	if valid {
		require.NoError(t, err)
		return
	}
	var violation *protovalidate.ValidationError
	require.ErrorAs(t, err, &violation)
}
