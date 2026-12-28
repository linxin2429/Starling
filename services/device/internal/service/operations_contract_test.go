package service

import (
	"fmt"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/protocol/alink"
)

// TestDeviceOperationsValidation 校验北向接口接收的资源名、影子键、文件和分页边界。
func TestDeviceOperationsValidation(t *testing.T) {
	t.Parallel()
	id := convID.String()
	dev := "devices/" + id
	shadow := dev + "/shadow"
	product := "products/" + convOrg.String()
	cfg := product + "/configs/" + id
	file := dev + "/files/" + id
	merge := func(key string) *devicev1.MergeDeviceShadowDesiredRequest {
		return &devicev1.MergeDeviceShadowDesiredRequest{
			Name: shadow, Desired: &structpb.Struct{Fields: map[string]*structpb.Value{key: structpb.NewNullValue()}},
		}
	}
	create := func(n int) *devicev1.CreateProductConfigRequest {
		return &devicev1.CreateProductConfigRequest{Parent: product, ProductConfig: &devicev1.ProductConfig{}, Content: make([]byte, n)}
	}
	for _, req := range []proto.Message{
		&devicev1.GetDeviceShadowRequest{Name: shadow},
		merge("motor.level"), merge(strings.Repeat("a", 64)),
		&devicev1.ListProductConfigsRequest{Parent: product},
		&devicev1.GetProductConfigRequest{Name: cfg},
		create(1), create(1 << 20),
		&devicev1.PublishProductConfigRequest{Name: cfg},
		&devicev1.DeleteProductConfigRequest{Name: cfg},
		&devicev1.GenerateProductConfigDownloadUrlRequest{Name: cfg},
		&devicev1.ListDeviceFilesRequest{Parent: dev, PageSize: 200, Filter: `purpose="log"`},
		&devicev1.GetDeviceFileRequest{Name: file},
		&devicev1.GenerateDeviceFileDownloadUrlRequest{Name: file},
		&devicev1.DeleteDeviceFileRequest{Name: file},
	} {
		require.NoError(t, protovalidate.Validate(req), "%T", req)
	}
	for _, req := range []proto.Message{
		&devicev1.GetDeviceShadowRequest{Name: dev},
		&devicev1.GetDeviceShadowRequest{Name: "devices/" + strings.Repeat("-", 36) + "/shadow"},
		&devicev1.GetProductConfigRequest{Name: product + "/configs/" + strings.Repeat("0", 36)},
		&devicev1.GetDeviceFileRequest{Name: dev + "/files/" + strings.Repeat("0", 36)},
		&devicev1.MergeDeviceShadowDesiredRequest{Name: shadow},
		&devicev1.MergeDeviceShadowDesiredRequest{Name: shadow, Desired: &structpb.Struct{}},
		merge(""), merge("ctrl\x00key"), merge("bad\u0081"), merge(strings.Repeat("中", 22)),
		&devicev1.ListProductConfigsRequest{Parent: dev},
		&devicev1.CreateProductConfigRequest{Parent: product, Content: []byte("x")},
		&devicev1.CreateProductConfigRequest{Parent: product, ProductConfig: &devicev1.ProductConfig{Description: strings.Repeat("甲", 257)}, Content: []byte("x")},
		create(0), create(1<<20 + 1),
		&devicev1.PublishProductConfigRequest{Name: cfg, RequestId: "not-a-uuid"},
		&devicev1.DeleteProductConfigRequest{Name: file},
		&devicev1.GenerateProductConfigDownloadUrlRequest{Name: file},
		&devicev1.ListDeviceFilesRequest{Parent: dev, PageSize: 201},
		&devicev1.ListDeviceFilesRequest{Parent: dev, PageSize: -1},
		&devicev1.ListDeviceFilesRequest{Parent: dev, PageToken: strings.Repeat("a", 2049)},
		&devicev1.GetDeviceFileRequest{Name: cfg},
		&devicev1.GenerateDeviceFileDownloadUrlRequest{Name: cfg},
		&devicev1.DeleteDeviceFileRequest{Name: cfg},
	} {
		assert.Error(t, protovalidate.Validate(req), "%T", req)
	}
	r := merge("a")
	for i := range 127 {
		r.Desired.Fields[fmt.Sprintf("k%d", i)] = structpb.NewBoolValue(true)
	}
	require.NoError(t, protovalidate.Validate(r))
	r.Desired.Fields["extra"] = structpb.NewNumberValue(1)
	assert.Error(t, protovalidate.Validate(r))
}

// TestRuleShadowValidation 检查授权代次、必需权限、成员段证据和派生跳数。
func TestRuleShadowValidation(t *testing.T) {
	t.Parallel()
	tenant, id := convTenant.String(), convID.String()
	valid := &devicev1.WriteRuleShadowRequest{
		TenantId: tenant, RuleId: id, VersionId: id, ActionId: id, DeviceId: id, Desired: []byte(`{"level":1}`),
		DeadlineTime: timestamppb.New(convNow), RootMid: id, CausationMid: id, Hop: 8,
		Grant: &devicev1.RuleShadowGrant{
			AuthorizerId: id, TenantEpoch: 1, PrincipalEpoch: 2, GrantEpoch: 3,
			RequiredPermissions: []string{"device:device:read", "device:deviceShadow:update"}, MembershipDigest: make([]byte, 32),
		},
	}
	require.NoError(t, protovalidate.Validate(valid))
	require.NoError(t, protovalidate.Validate(&devicev1.GetRuleShadowWriteRequest{TenantId: tenant, ActionId: id}))
	require.NoError(t, protovalidate.Validate(&devicev1.BuildConfigPushRequest{TenantId: tenant, ProductId: id, ConfigId: id}))
	for name, change := range map[string]func(*devicev1.WriteRuleShadowRequest){
		"缺租户":  func(r *devicev1.WriteRuleShadowRequest) { r.TenantId = "" },
		"缺动作":  func(r *devicev1.WriteRuleShadowRequest) { r.ActionId = "" },
		"过长":   func(r *devicev1.WriteRuleShadowRequest) { r.Desired = make([]byte, 16385) },
		"缺截止":  func(r *devicev1.WriteRuleShadowRequest) { r.DeadlineTime = nil },
		"无因果":  func(r *devicev1.WriteRuleShadowRequest) { r.CausationMid = "" },
		"跳数不足": func(r *devicev1.WriteRuleShadowRequest) { r.Hop = 0 },
		"跳数过大": func(r *devicev1.WriteRuleShadowRequest) { r.Hop = 9 },
		"缺授权":  func(r *devicev1.WriteRuleShadowRequest) { r.Grant = nil },
		"缺代次":  func(r *devicev1.WriteRuleShadowRequest) { r.Grant.PrincipalEpoch = 0 },
		"缺摘要":  func(r *devicev1.WriteRuleShadowRequest) { r.Grant.MembershipDigest = nil },
		"权限不足": func(r *devicev1.WriteRuleShadowRequest) { r.Grant.RequiredPermissions[1] = "device:deviceShadow:read" },
		"通配权限": func(r *devicev1.WriteRuleShadowRequest) {
			r.Grant.RequiredPermissions = append(r.Grant.RequiredPermissions, "device:*:*")
		},
	} {
		r := proto.CloneOf(valid)
		change(r)
		assert.Error(t, protovalidate.Validate(r), name)
	}
}

// TestJobShadowValidation 检查每批至多 200 个写入、500 个候选，防止批内重复和混用目标。
func TestJobShadowValidation(t *testing.T) {
	t.Parallel()
	job := &devicev1.WriteJobShadowRequest{
		TenantId: convTenant.String(), JobId: convID.String(), Scope: allScopeReq(), Desired: []byte(`{"level":1}`),
	}
	targets := filterReq(`tags.a="b"`, 0, "")
	assert.Error(t, protovalidate.Validate(job))
	for i := range 501 {
		id := fmt.Sprintf("0193a1b2-0000-7000-8000-%012d", i)
		if i < 201 {
			job.Items = append(job.Items, &devicev1.JobShadowItem{ExecutionId: id, DeviceId: id})
		}
		targets.CandidateDeviceIds = append(targets.CandidateDeviceIds, id)
	}
	assert.Error(t, protovalidate.Validate(job))
	assert.Error(t, protovalidate.Validate(targets))
	job.Items = job.Items[:200]
	targets.CandidateDeviceIds = targets.CandidateDeviceIds[:500]
	require.NoError(t, protovalidate.Validate(job))
	require.NoError(t, protovalidate.Validate(targets))
	job.Items[1] = job.Items[0]
	assert.Error(t, protovalidate.Validate(job))
	job.Items = job.Items[:1]
	job.Scope = nil
	assert.Error(t, protovalidate.Validate(job))
	targets.Target = &devicev1.ResolveDeviceTargetsRequest_Group{Group: "deviceGroups/" + convID.String()}
	require.NoError(t, protovalidate.Validate(targets))
	targets.Target = &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: &devicev1.DeviceIdList{DeviceIds: []string{convID.String()}}}
	assert.Error(t, protovalidate.Validate(targets))
	targets.CandidateDeviceIds = nil
	assert.NoError(t, protovalidate.Validate(targets))
}

// TestDeviceOperationsCodes 核对设备运维设计 §8.3，含专用映射与按 gRPC 状态换算的文件错误。
func TestDeviceOperationsCodes(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		number devicev1.DeviceErrorReason
		reason string
		want   alink.Code
	}{
		{60, "DEVICE_SHADOW_VERSION_CONFLICT", 6300},
		{61, "DEVICE_SHADOW_INVALID", 6301},
		{62, "DEVICE_SHADOW_TOO_LARGE", 6302},
		{63, "DEVICE_SHADOW_WRITE_EXPIRED", 412},
		{64, "DEVICE_PRODUCT_CONFIG_NOT_FOUND", 6700},
		{65, "DEVICE_PRODUCT_CONFIG_STATE_INVALID", 412},
		{66, "DEVICE_FILE_NOT_FOUND", 404},
		{67, "DEVICE_FILE_UPLOAD_NOT_FOUND", 6501},
		{68, "DEVICE_FILE_TOO_LARGE", 6500},
		{69, "DEVICE_FILE_QUOTA_EXCEEDED", 412},
		{70, "DEVICE_FILE_CONTENT_MISMATCH", 460},
		{71, "DEVICE_FILE_RANGE_INVALID", 6401},
	} {
		assert.Equal(t, tt.reason, tt.number.Reason())
		assert.Equal(t, tt.want, alink.CodeForReason(tt.number.Reason(), uint32(tt.number.Code())), tt.reason)
	}
}
