package api_test

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	otav1 "github.com/linxin2429/Starling/api/gen/go/iot/ota/v1"
)

// TestOTABoundaries 固定调用者、授权、审计和转码边界。部署权限只由 command 创建任务时额外检查。
func TestOTABoundaries(t *testing.T) {
	t.Parallel()
	const (
		collection = "/api/v1/otaPackages"
		resource   = "/api/v1/{name=otaPackages/*}"
	)
	policies := map[protoreflect.Name]struct {
		permission, method, path, body string
	}{
		"CreateOtaPackage":              {"package:create", "post", collection, "ota_package"},
		"GenerateOtaPackageUploadUrl":   {"package:create", "post", resource + ":generateUploadUrl", "*"},
		"CompleteOtaPackage":            {"package:create", "post", resource + ":complete", "*"},
		"GetOtaPackage":                 {"package:read", "get", resource, ""},
		"ListOtaPackages":               {"package:read", "get", collection, ""},
		"UpdateOtaPackage":              {"package:update", "patch", "/api/v1/{ota_package.name=otaPackages/*}", "ota_package"},
		"DeleteOtaPackage":              {"package:delete", "delete", resource, ""},
		"GenerateOtaPackageDownloadUrl": {"package:download", "post", resource + ":generateDownloadUrl", "*"},
		"ListOtaDeviceModules":          {"deviceModule:read", "get", "/api/v1/{parent=devices/*}/otaModules", ""},
		"ListOtaSigningKeys":            {"signingKey:read", "get", "/api/v1/otaSigningKeys", ""},
		"GetUpgradePackage":             {"upgradePackage:resolve", "", "", ""},
		"PrepareUpgrades":               {"upgrade:prepare", "", "", ""},
		"BatchGetTenantUsage":           {"tenantUsage:read", "", "", ""},
	}
	for _, file := range []protoreflect.FileDescriptor{
		otav1.File_iot_ota_v1_ota_package_service_proto,
		otav1.File_iot_ota_v1_ota_device_module_service_proto,
		otav1.File_iot_ota_v1_ota_signing_key_service_proto,
		otav1.File_iot_ota_v1_internal_service_proto,
	} {
		methods := file.Services().Get(0).Methods()
		for i := range methods.Len() {
			m := methods.Get(i)
			want, ok := policies[m.Name()]
			if !ok {
				t.Fatalf("未登记的 RPC %s", m.FullName())
			}
			delete(policies, m.Name())
			checkOTAMethod(t, m, "ota:"+want.permission, want.method, want.path, want.body)
		}
	}
	if len(policies) != 0 {
		t.Fatalf("缺少 RPC %v", policies)
	}
}

// TestOTAUsageContract 保证 data 可使用共享用量消息直接调用 OTA。
func TestOTAUsageContract(t *testing.T) {
	t.Parallel()
	service := otav1.File_iot_ota_v1_internal_service_proto.Services().ByName("InternalService")
	if service == nil {
		t.Fatal("缺少 OTA 内部服务")
	}
	method := service.Methods().ByName("BatchGetTenantUsage")
	if method == nil || method.Input() != (&commonv1.BatchGetTenantUsageRequest{}).ProtoReflect().Descriptor() ||
		method.Output() != (&commonv1.BatchGetTenantUsageResponse{}).ProtoReflect().Descriptor() {
		t.Fatal("OTA 用量采样须复用 common.v1 共享请求和响应")
	}
}

func checkOTAMethod(t *testing.T, m protoreflect.MethodDescriptor, perm, method, path, body string) {
	t.Helper()
	internal := method == ""
	principals := []commonv1.PrincipalType{
		commonv1.PrincipalType_PRINCIPAL_TYPE_USER, commonv1.PrincipalType_PRINCIPAL_TYPE_APP,
	}
	if internal {
		principals = []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}
	}
	audit := !internal && method != "get"
	auth, ok := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
	if !ok || auth.GetPermission() != perm || auth.GetInternal() != internal || auth.GetAllowAnonymous() ||
		auth.GetAudit() != audit || !slices.Equal(auth.GetPrincipalTypes(), principals) {
		t.Errorf("%s 权限或审计声明不符", m.FullName())
	}
	if proto.HasExtension(m.Options(), annotations.E_Http) == internal {
		t.Fatalf("%s HTTP 边界不符", m.FullName())
	}
	if internal {
		return
	}
	if m.Input().Fields().ByName("tenant_id") != nil {
		t.Errorf("%s 不得接收调用者指定的租户", m.FullName())
	}
	if method == "post" && m.Input().Fields().ByName("request_id") == nil {
		t.Errorf("%s 缺少 request_id", m.FullName())
	}
	rule, ok := proto.GetExtension(m.Options(), annotations.E_Http).(*annotations.HttpRule)
	if !ok || rule.GetBody() != body || len(rule.GetAdditionalBindings()) != 0 {
		t.Fatalf("%s 的 HTTP 请求体或额外路由不符", m.FullName())
	}
	paths := map[string]string{"post": rule.GetPost(), "get": rule.GetGet(), "patch": rule.GetPatch(), "delete": rule.GetDelete()}
	if paths[method] != path {
		t.Errorf("%s 需要路由 %s %s", m.FullName(), method, path)
	}
}

// TestOTASecrets 确保短期凭据无法被网关当作普通响应回放。
func TestOTASecrets(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		msg   proto.Message
		field protoreflect.Name
	}{
		{&otav1.GenerateOtaPackageUploadUrlResponse{}, "upload_url"},
		{&otav1.GenerateOtaPackageDownloadUrlResponse{}, "download_url"},
		{&otav1.PrepareUpgradesRequest{}, "ext_data_json"},
		{&otav1.UpgradeResult{}, "payload"},
	} {
		field := test.msg.ProtoReflect().Descriptor().Fields().ByName(test.field)
		if field == nil || proto.GetExtension(field.Options(), commonv1.E_Sensitivity) != commonv1.Sensitivity_SENSITIVITY_SECRET {
			t.Errorf("%T.%s 缺少机密标记", test.msg, test.field)
		}
	}
	for _, msg := range []proto.Message{
		&otav1.OtaPackage{}, &otav1.OtaPackageAuditSummary{}, &otav1.OtaSigningKey{}, &otav1.OtaModuleUpgrade{},
	} {
		fields := msg.ProtoReflect().Descriptor().Fields()
		for _, name := range []protoreflect.Name{"private_key_pem", "upload_url", "download_url", "payload", "file_id"} {
			if fields.ByName(name) != nil {
				t.Errorf("%T 不得包含 %s", msg, name)
			}
		}
	}
}

// TestOTAUpgradeSamples 核对创建任务、逐台放行与固件通知的跨服务样例。
func TestOTAUpgradeSamples(t *testing.T) {
	t.Parallel()
	var get otav1.GetUpgradePackageRequest
	var snapshot otav1.GetUpgradePackageResponse
	var prepare otav1.PrepareUpgradesRequest
	var response otav1.PrepareUpgradesResponse
	for name, msg := range map[string]proto.Message{
		"get_upgrade_package_request":  &get,
		"get_upgrade_package_response": &snapshot,
		"prepare_upgrades_request":     &prepare,
		"prepare_upgrades_response":    &response,
	} {
		data, err := os.ReadFile(filepath.Join("testdata", "rpc", "ota", name+".textproto"))
		if err != nil {
			t.Fatal(err)
		}
		if err = prototext.Unmarshal(data, msg); err != nil {
			t.Fatalf("读取 %s 样例失败 %v", name, err)
		}
		got := msg.ProtoReflect().New().Interface()
		if err = proto.Unmarshal(wireBytes(t, msg), got); err != nil || !proto.Equal(msg, got) {
			t.Fatalf("%s 往返不一致 %v", name, err)
		}
	}
	if get.GetTenantId() != prepare.GetTenantId() || get.GetPackageId() != prepare.GetPackageId() ||
		snapshot.GetState() != otav1.OtaPackage_STATE_VERIFIED ||
		!slices.Contains(snapshot.GetDownloadProtocols(), prepare.GetDownloadProtocol()) {
		t.Fatal("升级包查询样例与任务参数不匹配")
	}
	want := []otav1.UpgradeResult_Outcome{
		otav1.UpgradeResult_OUTCOME_READY, otav1.UpgradeResult_OUTCOME_ALREADY_APPLIED,
		otav1.UpgradeResult_OUTCOME_SKIPPED, otav1.UpgradeResult_OUTCOME_DEFERRED,
	}
	if len(prepare.GetItems()) != len(want) || len(response.GetResults()) != len(want) {
		t.Fatal("放行样例须覆盖四种判定")
	}
	for i, result := range response.GetResults() {
		if result.GetExecutionId() != prepare.GetItems()[i].GetExecutionId() || result.GetOutcome() != want[i] {
			t.Fatalf("第 %d 台设备的执行或判定顺序有误", i)
		}
	}
	var notice struct {
		ID     string `json:"id"`
		Method string `json:"method"`
		Params struct {
			JobID   string `json:"jobId"`
			Module  string `json:"module"`
			Version string `json:"version"`
			Size    int64  `json:"size"`
		} `json:"params"`
	}
	if err := json.Unmarshal(response.GetResults()[0].GetPayload(), &notice); err != nil {
		t.Fatal(err)
	}
	if notice.ID != prepare.GetItems()[0].GetMessageId() || notice.Method != "ota.device.upgrade" ||
		notice.Params.JobID != prepare.GetJobId() || notice.Params.Module != snapshot.GetModule() ||
		notice.Params.Version != snapshot.GetVersion() || notice.Params.Size != snapshot.GetSizeBytes() {
		t.Fatal("下行通知与升级包、执行上下文不匹配")
	}
}
