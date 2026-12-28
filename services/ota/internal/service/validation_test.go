package service

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	otav1 "github.com/linxin2429/Starling/api/gen/go/iot/ota/v1"
)

// 反例只接受字段约束错误，不能让 CEL 编译或运行失败伪装成正确拒绝。
func checkContract(t *testing.T, msg proto.Message, valid bool) {
	t.Helper()
	err := protovalidate.Validate(msg)
	_, invalid := errors.AsType[*protovalidate.ValidationError](err)
	if (valid && err != nil) || (!valid && !invalid) {
		t.Errorf("校验 %T 期望通过=%t，实际错误 %v", msg, valid, err)
	}
}

func readSample(t *testing.T, name string, msg proto.Message) {
	t.Helper()
	path := filepath.Join("..", "..", "..", "..", "api", "testdata", "rpc", "ota", name+".textproto")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = prototext.Unmarshal(b, msg); err != nil {
		t.Fatal(err)
	}
	checkContract(t, msg, true)
}

func TestCreateOtaPackage(t *testing.T) {
	t.Parallel()
	valid := &otav1.OtaPackage{
		Product:   "products/0190f3f3-0000-7a00-8000-000000000003",
		Version:   "1.2.3-rc1+b2",
		Sha256:    strings.Repeat("a", 64),
		SizeBytes: 1 << 30,
	}
	checkContract(t, &otav1.CreateOtaPackageRequest{}, false)
	for _, tc := range []struct {
		name  string
		edit  func(*otav1.OtaPackage)
		valid bool
	}{
		{"整包", func(*otav1.OtaPackage) {}, true},
		{"差分包允许实际源版本", func(p *otav1.OtaPackage) { p.BaseVersion = "v1~beta!" }, true},
		{"旧设备无签名", func(p *otav1.OtaPackage) { p.SignMethod = otav1.OtaPackage_SIGN_METHOD_MD5 }, true},
		{"指定可用密钥", func(p *otav1.OtaPackage) { p.SigningKey = "ota202601" }, true},
		{"未指定产品", func(p *otav1.OtaPackage) { p.Product = "" }, false},
		{"错误资源", func(p *otav1.OtaPackage) { p.Product = "devices/0190f3f3-0000-7a00-8000-000000000003" }, false},
		{"模块非法", func(p *otav1.OtaPackage) { p.Module = "m/1" }, false},
		{"未指定版本", func(p *otav1.OtaPackage) { p.Version = "" }, false},
		{"版本分段为空", func(p *otav1.OtaPackage) { p.Version = "1..2" }, false},
		{"目标版本过长", func(p *otav1.OtaPackage) { p.Version = strings.Repeat("1", 65) }, false},
		{"差分版本相同", func(p *otav1.OtaPackage) { p.BaseVersion = p.Version }, false},
		{"差分源含空格", func(p *otav1.OtaPackage) { p.BaseVersion = "old version" }, false},
		{"大写摘要", func(p *otav1.OtaPackage) { p.Sha256 = strings.ToUpper(p.Sha256) }, false},
		{"未指定摘要", func(p *otav1.OtaPackage) { p.Sha256 = "" }, false},
		{"空文件", func(p *otav1.OtaPackage) { p.SizeBytes = 0 }, false},
		{"超大文件", func(p *otav1.OtaPackage) { p.SizeBytes++ }, false},
		{"非法密钥名", func(p *otav1.OtaPackage) { p.SigningKey = "OTA-1" }, false},
		{"旧算法指定密钥", func(p *otav1.OtaPackage) {
			p.SignMethod = otav1.OtaPackage_SIGN_METHOD_MD5
			p.SigningKey = "ota202601"
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := proto.CloneOf(valid)
			tc.edit(p)
			checkContract(t, &otav1.CreateOtaPackageRequest{OtaPackage: p}, tc.valid)
		})
	}
}

func TestUpdateOtaPackage(t *testing.T) {
	t.Parallel()
	p := &otav1.OtaPackage{Name: "otaPackages/0190f3f3-0000-7a00-8000-000000000002", DisplayName: "新版本"}
	checkContract(t, &otav1.UpdateOtaPackageRequest{OtaPackage: p}, true)
	for _, paths := range [][]string{{"display_name"}, {"description"}, {"display_name", "description"}, {"*"}} {
		mask := &fieldmaskpb.FieldMask{Paths: paths}
		checkContract(t, &otav1.UpdateOtaPackageRequest{OtaPackage: p, UpdateMask: mask}, true)
	}
	for _, paths := range [][]string{{"version"}, {"display_name", "*"}, {"sha256"}, {"state"}, {"unknown"}} {
		mask := &fieldmaskpb.FieldMask{Paths: paths}
		checkContract(t, &otav1.UpdateOtaPackageRequest{OtaPackage: p, UpdateMask: mask}, false)
	}
	p.Name = ""
	checkContract(t, &otav1.UpdateOtaPackageRequest{OtaPackage: p}, false)
}

func TestReadOtaPackages(t *testing.T) {
	t.Parallel()
	const name = "otaPackages/0190f3f3-0000-7a00-8000-000000000002"
	const device = "devices/0190f3f3-0000-7a00-8000-000000000201"
	for _, tc := range []struct {
		msg   proto.Message
		valid bool
	}{
		{&otav1.GetOtaPackageRequest{Name: name}, true},
		{&otav1.GetOtaPackageRequest{Name: device}, false},
		{&otav1.ListOtaPackagesRequest{PageSize: 500, Skip: 10000, OrderBy: "create_time desc"}, true},
		{&otav1.ListOtaPackagesRequest{PageSize: -1}, false},
		{&otav1.ListOtaPackagesRequest{Skip: 10001}, false},
		{&otav1.ListOtaPackagesRequest{OrderBy: "sha256 desc"}, false},
		{&otav1.GenerateOtaPackageUploadUrlRequest{Name: name}, true},
		{&otav1.GenerateOtaPackageUploadUrlRequest{Name: device}, false},
		{&otav1.CompleteOtaPackageRequest{Name: name}, true},
		{&otav1.CompleteOtaPackageRequest{Name: name, RequestId: "bad"}, false},
		{&otav1.GenerateOtaPackageDownloadUrlRequest{Name: name}, true},
		{&otav1.GenerateOtaPackageDownloadUrlRequest{Name: name, RequestId: "bad"}, false},
		{&otav1.DeleteOtaPackageRequest{Name: name}, true},
		{&otav1.DeleteOtaPackageRequest{}, false},
		{&otav1.ListOtaDeviceModulesRequest{Parent: device}, true},
		{&otav1.ListOtaDeviceModulesRequest{Parent: name}, false},
		{&otav1.ListOtaSigningKeysRequest{}, true},
		{&otav1.ListOtaSigningKeysRequest{Skip: -1}, false},
		{&otav1.OtaModuleUpgrade{}, true},
		{&otav1.OtaModuleUpgrade{Step: new(int32(0))}, false},
		{&otav1.OtaModuleUpgrade{Step: new(int32(-4))}, true},
	} {
		checkContract(t, tc.msg, tc.valid)
	}
}

func TestGetUpgradePackage(t *testing.T) {
	t.Parallel()
	readSample(t, "get_upgrade_package_request", &otav1.GetUpgradePackageRequest{})
	p := &otav1.GetUpgradePackageResponse{}
	readSample(t, "get_upgrade_package_response", p)
	p.SizeBytes = 16 << 20
	checkContract(t, p, true)
	p.SizeBytes++
	checkContract(t, p, false)
	p.DownloadProtocols = []otav1.DownloadProtocol{otav1.DownloadProtocol_DOWNLOAD_PROTOCOL_HTTPS}
	checkContract(t, p, true)
	p.Kind = otav1.OtaPackage_KIND_DIFF
	checkContract(t, p, false)
	p.BaseVersion = p.GetVersion()
	checkContract(t, p, false)
	p.BaseVersion = "1.2.0"
	checkContract(t, p, true)
}

func TestPrepareUpgrades(t *testing.T) {
	t.Parallel()
	valid := &otav1.PrepareUpgradesRequest{}
	readSample(t, "prepare_upgrades_request", valid)
	if len(valid.GetItems()) < 2 {
		t.Fatal("放行样例至少需要两台设备以验证去重")
	}
	type request = otav1.PrepareUpgradesRequest
	for _, tc := range []struct {
		name string
		edit func(*request)
	}{
		{"租户缺失", func(r *request) { r.TenantId = "" }},
		{"用途缺失", func(r *request) { r.Purpose = 0 }},
		{"下载协议缺失", func(r *request) { r.DownloadProtocol = 0 }},
		{"有效期过短", func(r *request) { r.UrlTtl = durationpb.New(time.Hour - time.Second) }},
		{"有效期过长", func(r *request) { r.UrlTtl = durationpb.New(167*time.Hour + time.Second) }},
		{"扩展信息过大", func(r *request) { r.ExtDataJson = make([]byte, 4097) }},
		{"筛选版本过多", func(r *request) { r.SourceVersions = strings.Fields(strings.Repeat("1 ", 51)) }},
		{"空批次", func(r *request) { r.Items = nil }},
		{"重复设备", func(r *request) { r.Items[1].DeviceId = strings.ToUpper(r.Items[0].GetDeviceId()) }},
		{"无执行", func(r *request) { r.Items[0].ExecutionId = "" }},
		{"尝试从1起", func(r *request) { r.Items[0].Attempt = 0 }},
		{"超过重试上限", func(r *request) { r.Items[0].Attempt = 7 }},
		{"缺失消息", func(r *request) { r.Items[0].MessageId = "" }},
		{"缺失截止时间", func(r *request) { r.Items[0].DeadlineTime = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := proto.CloneOf(valid)
			tc.edit(r)
			checkContract(t, r, false)
		})
	}
	r := proto.CloneOf(valid)
	r.Items = nil
	for i := range 101 {
		item := proto.CloneOf(valid.GetItems()[0])
		item.DeviceId = fmt.Sprintf("0190f3f3-0000-7a00-8000-%012d", i+200)
		item.ExecutionId = fmt.Sprintf("0190f3f3-0000-7a00-8000-%012d", i+400)
		item.MessageId = fmt.Sprintf("0190f3f3-0000-7a00-8000-%012d", i+600)
		r.Items = append(r.Items, item)
	}
	checkContract(t, r, false)
	r.Items = r.Items[:100]
	checkContract(t, r, true)
}

func TestUpgradeResult(t *testing.T) {
	t.Parallel()
	response := &otav1.PrepareUpgradesResponse{}
	readSample(t, "prepare_upgrades_response", response)
	items := response.GetResults()
	if len(items) != 4 {
		t.Fatal("放行响应样例须包含四种结论")
	}
	ready, applied, skipped, deferred := items[0], items[1], items[2], items[3]
	applied.Payload = ready.GetPayload()
	checkContract(t, applied, false)
	ready.Payload = nil
	checkContract(t, ready, false)
	skipped.ConflictJobId = ""
	checkContract(t, skipped, false)
	skipped.Reason = "DOWNGRADE_NOT_ALLOWED"
	checkContract(t, skipped, true)
	deferred.Reason = skipped.GetReason()
	checkContract(t, deferred, false)
	deferred.Reason = "RESULT_PENDING"
	checkContract(t, deferred, true)
}
