package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/linxin2429/Starling/tools/internal/errorenum"
)

func codeOpt[T proto.Message](opts T, field protowire.Number, code uint64) T {
	raw := protowire.AppendTag(nil, field, protowire.VarintType)
	opts.ProtoReflect().SetUnknown(protowire.AppendVarint(raw, code))
	return opts
}

func val(name string, number int32, code uint64, deprecated bool) *descriptorpb.EnumValueDescriptorProto {
	v := &descriptorpb.EnumValueDescriptorProto{Name: proto.String(name), Number: proto.Int32(number)}
	if code > 0 {
		v.Options = codeOpt(&descriptorpb.EnumValueOptions{}, errorenum.FieldErrorCode, code)
	}
	if deprecated {
		if v.Options == nil {
			v.Options = &descriptorpb.EnumValueOptions{}
		}
		v.Options.Deprecated = proto.Bool(true)
	}
	return v
}

// withHTTPStatus 给枚举值追加 http_status 选项（与已有的 error_code 选项并存）。
func withHTTPStatus(v *descriptorpb.EnumValueDescriptorProto, status uint64) *descriptorpb.EnumValueDescriptorProto {
	if v.Options == nil {
		v.Options = &descriptorpb.EnumValueOptions{}
	}
	raw := append([]byte(nil), v.Options.ProtoReflect().GetUnknown()...)
	raw = protowire.AppendTag(raw, errorenum.FieldHTTPStatus, protowire.VarintType)
	v.Options.ProtoReflect().SetUnknown(protowire.AppendVarint(raw, status))
	return v
}

// commonFile 是平台通用错误枚举，含两个带 http_status 标注的传输类 reason。
func commonFile() *descriptorpb.FileDescriptorProto {
	return &descriptorpb.FileDescriptorProto{
		Name:    proto.String("iot/common/v1/errors.proto"),
		Package: proto.String("iot.common.v1"),
		EnumType: []*descriptorpb.EnumDescriptorProto{
			errEnum("CommonErrorReason", 13,
				val("COMMON_ERROR_REASON_UNSPECIFIED", 0, 0, false),
				val("COMMON_ERROR_REASON_ROUTE_NOT_FOUND", 15, 5, false),
				withHTTPStatus(val("COMMON_ERROR_REASON_METHOD_NOT_ALLOWED", 16, 12, false), 405),
				withHTTPStatus(val("COMMON_ERROR_REASON_REQUEST_BODY_TOO_LARGE", 17, 3, false), 413),
			),
		},
	}
}

func errEnum(name string, defaultCode uint64, values ...*descriptorpb.EnumValueDescriptorProto) *descriptorpb.EnumDescriptorProto {
	return &descriptorpb.EnumDescriptorProto{
		Name:    proto.String(name),
		Value:   values,
		Options: codeOpt(&descriptorpb.EnumOptions{}, errorenum.FieldErrorDefaultCode, defaultCode),
	}
}

func loc(comment string, path ...int32) *descriptorpb.SourceCodeInfo_Location {
	return &descriptorpb.SourceCodeInfo_Location{Path: path, LeadingComments: proto.String(comment)}
}

// deviceFile 是设备域的错误枚举：含注释、类别覆盖、废弃值与普通（非错误）枚举。
func deviceFile() *descriptorpb.FileDescriptorProto {
	return &descriptorpb.FileDescriptorProto{
		Name:    proto.String("iot/device/v1/errors.proto"),
		Package: proto.String("iot.device.v1"),
		EnumType: []*descriptorpb.EnumDescriptorProto{
			errEnum("DeviceErrorReason", 9,
				val("DEVICE_ERROR_REASON_UNSPECIFIED", 0, 0, false),
				val("DEVICE_ERROR_REASON_DEVICE_NOT_FOUND", 1, 5, false),
				val("DEVICE_ERROR_REASON_DEVICE_DISABLED", 2, 0, false),
				val("DEVICE_ERROR_REASON_DEVICE_LEGACY", 3, 0, true),
			),
			{Name: proto.String("DeviceState"), Value: []*descriptorpb.EnumValueDescriptorProto{val("DEVICE_STATE_X", 0, 0, false)}},
		},
		SourceCodeInfo: &descriptorpb.SourceCodeInfo{Location: []*descriptorpb.SourceCodeInfo_Location{
			loc(" DeviceErrorReason 是设备域的错误原因。\n 第二行。\n", 5, 0),
			loc(" 设备不存在 | 或无权访问。\n", 5, 0, 2, 1),
			loc(" Disabled devices\n reject operations.\n", 5, 0, 2, 2),
			{Path: []int32{5, 0, 2, 3}},
		}},
	}
}

// otaFile 的错误枚举嵌套在消息中。
func otaFile(values ...*descriptorpb.EnumValueDescriptorProto) *descriptorpb.FileDescriptorProto {
	return &descriptorpb.FileDescriptorProto{
		Name:    proto.String("iot/ota/v1/errors.proto"),
		Package: proto.String("iot.ota.v1"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Outer"),
			NestedType: []*descriptorpb.DescriptorProto{{
				Name:     proto.String("Inner"),
				EnumType: []*descriptorpb.EnumDescriptorProto{errEnum("OtaErrorReason", 13, values...)},
			}},
		}},
		SourceCodeInfo: &descriptorpb.SourceCodeInfo{Location: []*descriptorpb.SourceCodeInfo_Location{
			loc(" 升级任务不存在。\n", 4, 0, 3, 0, 4, 0, 2, 1),
		}},
	}
}

func writeSet(t *testing.T, files ...*descriptorpb.FileDescriptorProto) string {
	t.Helper()
	data, err := proto.Marshal(&descriptorpb.FileDescriptorSet{File: files})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "api.binpb")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCollectAndRender(t *testing.T) {
	set := &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{
		otaFile(val("OTA_ERROR_REASON_UNSPECIFIED", 0, 0, false), val("OTA_ERROR_REASON_OTA_JOB_NOT_FOUND", 1, 5, false)),
		deviceFile(),
	}}
	enums, err := collect(set)
	if err != nil {
		t.Fatal(err)
	}
	if len(enums) != 2 || enums[0].fullName() != "iot.device.v1.DeviceErrorReason" ||
		enums[1].fullName() != "iot.ota.v1.Outer.Inner.OtaErrorReason" {
		t.Fatalf("枚举收集或排序错误：%+v", enums)
	}
	if errs := validate(enums); len(errs) != 0 {
		t.Fatalf("不应有错误：%v", errs)
	}
	doc := string(render(enums))
	for _, want := range []string{
		"- 错误枚举 2 个，reason 4 个。",
		"## iot.device.v1",
		"### DeviceErrorReason",
		"- 默认类别：`FAILED_PRECONDITION`",
		"- 说明：DeviceErrorReason 是设备域的错误原因。第二行。",
		"| `DEVICE_NOT_FOUND` | `NOT_FOUND` | 404 | 设备不存在 \\| 或无权访问。 |",
		"| `DEVICE_DISABLED` | `FAILED_PRECONDITION` | 400 | Disabled devices reject operations. |",
		"| `DEVICE_LEGACY` | `FAILED_PRECONDITION` | 400 | **已废弃**。 |",
		"## iot.ota.v1",
		"### Outer.Inner.OtaErrorReason",
		"| `OTA_JOB_NOT_FOUND` | `NOT_FOUND` | 404 | 升级任务不存在。 |",
	} {
		if !strings.Contains(doc, want) {
			t.Errorf("文档缺少 %q：\n%s", want, doc)
		}
	}
	if strings.Contains(doc, "DEVICE_STATE") || strings.Contains(doc, "UNSPECIFIED") {
		t.Error("非错误枚举与 0 值不应出现在文档中")
	}
	if !bytes.Equal(render(enums), render(enums)) {
		t.Error("生成结果应稳定")
	}
}

func TestRenderHTTPStatusAnnotation(t *testing.T) {
	enums, err := collect(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{commonFile(), deviceFile()}})
	if err != nil {
		t.Fatal(err)
	}
	if errs := validate(enums); len(errs) != 0 {
		t.Fatalf("不应有错误：%v", errs)
	}
	doc := string(render(enums))
	for _, want := range []string{
		"| `ROUTE_NOT_FOUND` | `NOT_FOUND` | 404 |",
		"| `METHOD_NOT_ALLOWED` | `UNIMPLEMENTED` | 405 |",
		"| `REQUEST_BODY_TOO_LARGE` | `INVALID_ARGUMENT` | 413 |",
		"| `DEVICE_NOT_FOUND` | `NOT_FOUND` | 404 |",
		"标注 `http_status` 的 reason 使用固定状态码",
	} {
		if !strings.Contains(doc, want) {
			t.Errorf("文档缺少 %q：\n%s", want, doc)
		}
	}
}

func TestValidateHTTPStatus(t *testing.T) {
	tests := []struct {
		name    string
		files   []*descriptorpb.FileDescriptorProto
		wantErr string
	}{
		{
			name:    "非 common 枚举误用",
			files:   []*descriptorpb.FileDescriptorProto{otaFile(withHTTPStatus(val("OTA_ERROR_REASON_OTA_GONE", 1, 0, false), 410))},
			wantErr: "http_status 只允许标注在 iot.common.v1.CommonErrorReason 中",
		},
		{
			name: "取值越界",
			files: []*descriptorpb.FileDescriptorProto{{
				Name:    proto.String("iot/common/v1/errors.proto"),
				Package: proto.String("iot.common.v1"),
				EnumType: []*descriptorpb.EnumDescriptorProto{errEnum("CommonErrorReason", 13,
					withHTTPStatus(val("COMMON_ERROR_REASON_TEAPOT", 1, 0, false), 302))},
			}},
			wantErr: "http_status 302 非法",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			enums, err := collect(&descriptorpb.FileDescriptorSet{File: tt.files})
			if err != nil {
				t.Fatal(err)
			}
			errs := validate(enums)
			if len(errs) != 1 || !strings.Contains(errs[0].Error(), tt.wantErr) {
				t.Fatalf("期望 1 个包含 %q 的错误，实际 %v", tt.wantErr, errs)
			}
		})
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		values  []*descriptorpb.EnumValueDescriptorProto
		wantErr []string
	}{
		{
			name:    "跨包重复",
			values:  []*descriptorpb.EnumValueDescriptorProto{val("OTA_ERROR_REASON_DEVICE_NOT_FOUND", 1, 0, false)},
			wantErr: []string{`reason "DEVICE_NOT_FOUND" 重复`, "iot.device.v1.DEVICE_ERROR_REASON_DEVICE_NOT_FOUND", "iot.ota.v1.OTA_ERROR_REASON_DEVICE_NOT_FOUND"},
		},
		{
			name:    "保留字",
			values:  []*descriptorpb.EnumValueDescriptorProto{val("OTA_ERROR_REASON_UNKNOWN", 1, 0, false)},
			wantErr: []string{`reason "UNKNOWN" 为保留字`},
		},
		{
			name:    "格式非法",
			values:  []*descriptorpb.EnumValueDescriptorProto{val("OTA_ERROR_REASON_X_", 1, 0, false)},
			wantErr: []string{`reason "X_" 格式非法`},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			enums, err := collect(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{deviceFile(), otaFile(tt.values...)}})
			if err != nil {
				t.Fatal(err)
			}
			errs := validate(enums)
			if len(errs) != 1 {
				t.Fatalf("期望 1 个错误，实际 %v", errs)
			}
			for _, want := range tt.wantErr {
				if !strings.Contains(errs[0].Error(), want) {
					t.Errorf("错误信息缺少 %q：%v", want, errs[0])
				}
			}
		})
	}
}

func TestCollectPrefixMismatch(t *testing.T) {
	for _, f := range []*descriptorpb.FileDescriptorProto{
		otaFile(val("WRONG_PREFIX", 1, 0, false)),
		{Name: proto.String("a.proto"), EnumType: []*descriptorpb.EnumDescriptorProto{errEnum("AErrorReason", 13, val("WRONG", 1, 0, false))}},
	} {
		_, err := collect(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{f}})
		if err == nil || !strings.Contains(err.Error(), "必须以") {
			t.Errorf("期望前缀错误，实际 %v", err)
		}
	}
}

func TestRenderWithoutPackage(t *testing.T) {
	f := &descriptorpb.FileDescriptorProto{
		Name:     proto.String("a.proto"),
		EnumType: []*descriptorpb.EnumDescriptorProto{errEnum("AErrorReason", 13, val("A_ERROR_REASON_BOOM", 1, 0, false))},
	}
	enums, err := collect(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{f}})
	if err != nil {
		t.Fatal(err)
	}
	doc := string(render(enums))
	if !strings.Contains(doc, "## （无包名）") || !strings.Contains(doc, "`AErrorReason`") {
		t.Errorf("无包名时渲染异常：\n%s", doc)
	}
}

func TestRun(t *testing.T) {
	good := writeSet(t, deviceFile())
	dup := writeSet(t, deviceFile(), otaFile(val("OTA_ERROR_REASON_DEVICE_DISABLED", 1, 0, false)))
	mismatch := writeSet(t, otaFile(val("WRONG_PREFIX", 1, 0, false)))
	garbage := filepath.Join(t.TempDir(), "garbage.binpb")
	if err := os.WriteFile(garbage, []byte{0xff, 0xff}, 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "docs", "api", "error-codes.md")
	stale := filepath.Join(t.TempDir(), "stale.md")
	if err := os.WriteFile(stale, []byte("旧内容\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	blocker := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	// 用例按顺序执行：先生成，再校验。
	tests := []struct {
		name     string
		args     []string
		wantCode int
		wantOut  string
		wantErr  string
	}{
		{name: "生成文档", args: []string{"-descriptor-set", good, "-out", out}, wantCode: 0, wantOut: "reason 全局唯一（3 个）"},
		{name: "校验一致", args: []string{"-descriptor-set", good, "-out", out, "-check"}, wantCode: 0, wantOut: "与 proto 一致"},
		{name: "校验不一致", args: []string{"-descriptor-set", good, "-out", stale, "-check"}, wantCode: 1, wantErr: "请执行 make proto"},
		{
			name: "文档不存在", args: []string{"-descriptor-set", good, "-out", filepath.Join(t.TempDir(), "none.md"), "-check"},
			wantCode: 1, wantErr: "请执行 make proto",
		},
		{name: "文档路径是目录", args: []string{"-descriptor-set", good, "-out", t.TempDir(), "-check"}, wantCode: 2, wantErr: "errcodes:"},
		{name: "reason 重复", args: []string{"-descriptor-set", dup, "-out", out}, wantCode: 1, wantErr: `reason "DEVICE_DISABLED" 重复`},
		{name: "前缀错误", args: []string{"-descriptor-set", mismatch, "-out", out}, wantCode: 1, wantErr: "必须以"},
		{name: "缺少参数", args: []string{"-out", out}, wantCode: 2, wantErr: "必须指定"},
		{name: "未知参数", args: []string{"-x"}, wantCode: 2, wantErr: "flag provided but not defined"},
		{name: "描述集不存在", args: []string{"-descriptor-set", "/nonexistent", "-out", out}, wantCode: 2, wantErr: "读取描述集"},
		{name: "描述集损坏", args: []string{"-descriptor-set", garbage, "-out", out}, wantCode: 2, wantErr: "解析描述集"},
		{name: "无法创建目录", args: []string{"-descriptor-set", good, "-out", filepath.Join(blocker, "x.md")}, wantCode: 2, wantErr: "创建目录"},
		{name: "无法写入", args: []string{"-descriptor-set", good, "-out", t.TempDir()}, wantCode: 2, wantErr: "写入"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(tt.args, &stdout, &stderr); code != tt.wantCode {
				t.Errorf("退出码 %d，期望 %d；stdout：%s stderr：%s", code, tt.wantCode, stdout.String(), stderr.String())
			}
			if !strings.Contains(stdout.String(), tt.wantOut) {
				t.Errorf("stdout 缺少 %q：%s", tt.wantOut, stdout.String())
			}
			if !strings.Contains(stderr.String(), tt.wantErr) {
				t.Errorf("stderr 缺少 %q：%s", tt.wantErr, stderr.String())
			}
		})
	}
}

func TestEscapeCell(t *testing.T) {
	tests := map[string]string{
		"普通文本":                 "普通文本",
		"去掉 FOO_BAR_ 前缀":       `去掉 FOO\_BAR\_ 前缀`,
		"*强调* 与 `A_B*C` 代码":    "\\*强调\\* 与 `A_B*C` 代码",
		"a | b，代码中 `x|y` 同样转义": "a \\| b，代码中 `x\\|y` 同样转义",
	}
	for in, want := range tests {
		if got := escapeCell(in); got != want {
			t.Errorf("escapeCell(%q) = %q，期望 %q", in, got, want)
		}
	}
}
