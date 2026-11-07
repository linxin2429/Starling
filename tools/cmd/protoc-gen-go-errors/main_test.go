package main

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"
)

// withOption 在选项消息的未知字段中写入一个 varint 扩展（模拟 protoc 传入的自定义选项）。
func withOption[T proto.Message](opts T, field protowire.Number, v uint64) T {
	raw := protowire.AppendTag(nil, field, protowire.VarintType)
	raw = protowire.AppendVarint(raw, v)
	opts.ProtoReflect().SetUnknown(raw)
	return opts
}

func request(enumName string, values ...*descriptorpb.EnumValueDescriptorProto) *pluginpb.CodeGeneratorRequest {
	file := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("demo/v1/errors.proto"),
		Package: proto.String("demo.v1"),
		Syntax:  proto.String("proto3"),
		Options: &descriptorpb.FileOptions{GoPackage: proto.String("example.com/demo/v1;demov1")},
		EnumType: []*descriptorpb.EnumDescriptorProto{{
			Name:    proto.String(enumName),
			Value:   values,
			Options: withOption(&descriptorpb.EnumOptions{}, fieldErrorDefaultCode, 13),
		}},
	}
	return &pluginpb.CodeGeneratorRequest{
		FileToGenerate: []string{file.GetName()},
		ProtoFile:      []*descriptorpb.FileDescriptorProto{file},
		Parameter:      proto.String("paths=source_relative"),
	}
}

func value(name string, number int32, code uint64) *descriptorpb.EnumValueDescriptorProto {
	v := &descriptorpb.EnumValueDescriptorProto{Name: proto.String(name), Number: proto.Int32(number)}
	if code > 0 {
		v.Options = withOption(&descriptorpb.EnumValueOptions{}, fieldErrorCode, code)
	}
	return v
}

func generate(t *testing.T, req *pluginpb.CodeGeneratorRequest) (*pluginpb.CodeGeneratorResponse, error) {
	t.Helper()
	gen, err := protogen.Options{}.New(req)
	if err != nil {
		t.Fatalf("创建插件: %v", err)
	}
	if err := run(gen); err != nil {
		return nil, err
	}
	return gen.Response(), nil
}

func TestGenerateReasonAndCode(t *testing.T) {
	resp, err := generate(t, request("DemoErrorReason",
		value("DEMO_ERROR_REASON_UNSPECIFIED", 0, 0),
		value("DEMO_ERROR_REASON_DEVICE_NOT_FOUND", 1, 5),
		value("DEMO_ERROR_REASON_DB_DOWN", 2, 0),
	))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetFile()) != 1 {
		t.Fatalf("期望生成 1 个文件，实际 %d", len(resp.GetFile()))
	}
	f := resp.GetFile()[0]
	if f.GetName() != "demo/v1/errors_errors.pb.go" {
		t.Errorf("文件名错误：%s", f.GetName())
	}
	for _, want := range []string{
		`return "DEVICE_NOT_FOUND"`,
		`return "DB_DOWN"`,
		"return 5 // NOT_FOUND",
		"return 13 // INTERNAL",
		"func (x DemoErrorReason) Reason() string",
		"func (x DemoErrorReason) Code() int32",
	} {
		if !strings.Contains(f.GetContent(), want) {
			t.Errorf("生成代码缺少 %q:\n%s", want, f.GetContent())
		}
	}
}

func TestPrefixMismatchFails(t *testing.T) {
	_, err := generate(t, request("DemoErrorReason",
		value("DEMO_ERROR_REASON_UNSPECIFIED", 0, 0),
		value("WRONG_PREFIX", 1, 0),
	))
	if err == nil || !strings.Contains(err.Error(), "必须以 DEMO_ERROR_REASON_ 为前缀") {
		t.Fatalf("期望前缀错误，实际 %v", err)
	}
}

func TestEnumPrefix(t *testing.T) {
	cases := map[string]string{
		"DeviceErrorReason": "DEVICE_ERROR_REASON_",
		"HTTPErrorReason":   "HTTP_ERROR_REASON_",
		"Lwm2mErrorReason":  "LWM2M_ERROR_REASON_",
		"OTAError":          "OTA_ERROR_",
	}
	for in, want := range cases {
		if got := enumPrefix(in); got != want {
			t.Errorf("enumPrefix(%q) = %q，期望 %q", in, got, want)
		}
	}
}

func TestOptionParsing(t *testing.T) {
	if _, ok := codeOption(nil, fieldErrorCode); ok {
		t.Error("nil 选项应返回 false")
	}
	if _, ok := codeOption(withOption(&descriptorpb.EnumValueOptions{}, fieldErrorCode, 99), fieldErrorCode); ok {
		t.Error("越界的 code 应返回 false")
	}
	if _, ok := codeOption(withOption(&descriptorpb.EnumValueOptions{}, 7, 5), fieldErrorCode); ok {
		t.Error("其他字段号不应命中")
	}
}
