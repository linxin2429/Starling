package errorenum

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

func withUnknown[T proto.Message](opts T, raw []byte) T {
	opts.ProtoReflect().SetUnknown(raw)
	return opts
}

func varintField(field protowire.Number, v uint64) []byte {
	raw := protowire.AppendTag(nil, field, protowire.VarintType)
	return protowire.AppendVarint(raw, v)
}

func TestPrefixAndReason(t *testing.T) {
	cases := map[string]string{
		"DeviceErrorReason": "DEVICE_ERROR_REASON_",
		"HTTPErrorReason":   "HTTP_ERROR_REASON_",
		"Lwm2mErrorReason":  "LWM2M_ERROR_REASON_",
		"OTAError":          "OTA_ERROR_",
	}
	for in, want := range cases {
		if got := Prefix(in); got != want {
			t.Errorf("Prefix(%q) = %q，期望 %q", in, got, want)
		}
	}
	tests := []struct {
		enum, value, want string
		wantErr           bool
	}{
		{"DeviceErrorReason", "DEVICE_ERROR_REASON_DEVICE_NOT_FOUND", "DEVICE_NOT_FOUND", false},
		{"DeviceErrorReason", "WRONG_PREFIX", "", true},
		{"DeviceErrorReason", "DEVICE_ERROR_REASON_", "", true},
	}
	for _, tt := range tests {
		got, err := Reason(tt.enum, tt.value)
		if got != tt.want || (err != nil) != tt.wantErr {
			t.Errorf("Reason(%q, %q) = (%q, %v)", tt.enum, tt.value, got, err)
		}
		if err != nil && !strings.Contains(err.Error(), "DEVICE_ERROR_REASON_") {
			t.Errorf("错误信息应包含期望前缀：%v", err)
		}
	}
}

func TestCodes(t *testing.T) {
	tests := []struct {
		code     int32
		wantName string
		wantHTTP int
	}{
		{0, "OK", 200},
		{1, "CANCELLED", 499}, //nolint:misspell // google.rpc.Code 官方枚举名
		{5, "NOT_FOUND", 404},
		{8, "RESOURCE_EXHAUSTED", 429},
		{9, "FAILED_PRECONDITION", 400},
		{16, "UNAUTHENTICATED", 401},
		{-1, "", 0},
		{17, "", 0},
	}
	for _, tt := range tests {
		if got := CodeName(tt.code); got != tt.wantName {
			t.Errorf("CodeName(%d) = %q，期望 %q", tt.code, got, tt.wantName)
		}
		if got := HTTPStatus(tt.code); got != tt.wantHTTP {
			t.Errorf("HTTPStatus(%d) = %d，期望 %d", tt.code, got, tt.wantHTTP)
		}
	}
}

func TestValidReason(t *testing.T) {
	tests := map[string]bool{
		"DEVICE_NOT_FOUND":       true,
		"AB":                     false,
		"ABC":                    true,
		"device_not_found":       false,
		"_DEVICE":                false,
		"DEVICE_":                false,
		"1DEVICE":                false,
		strings.Repeat("A", 63):  true,
		strings.Repeat("A", 64):  false,
		"DEVICE NOT FOUND":       false,
		"DEVICE_NOT_FOUND_V2":    true,
		"DEVICE-NOT-FOUND":       false,
		"DEVICE__DOUBLE_UNDERSC": true,
	}
	for in, want := range tests {
		if got := ValidReason(in); got != want {
			t.Errorf("ValidReason(%q) = %v，期望 %v", in, got, want)
		}
	}
}

func TestCodeOption(t *testing.T) {
	// 先写一个其他字段（length-delimited），再写目标字段，验证跳过逻辑。
	other := protowire.AppendTag(nil, 7, protowire.BytesType)
	other = protowire.AppendBytes(other, []byte("x"))
	tests := []struct {
		name   string
		opts   proto.Message
		want   int32
		wantOK bool
	}{
		{"nil 接口", nil, 0, false},
		{"nil 指针", (*descriptorpb.EnumOptions)(nil), 0, false},
		{"无选项", &descriptorpb.EnumOptions{}, 0, false},
		{"命中", withUnknown(&descriptorpb.EnumOptions{}, varintField(FieldErrorDefaultCode, 13)), 13, true},
		{
			"跳过其他字段后命中",
			withUnknown(&descriptorpb.EnumOptions{}, append(other, varintField(FieldErrorDefaultCode, 5)...)),
			5, true,
		},
		{"其他字段号", withUnknown(&descriptorpb.EnumOptions{}, varintField(7, 5)), 0, false},
		{"越界", withUnknown(&descriptorpb.EnumOptions{}, varintField(FieldErrorDefaultCode, 99)), 0, false},
		{"标签损坏", withUnknown(&descriptorpb.EnumOptions{}, []byte{0xff}), 0, false},
		{
			"值损坏",
			withUnknown(&descriptorpb.EnumOptions{}, protowire.AppendTag(nil, FieldErrorDefaultCode, protowire.VarintType)),
			0, false,
		},
		{
			"其他字段值损坏",
			withUnknown(&descriptorpb.EnumOptions{}, protowire.AppendTag(nil, 7, protowire.BytesType)),
			0, false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got int32
			var ok bool
			if tt.opts == nil {
				got, ok = CodeOption(nil, FieldErrorDefaultCode)
			} else {
				got, ok = CodeOption(tt.opts, FieldErrorDefaultCode)
			}
			if got != tt.want || ok != tt.wantOK {
				t.Errorf("CodeOption = (%d, %v)，期望 (%d, %v)", got, ok, tt.want, tt.wantOK)
			}
		})
	}
}

func TestHTTPStatusOption(t *testing.T) {
	// int32 的负数按 64 位补码编码为 varint。
	negative := uint64(0xFFFFFFFFFFFFFFFF) // -1
	tests := []struct {
		name   string
		opts   proto.Message
		want   int32
		wantOK bool
	}{
		{"nil 接口", nil, 0, false},
		{"无选项", &descriptorpb.EnumValueOptions{}, 0, false},
		{"命中", withUnknown(&descriptorpb.EnumValueOptions{}, varintField(FieldHTTPStatus, 405)), 405, true},
		{
			"与 error_code 并存",
			withUnknown(&descriptorpb.EnumValueOptions{},
				append(varintField(FieldErrorCode, 12), varintField(FieldHTTPStatus, 413)...)),
			413, true,
		},
		{"负数", withUnknown(&descriptorpb.EnumValueOptions{}, varintField(FieldHTTPStatus, negative)), -1, true},
		{"超出 int32", withUnknown(&descriptorpb.EnumValueOptions{}, varintField(FieldHTTPStatus, 1<<40)), 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := HTTPStatusOption(tt.opts)
			if got != tt.want || ok != tt.wantOK {
				t.Errorf("HTTPStatusOption = (%d, %v)，期望 (%d, %v)", got, ok, tt.want, tt.wantOK)
			}
		})
	}
}

func TestValidHTTPStatus(t *testing.T) {
	for status, want := range map[int32]bool{399: false, 400: true, 405: true, 413: true, 599: true, 600: false, -1: false, 0: false} {
		if got := ValidHTTPStatus(status); got != want {
			t.Errorf("ValidHTTPStatus(%d) = %v，期望 %v", status, got, want)
		}
	}
}
