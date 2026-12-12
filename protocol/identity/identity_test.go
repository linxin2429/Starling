package identity

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateProductKey(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		pk   string
		ok   bool
	}{
		{name: "8 位", pk: "abcd1234", ok: true},
		{name: "32 位", pk: strings.Repeat("Z", 32), ok: true},
		{name: "默认 11 位", pk: "a1B2c3D4e5F", ok: true},
		{name: "空串", pk: ""},
		{name: "7 位", pk: "abc1234"},
		{name: "33 位", pk: strings.Repeat("a", 33)},
		{name: "下划线", pk: "abcd_1234"},
		{name: "点", pk: "abcd.1234"},
		{name: "连字符", pk: "abcd-1234"},
		{name: "非 ASCII", pk: "abcd1234é"},
		{name: "空白", pk: "abcd 1234"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateProductKey(tt.pk)
			if tt.ok != (err == nil) {
				t.Fatalf("ValidateProductKey = %v，期望通过 %v", err, tt.ok)
			}
			if err != nil && !errors.Is(err, ErrInvalidProductKey) {
				t.Fatalf("错误 %v 不是 ErrInvalidProductKey", err)
			}
		})
	}
}

func TestValidateDeviceName(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		dn   string
		ok   bool
	}{
		{name: "4 字节", dn: "dev1", ok: true},
		{name: "64 字节", dn: strings.Repeat("d", 64), ok: true},
		{name: "全部允许的符号", dn: "a_b@c:d-e", ok: true},
		{name: "大写与数字", dn: "DEV-0001", ok: true},
		{name: "3 字节", dn: "dev"},
		{name: "65 字节", dn: strings.Repeat("d", 65)},
		{name: "空串", dn: ""},
		{name: "点", dn: "dev.0001"},
		{name: "斜杠", dn: "dev/0001"},
		{name: "加号", dn: "dev+0001"},
		{name: "井号", dn: "dev#0001"},
		{name: "美元", dn: "dev$0001"},
		{name: "空格", dn: "dev 0001"},
		{name: "单引号", dn: "'dev0001"},
		{name: "非 ASCII", dn: "设备0001"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateDeviceName(tt.dn)
			if tt.ok != (err == nil) {
				t.Fatalf("ValidateDeviceName = %v，期望通过 %v", err, tt.ok)
			}
			if err != nil && !errors.Is(err, ErrInvalidDeviceName) {
				t.Fatalf("错误 %v 不是 ErrInvalidDeviceName", err)
			}
		})
	}
}

func TestValidateDeviceNamePrefix(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		p    string
		ok   bool
	}{
		{name: "1 字节", p: "d", ok: true},
		{name: "以符号结尾", p: "dev-", ok: true},
		{name: "64 字节", p: strings.Repeat("d", 64), ok: true},
		{name: "空串", p: ""},
		{name: "65 字节", p: strings.Repeat("d", 65)},
		{name: "百分号", p: "de%"},
		{name: "点", p: "d.v"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateDeviceNamePrefix(tt.p)
			if tt.ok != (err == nil) {
				t.Fatalf("ValidateDeviceNamePrefix(%q) = %v，期望通过 %v", tt.p, err, tt.ok)
			}
			if err != nil && !errors.Is(err, ErrInvalidDeviceNamePrefix) {
				t.Fatalf("错误 %v 不是 ErrInvalidDeviceNamePrefix", err)
			}
		})
	}
}

func TestClientID(t *testing.T) {
	t.Parallel()
	if got := ClientID("a1B2c3D4e5F", "dev-0001"); got != "a1B2c3D4e5F.dev-0001" {
		t.Fatalf("ClientID = %s", got)
	}
	tests := []struct {
		name   string
		s      string
		pk, dn string
	}{
		{name: "协议示例", s: "a1B2c3D4e5F.dev-0001", pk: "a1B2c3D4e5F", dn: "dev-0001"},
		{name: "deviceName 含冒号与 @", s: "k9SubProd01.a@b:c", pk: "k9SubProd01", dn: "a@b:c"},
		{name: "没有点", s: "a1B2c3D4e5Fdev-0001"},
		{name: "两个点", s: "a1B2c3D4e5F.dev.0001"},
		{name: "productKey 过短", s: "abc.dev-0001"},
		{name: "deviceName 过短", s: "a1B2c3D4e5F.dev"},
		{name: "空 productKey", s: ".dev-0001"},
		{name: "空 deviceName", s: "a1B2c3D4e5F."},
		{name: "空串", s: ""},
		{name: "带附加参数", s: "a1B2c3D4e5F.dev-0001|securemode=2|"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			pk, dn, err := ParseClientID(tt.s)
			if tt.pk == "" {
				if !errors.Is(err, ErrInvalidClientID) || pk != "" || dn != "" {
					t.Fatalf("ParseClientID = (%q, %q, %v)，期望 ErrInvalidClientID", pk, dn, err)
				}
				return
			}
			if err != nil || pk != tt.pk || dn != tt.dn {
				t.Fatalf("ParseClientID = (%q, %q, %v)", pk, dn, err)
			}
		})
	}
}

// TestErrorTextHasNoInput 断言错误文本不回显输入。
func TestErrorTextHasNoInput(t *testing.T) {
	t.Parallel()
	const marker = "=HYPERLINK"
	_, _, clientIDErr := ParseClientID(marker + ".x")
	tests := []struct {
		name string
		err  error
	}{
		{name: "ProductKey", err: ValidateProductKey(marker)},
		{name: "DeviceName", err: ValidateDeviceName(marker)},
		{name: "DeviceNamePrefix", err: ValidateDeviceNamePrefix(marker)},
		{name: "ClientID", err: clientIDErr},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if tt.err == nil || strings.Contains(tt.err.Error(), marker) {
				t.Fatalf("错误 %v 为空或回显了输入", tt.err)
			}
		})
	}
}
