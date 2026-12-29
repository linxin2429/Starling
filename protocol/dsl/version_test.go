package dsl

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"
)

func TestCompareVersion(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, a, b string
		want       int
	}{
		{name: "末尾的 0 段", a: "1.2", b: "1.2.0", want: 0},
		{name: "末段数字", a: "1.2.0", b: "1.2.1", want: -1},
		{name: "段数不同按数值", a: "1.2.1", b: "1.10", want: -1},
		{name: "数字段按数值", a: "1.2", b: "1.10", want: -1},
		{name: "非数字段大于缺失段", a: "1.2.0-rc1", b: "1.2.0", want: 1},
		{name: "非数字段小于更大的数字段", a: "1.2.0-rc1", b: "1.2.1", want: -1},
		{name: "非数字段按字节序", a: "1.2.0-rc1", b: "1.2.0-rc2", want: -1},
		{name: "非数字段前缀较小", a: "1.2.0-rc", b: "1.2.0-rc1", want: -1},
		{name: "忽略构建元数据", a: "1.2.0+b1", b: "1.2.0+b2", want: 0},
		{name: "构建元数据与末尾 0 段", a: "1.2+b1", b: "1.2.0", want: 0},
		{name: "连字符与点等价", a: "1-2", b: "1.2", want: 0},
		{name: "前导零", a: "007", b: "7", want: 0},
		{name: "全为 0", a: "0", b: "0.0.0", want: 0},
		{name: "大写字母在前", a: "1.A", b: "1.a", want: -1},
		{name: "非数字段大于数字段", a: "1.a", b: "1.999999999", want: 1},
		{name: "10 位数字是非数字段", a: "1.1000000000", b: "1.999999999", want: 1},
		{name: "字母开头的主段", a: "V1", b: "2", want: 1},
		{name: "下划线属于段内", a: "1_2", b: "1", want: 1},
		{name: "首段决定", a: "2", b: "1.99", want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if !ValidVersion(tt.a) || !ValidVersion(tt.b) {
				t.Fatal("合法版本串未通过语法检查")
			}
			got, err := CompareVersion(tt.a, tt.b)
			if err != nil || got != tt.want {
				t.Fatalf("CompareVersion(%q, %q) = (%d, %v)，期望 %d", tt.a, tt.b, got, err, tt.want)
			}
			rev, _ := CompareVersion(tt.b, tt.a)
			if rev != -tt.want {
				t.Fatalf("CompareVersion(%q, %q) = %d，不反对称", tt.b, tt.a, rev)
			}
			ka, _ := VersionKey(tt.a)
			kb, _ := VersionKey(tt.b)
			if c := bytes.Compare(ka, kb); c != tt.want {
				t.Fatalf("VersionKey 字节序 %d，期望 %d（%q, %q）", c, tt.want, tt.a, tt.b)
			}
		})
	}
}

func TestVersionInvalid(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, v string }{
		{name: "空串", v: ""},
		{name: "只有点", v: "."},
		{name: "点结尾", v: "1."},
		{name: "点开头", v: ".1"},
		{name: "连续点", v: "1..2"},
		{name: "点后接连字符", v: "1.-2"},
		{name: "连字符开头", v: "-1"},
		{name: "构建元数据为空", v: "1+"},
		{name: "两个加号", v: "1+a+b"},
		{name: "主体为空", v: "+b"},
		{name: "构建元数据以点开头", v: "1+.a"},
		{name: "空格", v: "1 2"},
		{name: "斜杠", v: "1/2"},
		{name: "星号", v: "v1.2*"},
		{name: "非 ASCII", v: "上1"},
		{name: "NUL", v: "1.2\x00"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if ValidVersion(tt.v) {
				t.Fatalf("ValidVersion(%q) = true", tt.v)
			}
			if _, err := VersionKey(tt.v); !errors.Is(err, ErrInvalidVersion) {
				t.Fatalf("VersionKey(%q) = %v，期望 ErrInvalidVersion", tt.v, err)
			}
			if _, err := CompareVersion(tt.v, "1"); !errors.Is(err, ErrInvalidVersion) {
				t.Fatalf("CompareVersion(%q, 1) = %v", tt.v, err)
			}
			if _, err := CompareVersion("1", tt.v); !errors.Is(err, ErrInvalidVersion) {
				t.Fatalf("CompareVersion(1, %q) = %v", tt.v, err)
			}
		})
	}
}

// TestVersionKeyGolden 固定编码格式（P4 写入 device.fw_version_key，格式冻结）。
func TestVersionKeyGolden(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, v, hex string }{
		{name: "全为 0 时为空", v: "0", hex: ""},
		{name: "数字段", v: "1.2", hex: "0100000001" + "0100000002"},
		{name: "去掉末尾 0 段与构建元数据", v: "1.2.0+build.7", hex: "0100000001" + "0100000002"},
		{name: "非数字段", v: "1.0.rc1", hex: "0100000001" + "0100000000" + "02" + hex.EncodeToString([]byte("rc1")) + "00"},
		{name: "9 位数字", v: "999999999", hex: "013b9ac9ff"},
		{name: "10 位数字按非数字段", v: "1234567890", hex: "02" + hex.EncodeToString([]byte("1234567890")) + "00"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			k, err := VersionKey(tt.v)
			if err != nil || hex.EncodeToString(k) != tt.hex {
				t.Fatalf("VersionKey(%q) = (%x, %v)，期望 %s", tt.v, k, err, tt.hex)
			}
		})
	}
}
