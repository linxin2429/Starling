package tsl

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

var update = flag.Bool("update", false, "重写 testdata/golden 下的 .golden 文件")

// TestMarshalGolden 冻结规范输出：testdata/golden/*.json 解析后 Marshal 的结果必须与同名 .golden 文件逐字节相同，
// golden 本身是 Parse + Marshal 的不动点。新增字段只能新增 golden 文件，不能改动已有文件（product 设计第 5.5 节）。
func TestMarshalGolden(t *testing.T) {
	t.Parallel()
	inputs, err := filepath.Glob(filepath.Join("testdata", "golden", "*.json"))
	if err != nil || len(inputs) == 0 {
		t.Fatalf("没有 golden 输入：%v", err)
	}
	for _, in := range inputs {
		name := strings.TrimSuffix(filepath.Base(in), ".json")
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			doc, err := os.ReadFile(in)
			if err != nil {
				t.Fatal(err)
			}
			m, err := Parse(doc)
			if err != nil {
				t.Fatalf("Parse：%v", err)
			}
			got, err := m.Marshal()
			if err != nil {
				t.Fatalf("Marshal：%v", err)
			}
			// golden 文件为规范输出加一个换行（符合 .editorconfig 的 insert_final_newline），比较时去掉这个换行。
			goldenPath := strings.TrimSuffix(in, ".json") + ".golden"
			if *update {
				if err := os.WriteFile(goldenPath, append(slices.Clone(got), '\n'), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			raw, err := os.ReadFile(goldenPath)
			if err != nil {
				t.Fatal(err)
			}
			want, ok := bytes.CutSuffix(raw, []byte("\n"))
			if !ok || !bytes.Equal(got, want) {
				t.Fatalf("规范输出与 golden 不同\n得到：%s\n期望：%s", got, want)
			}
			m2, err := Parse(want)
			if err != nil {
				t.Fatalf("golden 不能被 Parse：%v", err)
			}
			if !reflect.DeepEqual(m, m2) {
				t.Fatalf("golden 解析结果与输入不同\n得到 %s\n期望 %s", dump(m2), dump(m))
			}
			again, err := m2.Marshal()
			if err != nil || !bytes.Equal(again, want) {
				t.Fatalf("golden 不是不动点：%v", err)
			}
		})
	}
}

func TestMarshalLongBoundary(t *testing.T) {
	t.Parallel()
	const safe = int64(1<<53 - 1)
	tests := []struct {
		name string
		v    int64
		want string
	}{
		{"max_safe", safe, `9007199254740991`},
		{"min_safe", -safe, `-9007199254740991`},
		{"above_safe", safe + 1, `"9007199254740992"`},
		{"below_safe", -safe - 1, `"-9007199254740992"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := &Model{Properties: []Property{{
				Identifier: "v", Name: "v", AccessMode: ReadOnly,
				DataType: DataType{Type: TypeLong, Int: &IntSpecs{Min: ptr(tt.v)}},
			}}}
			out, err := m.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(out), `"min":`+tt.want+`}`) {
				t.Fatalf("%d 输出为 %s", tt.v, out)
			}
		})
	}
}

func TestMarshalFloatFormat(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		v    float64
		want string
	}{
		{"zero", 0, "0"},
		{"negative_integer", -40, "-40"},
		{"decimal", 0.1, "0.1"},
		{"small_exponent", 1e-7, "1e-7"},
		{"small_mantissa_exponent", 1.5e-10, "1.5e-10"},
		{"large_exponent", 1e21, "1e+21"},
		{"large_decimal", 123456789.25, "123456789.25"},
		{"small_decimal", 1e-6, "0.000001"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w := &jsonWriter{}
			w.float(tt.v)
			if string(w.buf) != tt.want {
				t.Fatalf("%v 输出为 %s，期望 %s", tt.v, w.buf, tt.want)
			}
		})
	}
}

func TestMarshalRejectsInvalidAndOversized(t *testing.T) {
	t.Parallel()
	if _, err := (&Model{Properties: []Property{{Identifier: "_x"}}}).Marshal(); err == nil {
		t.Fatal("不合法的模型应被拒绝")
	}
	// 1000 个属性，每个描述 256 个三字节字符，规范输出超过 512 KiB。
	desc := strings.Repeat("描", 256)
	m := &Model{}
	for i := range MaxProperties {
		m.Properties = append(m.Properties, Property{
			Identifier: "p" + itoa(i), Name: "n", Description: desc, AccessMode: ReadOnly,
			DataType: DataType{Type: TypeBool},
		})
	}
	_, err := m.Marshal()
	assertRule(t, err, RuleLimitExceeded, "")
}

func TestDigest(t *testing.T) {
	t.Parallel()
	if got := Digest(nil); got != "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
		t.Fatalf("Digest(nil) = %s", got)
	}
	if Digest([]byte("a")) == Digest([]byte("b")) {
		t.Fatal("不同输入的摘要相同")
	}
}
