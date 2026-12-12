package dsl

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

// FuzzParse 断言：Parse 不 panic；失败时是带已知规则、位置在源串内的 *Error；成功时比较个数与树一致，
// 规范形式不超过上限，且 String 后再 Parse 得到相同的规范形式（不动点）。
func FuzzParse(f *testing.F) {
	for _, s := range []string{
		``, `state = STATE_ONLINE`, `tags.region:*`, `NOT (tags.a="1" OR tags.b="2")`,
		`product_key="a1B2c3D4e5F" AND tags.region="sh" AND state=STATE_ONLINE`,
		`tags.a="1" AND tags.b="2" OR tags.c="3"`, `display_name = "a\"b\\c\**"`, `device_name = "dev-*"`,
		`name = "devices/` + uuidA + `"`, `group = "deviceGroups/` + uuidB + `"`,
		`create_time >= "2024-01-01T00:00:00Z"`, `firmware_version >= "1.2.0-rc1"`,
		`((((tags.a="1"))))`, `NOT (NOT tags.a="1")`, `tags.a="1"AND(tags.b="2")`,
		`tags.a="1" AND tags.b="1" OR (tags.a="1" AND tags.b="1" OR (tags.x="1"))`,
		`state = *abc`, `"unterminated`, "display_name = \"\xff\"", `foo="x"`,
		`create_time > "2024-01-01T00:00:00.5+08:00"`, `create_time > "2024-01-01T0:00:00Z"`,
		// 贴近上限：规范形式恰为 10 层、NOT 下的 NOT 与混用补括号到 11 层、规范形式超过 1024 字节。
		mixed(5, `NOT tags.x="1"`), mixed(5, `NOT (NOT tags.x="1")`), mixed(6, `tags.x="1"`), longCanon(),
	} {
		f.Add(s, false)
		f.Add(s, true)
	}
	f.Fuzz(func(t *testing.T, src string, fw bool) {
		s := deviceSchema(fw)
		flt, err := Parse(src, s)
		if err != nil {
			var de *Error
			if !errors.As(err, &de) || !knownRules[de.Rule] || de.Pos < 0 || de.Pos > len(src) || de.Message == "" {
				t.Fatalf("错误不符合约定：%v", err)
			}
			return
		}
		if flt == nil {
			if strings.Trim(src, " \t") != "" {
				t.Fatalf("非空条件返回 nil：%q", src)
			}
			return
		}
		n := 0
		Walk(flt.Root, func(e Expr) bool {
			if _, ok := e.(*Compare); ok {
				n++
			}
			return true
		})
		if n != flt.Comparisons || n > MaxComparisons {
			t.Fatalf("Comparisons = %d，树中有 %d 个比较", flt.Comparisons, n)
		}
		canon := flt.String()
		if len(canon) > MaxFilterBytes {
			t.Fatalf("规范形式超长：%d 字节", len(canon))
		}
		again, err := Parse(canon, s)
		if err != nil {
			t.Fatalf("规范形式 %q 解析失败：%v（源串 %q）", canon, err, src)
		}
		if again.String() != canon || again.Comparisons != flt.Comparisons {
			t.Fatalf("规范形式不是不动点：%q → %q", canon, again.String())
		}
	})
}

// FuzzVersionKey 断言：VersionKey 与 CompareVersion 对合法性的判定一致；两个合法版本的编码字节序与
// CompareVersion 一致（相等时编码相同），且 CompareVersion 反对称。
func FuzzVersionKey(f *testing.F) {
	for _, p := range [][2]string{
		{"1.2", "1.2.0"},
		{"1.2.1", "1.10"},
		{"1.2.0-rc1", "1.2.0"},
		{"1.0+b1", "1+b2"},
		{"007", "7"},
		{"1.1000000000", "1.999999999"},
		{"0", "0.a"},
		{"V1", "1"},
		{"1..2", "1"},
		{"", "+"},
	} {
		f.Add(p[0], p[1])
	}
	f.Fuzz(func(t *testing.T, a, b string) {
		ka, errA := VersionKey(a)
		kb, errB := VersionKey(b)
		c, err := CompareVersion(a, b)
		if (errA == nil && errB == nil) != (err == nil) {
			t.Fatalf("合法性判定不一致：VersionKey %v / %v，CompareVersion %v", errA, errB, err)
		}
		if err != nil {
			if !errors.Is(err, ErrInvalidVersion) {
				t.Fatalf("错误不是 ErrInvalidVersion：%v", err)
			}
			return
		}
		if got := bytes.Compare(ka, kb); got != c {
			t.Fatalf("字节序 %d 与 CompareVersion %d 不一致：%q %q → %x %x", got, c, a, b, ka, kb)
		}
		if rev, _ := CompareVersion(b, a); rev != -c {
			t.Fatalf("CompareVersion 不反对称：%q %q", a, b)
		}
	})
}
