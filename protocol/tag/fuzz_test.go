package tag

import (
	"errors"
	"regexp"
	"strings"
	"testing"
)

var keyPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

// FuzzValidateKey 断言：ValidateKey 与文法 ^[A-Za-z_][A-Za-z0-9_]{0,63}$ 的判定一致，失败时是 RuleInvalidKey；
// IsReserved 与「小写后以 sys_ 开头」一致；合法的单个键值对作为集合时 ValidateSet 的判定与逐个校验一致。
func FuzzValidateKey(f *testing.F) {
	for _, s := range []string{
		"region", "_", "sys_model", "SYS_X", "9a", "a-b", "", strings.Repeat("k", 64), strings.Repeat("k", 65),
		"区域", "a\x00",
	} {
		f.Add(s, "v")
	}
	f.Fuzz(func(t *testing.T, k, v string) {
		err := ValidateKey(k)
		if want := keyPattern.MatchString(k); want != (err == nil) {
			t.Fatalf("ValidateKey(%q) = %v，正则判定 %v", k, err, want)
		}
		if err != nil {
			var te *Error
			if !errors.As(err, &te) || te.Rule != RuleInvalidKey {
				t.Fatalf("错误不符合约定：%v", err)
			}
		}
		// 前 4 个字节逐字节按 ASCII 小写比较：非 ASCII 字符不会折叠为 sys_。
		want := len(k) >= len(ReservedPrefix) && asciiLower(k[:len(ReservedPrefix)]) == ReservedPrefix
		if got := IsReserved(k); got != want {
			t.Fatalf("IsReserved(%q) = %v，期望 %v", k, got, want)
		}
		setErr := ValidateSet(map[string]string{k: v})
		wantOK := err == nil && ValidateValue(v) == nil && len(k)+len(v) <= MaxTotalBytes
		if wantOK != (setErr == nil) {
			t.Fatalf("ValidateSet({%q: %q}) = %v，期望通过 %v", k, v, setErr, wantOK)
		}
	})
}

func asciiLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}
