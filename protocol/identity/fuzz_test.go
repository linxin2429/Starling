package identity

import (
	"errors"
	"strings"
	"testing"
)

// FuzzParseClientID 断言：解析成功时两段各自合法且 ClientID 往返得到原串；失败时一定是 ErrInvalidClientID，
// 且确实不存在合法的拆分。
func FuzzParseClientID(f *testing.F) {
	for _, s := range []string{
		"a1B2c3D4e5F.dev-0001", "k9SubProd01.a@b:c", "abc.dev1", "a1B2c3D4e5F.", ".dev1",
		"a1B2c3D4e5F.dev.1", "a1B2c3D4e5F..dev1", strings.Repeat("Z", 32) + "." + strings.Repeat("d", 64),
		strings.Repeat("Z", 33) + ".dev1", "",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		pk, dn, err := ParseClientID(s)
		if err != nil {
			if !errors.Is(err, ErrInvalidClientID) {
				t.Fatalf("错误不是 ErrInvalidClientID：%v", err)
			}
			if i := strings.IndexByte(s, '.'); i >= 0 && ValidateProductKey(s[:i]) == nil && ValidateDeviceName(s[i+1:]) == nil {
				t.Fatalf("合法的 ClientId 被拒绝：%q", s)
			}
			return
		}
		if ValidateProductKey(pk) != nil || ValidateDeviceName(dn) != nil {
			t.Fatalf("通过的两段不合法：%q", s)
		}
		if ClientID(pk, dn) != s {
			t.Fatalf("往返不一致：%q → (%q, %q)", s, pk, dn)
		}
	})
}
