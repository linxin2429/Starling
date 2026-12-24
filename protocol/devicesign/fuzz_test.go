package devicesign

import (
	"errors"
	"strings"
	"testing"
)

// FuzzParse 断言：失败时一定是已声明的错误；成功时长度与取值在上限之内，且不持有正确密钥就不能通过校验。
func FuzzParse(f *testing.F) {
	for _, s := range []string{
		tvPassword, tvRegister, "", "v=1", "v=1&v=1", strings.ReplaceAll(tvPassword, "&", ";"),
		strings.ToUpper(tvPassword), tvPassword + "&x=%zz", strings.Repeat("&", 64), "v=1&et=999999999999999999&m=hmacsha256&s=" + tvSig,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		p, err := Parse(s)
		if err != nil {
			if !errors.Is(err, ErrMalformed) && !errors.Is(err, ErrUnsupported) {
				t.Fatalf("未声明的错误：%v", err)
			}
			return
		}
		if len(s) > MaxPasswordBytes || p.ExpireTime < 0 || p.Register != (p.Nonce != "") {
			t.Fatalf("通过的口令不合法：%q → %v", s, p)
		}
		if Verify(p, tvClientID, tvClientID, []byte("another-secret")) || Verify(p, tvClientID, tvClientID, nil) {
			t.Fatalf("错误的密钥通过了校验：%q", s)
		}
	})
}

// FuzzRoundTrip 断言：任意身份、et 与密钥生成的口令都能解析并通过校验，改动密钥后不能通过。
func FuzzRoundTrip(f *testing.F) {
	f.Add(tvClientID, int64(tvET), []byte(tvSecret))
	f.Add("", int64(0), []byte{0})
	f.Add("a\nb", int64(1), []byte("k"))
	f.Fuzz(func(t *testing.T, id string, et int64, secret []byte) {
		if et < 0 || et >= 1e18 || len(secret) == 0 {
			return
		}
		p, err := Parse(NewPassword(id, id, et, secret))
		if err != nil || p.ExpireTime != et || !Verify(p, id, id, secret) {
			t.Fatalf("往返失败：id=%q et=%d：%v", id, et, err)
		}
		wrong := append([]byte{secret[0] ^ 1}, secret[1:]...)
		if Verify(p, id, id, wrong) {
			t.Fatalf("改动后的密钥通过了校验：id=%q et=%d", id, et)
		}
	})
}
