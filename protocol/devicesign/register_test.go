package devicesign

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
)

func TestParseRegisterFields(t *testing.T) {
	t.Parallel()
	const et = "1893456000"
	mqtt, err := Parse(tvRegister)
	if err != nil {
		t.Fatal(err)
	}
	p, err := ParseRegisterFields("1", et, tvNonce, method, strings.ToUpper(tvRegisterSig))
	if err != nil || p != mqtt || !VerifyRegister(p, "a1B2c3D4e5F", "dev-0002", []byte(tvProductSecret)) {
		t.Fatalf("TV-4 注册字段与 MQTT 口令不一致：%v", err)
	}
	raw, sig, ok := p.RegisterSignature()
	if !ok || raw != et || sig != tvRegisterSig {
		t.Fatal("转交验签时没有保留 et 原文或没有规范化十六进制签名")
	}
	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		out := fmt.Sprintf(format, p)
		if strings.Contains(out, tvRegisterSig[:8]) || strings.Contains(out, tvNonce) {
			t.Fatal("格式化输出泄露了注册凭据")
		}
	}
	for _, tt := range []struct {
		name, v, et, n, m, s string
		want                 error
	}{
		{"整数下界", "1", "1", "abcdefgh", method, tvRegisterSig, nil},
		{"整数上界", "1", "9007199254740992", strings.Repeat("_", 64), method, tvRegisterSig, nil},
		{"空整数", "1", "", tvNonce, method, tvRegisterSig, ErrMalformed},
		{"零", "1", "0", tvNonce, method, tvRegisterSig, ErrMalformed},
		{"超出整数上限", "1", "9007199254740993", tvNonce, method, tvRegisterSig, ErrMalformed},
		{"前导零", "1", "0" + et, tvNonce, method, tvRegisterSig, ErrMalformed},
		{"正号", "1", "+1", tvNonce, method, tvRegisterSig, ErrMalformed},
		{"负号", "1", "-1", tvNonce, method, tvRegisterSig, ErrMalformed},
		{"指数", "1", "1e2", tvNonce, method, tvRegisterSig, ErrMalformed},
		{"小数", "1", "2.0", tvNonce, method, tvRegisterSig, ErrMalformed},
		{"缺少版本", "", et, tvNonce, method, tvRegisterSig, ErrMalformed},
		{"版本错误", "2", et, tvNonce, method, tvRegisterSig, ErrUnsupported},
		{"算法错误", "1", et, tvNonce, "sha256", tvRegisterSig, ErrUnsupported},
		{"随机串过短", "1", et, "short", method, tvRegisterSig, ErrMalformed},
		{"随机串过长", "1", et, strings.Repeat("a", 65), method, tvRegisterSig, ErrMalformed},
		{"百分号不能解码", "1", et, "%41bcdefgh", method, tvRegisterSig, ErrMalformed},
		{"随机串非法字符", "1", et, "abcd&foo=bar", method, tvRegisterSig, ErrMalformed},
		{"空签名", "1", et, tvNonce, method, "", ErrMalformed},
		{"签名长度", "1", et, tvNonce, method, tvRegisterSig[1:], ErrMalformed},
		{"签名字符", "1", et, tvNonce, method, "x" + tvRegisterSig[1:], ErrMalformed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p, err := ParseRegisterFields(tt.v, tt.et, tt.n, tt.m, tt.s)
			if !errors.Is(err, tt.want) {
				t.Fatalf("ParseRegisterFields 错误 = %v，期望 %v", err, tt.want)
			}
			if err != nil && p != (Password{}) {
				t.Fatal("解析失败时不应返回部分凭据")
			}
		})
	}
}

func TestRegisterSignature(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{"", tvPassword, strings.Replace(tvRegister, "et=", "et=00", 1)} {
		p, err := Parse(raw)
		if raw != "" && err != nil {
			t.Fatal(err)
		}
		et, sig, ok := p.RegisterSignature()
		if p.Register {
			if !ok || et != "001893456000" || sig != tvRegisterSig {
				t.Fatal("MQTT 注册口令的过期时间必须原样转交")
			}
		} else if ok || et != "" || sig != "" {
			t.Fatal("普通口令或零值不能导出注册签名")
		}
	}
}

// FuzzParseRegisterFields 检查注册字段边界，以及 HTTPS 和 MQTT 对同一合法注册请求的解析一致性。
func FuzzParseRegisterFields(f *testing.F) {
	f.Add("1", "1893456000", tvNonce, method, tvRegisterSig)
	f.Add("1", "9007199254740992", "aA__--00", method, strings.ToUpper(tvRegisterSig))
	f.Add("1", "9007199254740993", tvNonce, method, tvRegisterSig)
	f.Add("1", "0", tvNonce, method, tvRegisterSig)
	f.Add("", "", "", "", "")
	f.Fuzz(func(t *testing.T, v, et, n, m, s string) {
		got, err := ParseRegisterFields(v, et, n, m, s)
		if err != nil {
			if (!errors.Is(err, ErrMalformed) && !errors.Is(err, ErrUnsupported)) || got != (Password{}) {
				t.Fatal("失败必须返回空口令和已声明的错误")
			}
			return
		}
		if got.ExpireTime < 1 || got.ExpireTime > 1<<53 || strconv.FormatInt(got.ExpireTime, 10) != et {
			t.Fatal("et 不是允许范围内的 JSON 正整数")
		}
		raw, sig, ok := got.RegisterSignature()
		want := strings.ToLower(s)
		if !ok || raw != et || sig != want || n != got.Nonce {
			t.Fatal("注册凭据不符合传输约定")
		}
		mqtt, err := Parse("v=" + v + "&a=register&et=" + et + "&n=" + n + "&m=" + m + "&s=" + s)
		if err != nil || mqtt != got {
			t.Fatal("HTTPS 和 MQTT 的注册凭据解析不一致")
		}
	})
}
