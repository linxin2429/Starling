package dispatch

import (
	"strings"
	"testing"
	"unicode/utf8"
)

// FuzzAddress 覆盖 UTF-8、头注入、未规范化号码和隐含查询跳转，不发起网络访问。
func FuzzAddress(f *testing.F) {
	for _, seed := range []string{
		"User+unit@Example.COM", "x@127.0.0.1", "x\r\nCc:z@example.org", "\"A\" <x@example.org>",
		"+8613800000000", " 13800000000", "https://hooks.example.org/send", "https://bücher.example.org/a",
		"https://host.example.org:443/x/../y", "https://user@localhost/", "\x00\xff\t",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		for _, c := range []Channel{SMTP, AliSMS, AliVoice, TencentSMS} {
			addr, err := NormalizeAddress(c, raw)
			if err != nil {
				continue
			}
			again, err := NormalizeAddress(c, addr)
			if err != nil || again != addr || !utf8.ValidString(addr) || strings.ContainsAny(addr, "\x00\r\n\t") {
				t.Fatal("地址规范化未保持幂等或保留控制字符")
			}
		}
		if host, ok := webhookURL(raw); ok {
			if !domain(host) || !strings.HasPrefix(raw, "https://"+host) || strings.ContainsAny(raw, "?#@\\%") {
				t.Fatal("允许的回证 URL 含歧义")
			}
		}
	})
}

// FuzzDispatchMaterial 反序列化受限的内部材料。可执行输入必须能稳定重编码和再校验。
func FuzzDispatchMaterial(f *testing.F) {
	f.Add([]byte(`{"Operation":"SEND","Operation":"PROBE"}`))
	f.Add([]byte(`{"Channel":"WEBHOOK","Endpoint":{"URL":"https://example.org/x"}}`))
	f.Add([]byte{0xff, '{', '}'})
	f.Fuzz(func(t *testing.T, b []byte) {
		var m Material
		if Decode(b, &m) != nil {
			return
		}
		canonical, err := Encode(m)
		if err != nil {
			return
		}
		var check Material
		if Decode(canonical, &check) != nil {
			t.Fatal("合法材料编码后不能解析")
		}
	})
}
