package ota

import (
	"bytes"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/linxin2429/Starling/protocol/alink"
)

// FuzzParseParams 检查非法输入的错误类别，以及合法通知的再编码稳定性。
func FuzzParseParams(f *testing.F) {
	f.Add(encodeParams(f, fullParams()))
	f.Add(encodeParams(f, diffParams()))
	f.Add(encodeParams(f, mqttParams()))
	f.Add(encodeParams(f, md5Params()))
	f.Add([]byte(`{"isDiff":false,"isDiff":true}`))
	f.Add([]byte("{}"))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, raw []byte) {
		p, err := ParseParams(raw)
		if err != nil {
			if !errors.Is(err, ErrInvalidParams) && !errors.Is(err, ErrInvalidSignature) {
				t.Fatalf("未知解析错误 %v", err)
			}
			return
		}
		if len(raw) > alink.MaxPayloadBytes || p.Validate() != nil || p.Module == "" || len(p.ExtData) > MaxExtDataBytes {
			t.Fatal("接受了无效的 OTA 通知")
		}
		encoded := encodeParams(t, p)
		roundTrip, err := ParseParams(encoded)
		if err != nil || !bytes.Equal(encodeParams(t, roundTrip), encoded) {
			t.Fatalf("往返不一致，错误 %v", err)
		}
	})
}

// FuzzSigningInput 保证所有许可的字段拼成恰好七行，没有额外分隔符或归一化。
func FuzzSigningInput(f *testing.F) {
	f.Add(productKey, "default", "1.3.0", "", digestHex, int64(30), false)
	f.Add(productKey, "", "1.3.0+b1", "1.3.0+b2", digestHex, int64(1<<30), true)
	f.Add(productKey, "foo\nbar", "1.3.0", "", digestHex, int64(1), false)
	f.Add(productKey, "a", "1", "!", digestHex, int64(1), true)
	f.Fuzz(func(t *testing.T, pk, module, version, base, sign string, size int64, diff bool) {
		p := Params{Module: module, Version: version, BaseVersion: base, IsDiff: diff, Size: size, SignMethod: SignSHA256, Sign: sign}
		input, err := p.SigningInput(pk)
		if err != nil {
			if !errors.Is(err, ErrInvalidParams) || input != nil {
				t.Fatalf("非法参数不应产生签名输入，错误 %v", err)
			}
			return
		}
		if module == "" {
			module = DefaultModule
		}
		want := []string{"starling-ota-v1", pk, module, version, base, strconv.FormatInt(size, 10), sign}
		if strings.Count(string(input), "\n") != 6 || bytes.ContainsRune(input, '\r') ||
			string(input) != strings.Join(want, "\n") || diff != (base != "") || size < 1 || size > MaxPackageBytes {
			t.Fatal("签名输入未遵守七行格式")
		}
	})
}
