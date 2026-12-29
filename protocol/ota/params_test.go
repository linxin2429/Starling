package ota

import (
	"bytes"
	"crypto/sha256"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/chunk"
)

func mqttParams() Params {
	p := fullParams()
	p.DownloadProtocol, p.URL, p.FileID, p.BlockSize = DownloadMQTT, "", "fw-0190f3f0", chunk.DefaultSize
	return p
}

func md5Params() Params {
	p := fullParams()
	p.SignMethod, p.Sign = SignMD5, md5Hex
	p.PlatformSignKeyID, p.PlatformSign = "", ""
	return p
}

func encodeParams(t testing.TB, p Params) []byte {
	t.Helper()
	raw, err := json.Marshal(p, jsontext.PreserveRawStrings(true))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestMD5NeverSigned(t *testing.T) {
	t.Parallel()
	p := md5Params()
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	raw := encodeParams(t, p)
	if bytes.Contains(raw, []byte("platformSign")) {
		t.Fatal("MD5 包通知中出现了平台签名或标识")
	}
	if in, err := p.SigningInput(productKey); !errors.Is(err, ErrUnsigned) || in != nil {
		t.Fatalf("MD5 包不应产生签名输入，得到 %q，错误 %v", in, err)
	}
	if err := p.Verify(productKey, 30, sha256.Sum256([]byte(firmware)), publicKeys(t)); !errors.Is(err, ErrUnsigned) {
		t.Fatalf("MD5 包验签得到 %v", err)
	}
	for _, changed := range []Params{
		{PlatformSign: fullSignature}, {PlatformSignKeyID: "ota202601"},
	} {
		p.PlatformSign, p.PlatformSignKeyID = changed.PlatformSign, changed.PlatformSignKeyID
		if err := p.Validate(); !errors.Is(err, ErrInvalidParams) {
			t.Fatalf("MD5 包不得携带平台签名或标识，得到 %v", err)
		}
	}
}

func TestParamLimits(t *testing.T) {
	t.Parallel()
	p := fullParams()
	p.Module = strings.Repeat("a0._", 16)
	p.Version = strings.Repeat("1", 60) + "+a-X"
	p.IsDiff, p.BaseVersion = true, strings.Repeat("!~", 32)
	p.Size = 1 << 30
	p.ExtData = jsontext.Value(`{"x":"` + strings.Repeat("z", 4096-8) + `"}`)
	p.PlatformSignKeyID = strings.Repeat("a0", 16)
	q := mqttParams()
	q.Size, q.BlockSize, q.FileID = 16<<20, 131072, "fw-"+strings.Repeat("a", 61)
	r := mqttParams()
	r.Size, r.BlockSize, r.Module, r.Version, r.PlatformSignKeyID = 1, 256, "a", "0", "a"
	for _, tt := range []struct {
		name  string
		value Params
	}{
		{"full", fullParams()},
		{"diff", diffParams()},
		{"mqtt", mqttParams()},
		{"md5", md5Params()},
		{"https-max", p},
		{"mqtt-max", q},
		{"mqtt-min", r},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := tt.value.Validate(); err != nil {
				t.Fatal(err)
			}
			raw := encodeParams(t, tt.value)
			got, err := ParseParams(raw)
			if err != nil || !bytes.Equal(encodeParams(t, got), raw) {
				t.Fatalf("合法参数往返不一致，错误 %v", err)
			}
		})
	}
}

func TestInvalidPackage(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		change func(*Params)
	}{
		{"module-limit", func(p *Params) { p.Module = strings.Repeat("a", 65) }},
		{"module-newline", func(p *Params) { p.Module += "\n" }},
		{"module-invalid", func(p *Params) { p.Module = "module/a" }},
		{"empty-version", func(p *Params) { p.Version = "" }},
		{"version-build", func(p *Params) { p.Version = "1.2+build+" }},
		{"version-token", func(p *Params) { p.Version = "1..2" }},
		{"version-limit", func(p *Params) { p.Version = strings.Repeat("a", 65) }},
		{"base-same", func(p *Params) { p.BaseVersion = p.Version }},
		{"base-missing", func(p *Params) { p.BaseVersion = "" }},
		{"base-nonascii", func(p *Params) { p.BaseVersion = "版本1" }},
		{"base-control", func(p *Params) { p.BaseVersion = "1\r\n2" }},
		{"base-space", func(p *Params) { p.BaseVersion = "1 2" }},
		{"base-limit", func(p *Params) { p.BaseVersion = strings.Repeat("X", 65) }},
		{"full-with-base", func(p *Params) { p.IsDiff = false }},
		{"size-zero", func(p *Params) { p.Size = 0 }},
		{"size-negative", func(p *Params) { p.Size = -1 }},
		{"size-limit", func(p *Params) { p.Size = 1<<30 + 1 }},
		{"sign-method", func(p *Params) { p.SignMethod = "sha256" }},
		{"sign-uppercase", func(p *Params) { p.Sign = strings.ToUpper(p.Sign) }},
		{"sign-not-hex", func(p *Params) { p.Sign = strings.Repeat("z", 64) }},
		{"sign-length", func(p *Params) { p.Sign = md5Hex }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := diffParams()
			tt.change(&p)
			if err := p.Validate(); !errors.Is(err, ErrInvalidParams) {
				t.Fatalf("校验参数得到 %v", err)
			}
			if b, err := p.SigningInput(productKey); !errors.Is(err, ErrInvalidParams) || b != nil {
				t.Fatalf("不应生成签名输入 %q，错误 %v", b, err)
			}
		})
	}
}

func TestInvalidDownload(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		params Params
		change func(*Params)
	}{
		{"job", fullParams(), func(p *Params) { p.JobID = "job" }},
		{"nil-uuid", fullParams(), func(p *Params) { p.JobID = "00000000-0000-0000-0000-000000000000" }},
		{"expiry", mqttParams(), func(p *Params) { p.URLExpireAt = 0 }},
		{"no-protocol", fullParams(), func(p *Params) { p.DownloadProtocol = "" }},
		{"http", fullParams(), func(p *Params) { p.URL = "http://example.com/fw" }},
		{"empty-host", fullParams(), func(p *Params) { p.URL = "https:///fw" }},
		{"credentials", fullParams(), func(p *Params) { p.URL = "https://user@example.com/fw" }},
		{"fragment", fullParams(), func(p *Params) { p.URL += "#fragment" }},
		{"url-limit", fullParams(), func(p *Params) { p.URL += strings.Repeat("a", alink.MaxPayloadBytes) }},
		{"https-with-block", fullParams(), func(p *Params) { p.BlockSize = 256 }},
		{"https-with-file", fullParams(), func(p *Params) { p.FileID = "fw-file" }},
		{"mqtt-with-url", mqttParams(), func(p *Params) { p.URL = fullParams().URL }},
		{"mqtt-limit", mqttParams(), func(p *Params) { p.Size = 16<<20 + 1 }},
		{"block-small", mqttParams(), func(p *Params) { p.BlockSize = 255 }},
		{"block-large", mqttParams(), func(p *Params) { p.BlockSize = 131073 }},
		{"file-limit", mqttParams(), func(p *Params) { p.FileID = "fw-" + strings.Repeat("a", 62) }},
		{"file-empty", mqttParams(), func(p *Params) { p.FileID = "fw-" }},
		{"file-prefix", mqttParams(), func(p *Params) { p.FileID = "cfg-file" }},
		{"file-charset", mqttParams(), func(p *Params) { p.FileID = "fw-/a" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := tt.params
			tt.change(&p)
			if err := p.Validate(); !errors.Is(err, ErrInvalidParams) {
				t.Fatalf("下载参数校验得到 %v", err)
			}
		})
	}
}

func TestExtData(t *testing.T) {
	t.Parallel()
	depth := func(n int) string { return `{"k":` + strings.Repeat("[", n) + strings.Repeat("]", n) + "}" }
	for _, tt := range []struct {
		name, raw string
		want      error
	}{
		{"nested", `{"k":{"v":"[{}]","n":1234567890123456789}}`, nil},
		{"empty-object", "{}", nil},
		{"depth", depth(13), nil},
		{"over-depth", depth(14), ErrInvalidParams},
		{"over-size", `{"x":"` + strings.Repeat("a", 4096-7) + `"}`, ErrInvalidParams},
		{"null", "null", ErrInvalidParams},
		{"array", "[]", ErrInvalidParams},
		{"duplicate", `{"key":0,"key":1}`, ErrInvalidParams},
		{"malformed", `{"a"}`, ErrInvalidParams},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := fullParams()
			p.ExtData = jsontext.Value(tt.raw)
			if err := p.Validate(); !errors.Is(err, tt.want) {
				t.Fatalf("附加信息校验得到 %v，期望 %v", err, tt.want)
			}
		})
	}
}

func TestParseParams(t *testing.T) {
	t.Parallel()
	raw := string(encodeParams(t, fullParams()))
	edit := func(from, to string) string { return strings.Replace(raw, from, to, 1) }
	for _, tt := range []struct {
		name, raw string
		want      error
	}{
		{"default-module", edit(`"module":"default",`, ""), nil},
		{"unknown", edit(`"extData":{}`, `"future":true`), nil},
		{"no-isDiff", edit(`"isDiff":false,`, ""), ErrInvalidParams},
		{"null-isDiff", edit(`"isDiff":false`, `"isDiff":null`), ErrInvalidParams},
		{"empty-module", edit(`"module":"default"`, `"module":""`), ErrInvalidParams},
		{"wrong-case", edit(`"jobId"`, `"jobID"`), ErrInvalidParams},
		{"wrong-type", edit(`"size":30`, `"size":"30"`), ErrInvalidParams},
		{"duplicate", edit(`"size":30`, `"size":30,"size":30`), ErrInvalidParams},
		{"empty-object", "{}", ErrInvalidParams},
		{"trailing", raw + "{}", ErrInvalidParams},
		{"oversize", raw + strings.Repeat(" ", alink.MaxPayloadBytes), ErrInvalidParams},
		{"malformed", "{", ErrInvalidParams},
		{"invalid", edit(`"size":30`, `"size":-1`), ErrInvalidParams},
		{"signature-absent", edit(`"platformSign":"`+fullSignature+`",`, ""), ErrInvalidSignature},
		{"full-empty-base", edit(`"extData":{}`, `"baseVersion":""`), ErrInvalidParams},
		{"full-null-base", edit(`"extData":{}`, `"baseVersion":null`), ErrInvalidParams},
		{"https-zero-block", edit(`"extData":{}`, `"blockSize":0`), ErrInvalidParams},
		{"https-null-file", edit(`"extData":{}`, `"fileId":null`), ErrInvalidParams},
		{"ext-zero-values", edit(`"extData":{}`, `"extData":{"blank":"","enabled":false,"k":0,"v":null}`), nil},
		{"md5-blank-signature", strings.Replace(string(encodeParams(t, md5Params())), `"extData":{}`, `"platformSign":""`, 1), ErrInvalidParams},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p, err := ParseParams([]byte(tt.raw))
			if !errors.Is(err, tt.want) || err == nil && p.Module != DefaultModule {
				t.Fatalf("解析通知参数得到模块 %q，错误 %v，期望 %v", p.Module, err, tt.want)
			}
		})
	}
}

func TestParamsRedaction(t *testing.T) {
	t.Parallel()
	for _, p := range []Params{mqttParams(), fullParams()} {
		p.ExtData = jsontext.Value(`{"secret":1}`)
		for _, data := range []string{p.FileID, p.URL, "secret", p.PlatformSign} {
			if data != "" && strings.Contains(fmt.Sprintf("%v %+v %#v", p, p, p), data) {
				t.Fatal("格式化参数时出现了下载凭据或用户内容")
			}
		}
	}
}

// TestUpgradeRetry 保证任务与下载凭据可更换，未知身份和 extData 不能替换设备自己的 productKey。
func TestUpgradeRetry(t *testing.T) {
	t.Parallel()
	const ext = `{"n":9007199254740993, "version":"\u0031","productKey":"other123"}`
	changed := mqttParams()
	changed.JobID = "0190f3f3-0000-7a00-8000-000000000002"
	raw := strings.Replace(string(encodeParams(t, changed)), `"extData":{}`, `"extData":`+ext+`,"productKey":"other123"`, 1)
	p, err := ParseParams([]byte(raw))
	if err != nil || string(p.ExtData) != ext {
		t.Fatalf("附加数据未按原文保留，错误 %v", err)
	}
	sum := sha256.Sum256([]byte(firmware))
	keys := publicKeys(t)
	if err := p.Verify(productKey, 30, sum, keys); err != nil {
		t.Fatalf("同一固件更换任务和下载方式后验签失败，错误 %v", err)
	}
	if err := p.Verify("other123", 30, sum, keys); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("跨产品验签得到 %v", err)
	}
}
