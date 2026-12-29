package ota

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/linxin2429/Starling/protocol/alink"
)

// 向量来自设备协议 §8.2 和 OTA 设计 §5.3。只需要公开的验签数据。
const (
	productKey    = "a1B2c3D4e5F"
	firmware      = "starling firmware test vector\n"
	publicHex     = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
	digestHex     = "adaa5f412a639e2a11941b367dc86812ca82b5e60d5a0ac3cfa7561fd6d35d34"
	md5Hex        = "147eec4c9dbd707e5661d252b5020905"
	fullSignature = "Vzn5JseMdoEnlBwo469TUS1+v6rJR30tZt8KhKekKfFRX8GfzAUwZ2odkdr7SIxNGZwuRlrAftv7ekp5p6qGDQ=="
	diffSignature = "WVzr24gXfZoB++7ls7Q5mjwj2imYIhGtyNrmGEURvgx+Mcblm+rh1ZRp7pJWobHJZMODSduQpRaBeTMfSurNAw=="
)

func fullParams() Params {
	return Params{
		JobID:  "0190f3f3-0000-7a00-8000-000000000001",
		Module: "default", Version: "1.3.0", Size: 30,
		SignMethod: SignSHA256, Sign: digestHex,
		PlatformSign: fullSignature, PlatformSignKeyID: "ota202601",
		DownloadProtocol: DownloadHTTPS, URL: "https://cdn.example.com/presigned-firmware-url",
		URLExpireAt: 1731132000000, ExtData: []byte("{}"),
	}
}

func diffParams() Params {
	p := fullParams()
	p.IsDiff, p.BaseVersion, p.PlatformSign = true, "1.2.0", diffSignature
	return p
}

func publicKeys(t testing.TB) map[string]ed25519.PublicKey {
	t.Helper()
	key, err := hex.DecodeString(publicHex)
	if err != nil {
		t.Fatal(err)
	}
	return map[string]ed25519.PublicKey{"ota202601": key}
}

func TestSignatureVectors(t *testing.T) {
	t.Parallel()
	digest := sha256.Sum256([]byte(firmware))
	if hex.EncodeToString(digest[:]) != digestHex || len(firmware) != 30 {
		t.Fatal("协议向量的内容与摘要或大小不符")
	}
	for _, tt := range []struct {
		name            string
		params          Params
		base, otherSign string
		length          int
	}{
		{"full", fullParams(), "", diffSignature, 110},
		{"diff", diffParams(), "1.2.0", fullSignature, 115},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := tt.params
			if err := p.Validate(); err != nil {
				t.Fatal(err)
			}
			want := "starling-ota-v1\na1B2c3D4e5F\ndefault\n1.3.0\n" + tt.base + "\n30\n" + digestHex
			input, err := p.SigningInput(productKey)
			if err != nil || len(input) != tt.length || string(input) != want {
				t.Fatalf("签名输入为 %q（%d 字节），期望 %q（%d 字节），错误 %v", input, len(input), want, tt.length, err)
			}
			keys := publicKeys(t)
			if err := p.Verify(productKey, 30, digest, keys); err != nil {
				t.Fatal(err)
			}
			p.Module = ""
			if err := p.Verify(productKey, 30, digest, keys); err != nil {
				t.Fatalf("省略模块须按 default 验签，得到 %v", err)
			}
			p.PlatformSign = tt.otherSign
			if err := p.Verify(productKey, 30, digest, keys); !errors.Is(err, ErrInvalidSignature) {
				t.Fatalf("整包与差分包签名不能通用，得到 %v", err)
			}
		})
	}
}

// TestSignatureBindsEveryLine 覆盖版本序相同但原文不同的情况以及已重新计算大小或摘要的通知。
func TestSignatureBindsEveryLine(t *testing.T) {
	t.Parallel()
	keys := publicKeys(t)
	p := diffParams()
	input, err := p.SigningInput(productKey)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := base64.StdEncoding.DecodeString(p.PlatformSign)
	if err != nil {
		t.Fatal(err)
	}
	for i, name := range []string{"prefix", "product", "module", "version", "base", "size", "digest"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			lines := strings.Split(string(input), "\n")
			lines[i] = "x" + lines[i]
			if ed25519.Verify(keys[p.PlatformSignKeyID], []byte(strings.Join(lines, "\n")), sig) {
				t.Fatalf("修改第 %d 行后仍通过验签", i+1)
			}
		})
	}
	for _, tt := range []struct {
		name   string
		change func(*Params)
	}{
		{"module-case", func(p *Params) { p.Module = "Default" }},
		{"target-build", func(p *Params) { p.Version += "+b2" }},
		{"base-precision", func(p *Params) { p.BaseVersion = "1.2" }},
		{"length", func(p *Params) { p.Size++ }},
		{"hash", func(p *Params) { p.Sign = strings.Repeat("a", 64) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			changed := diffParams()
			tt.change(&changed)
			sum, err := hex.DecodeString(changed.Sign)
			if err != nil {
				t.Fatal(err)
			}
			if err := changed.Verify(productKey, changed.Size, [sha256.Size]byte(sum), keys); !errors.Is(err, ErrInvalidSignature) {
				t.Fatalf("修改升级包标识后得到 %v", err)
			}
		})
	}
}

func TestVerify(t *testing.T) {
	t.Parallel()
	sum := sha256.Sum256([]byte(firmware))
	keys := publicKeys(t)
	for _, tt := range []struct {
		name, pk string
		size     int64
		digest   [sha256.Size]byte
		keys     map[string]ed25519.PublicKey
		want     error
	}{
		{"different-product", "a1B2c3D4e50", 30, sum, keys, ErrInvalidSignature},
		{"invalid-product", "ab\ncd123", 30, sum, keys, ErrInvalidParams},
		{"invalid-key", productKey, 30, sum, map[string]ed25519.PublicKey{"ota202601": {1}}, ErrUnknownKey},
		{"unknown-key", productKey, 30, sum, nil, ErrUnknownKey},
		{"wrong-kid", productKey, 30, sum, map[string]ed25519.PublicKey{"next": keys["ota202601"]}, ErrUnknownKey},
		{"wrong-size", productKey, 29, sum, keys, ErrContentMismatch},
		{"wrong-content", productKey, 30, sha256.Sum256([]byte(firmware + "!")), keys, ErrContentMismatch},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := fullParams().Verify(tt.pk, tt.size, tt.digest, tt.keys); !errors.Is(err, tt.want) {
				t.Fatalf("验签错误为 %v，期望 %v", err, tt.want)
			}
		})
	}
}

func TestRejectMalformedSignature(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, kid, sig string
	}{
		{"missing-kid", "", fullSignature},
		{"invalid-kid", "OTA1", fullSignature},
		{"long-kid", strings.Repeat("a", MaxKeyIDBytes+1), fullSignature},
		{"missing-signature", "ota202601", ""},
		{"raw-base64", "ota202601", strings.TrimRight(fullSignature, "=")},
		{"url-base64", "ota202601", strings.ReplaceAll(fullSignature, "+", "-")},
		{"non-canonical-bits", "ota202601", strings.TrimSuffix(fullSignature, "Q==") + "R=="},
		{"line-break", "ota202601", fullSignature[:4] + "\n" + fullSignature[4:]},
		{"oversize", "ota202601", strings.Repeat("A", 88)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := fullParams()
			p.PlatformSignKeyID, p.PlatformSign = tt.kid, tt.sig
			if err := p.Validate(); !errors.Is(err, ErrInvalidSignature) {
				t.Fatalf("签名格式校验得到 %v", err)
			}
			if err := p.Verify(productKey, 30, sha256.Sum256([]byte(firmware)), publicKeys(t)); !errors.Is(err, ErrInvalidSignature) {
				t.Fatalf("验签得到 %v", err)
			}
		})
	}
}

func TestProtocolVectors(t *testing.T) {
	t.Parallel()
	doc, err := os.ReadFile("../../docs/protocol/device-protocol-v1.md")
	if err != nil {
		t.Fatal(err)
	}
	_, after, _ := strings.Cut(string(doc), "### 8.2 升级通知")
	section, _, ok := strings.Cut(after, "### 8.3 进度上报")
	if !ok {
		t.Fatal("未找到协议 §8.2")
	}
	_, jsonBlock, _ := strings.Cut(section, "```json\n")
	payload, _, _ := strings.Cut(jsonBlock, "\n```")
	req, err := alink.ParseRequest([]byte(payload))
	if err != nil || req.Method != "ota.device.upgrade" {
		t.Fatalf("协议示例不是有效的升级通知，错误 %v", err)
	}
	p, err := ParseParams(req.Params)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Verify(productKey, 30, sha256.Sum256([]byte(firmware)), publicKeys(t)); err != nil {
		t.Fatalf("协议示例验签失败，错误 %v", err)
	}
	_, table, _ := strings.Cut(section, "校验向量")
	for _, text := range []string{
		publicHex, productKey, "`default` / `1.3.0`", "`baseVersion` | 空 | `1.2.0`",
		strings.TrimSuffix(firmware, "\n"), "`0x0A`，共 30 字节", digestHex,
		"110 字节 | 115 字节", "`" + fullSignature + "` | `" + diffSignature + "`",
	} {
		if !strings.Contains(table, text) {
			t.Errorf("协议 §8.2 测试向量未包含 %q", text)
		}
	}
}
