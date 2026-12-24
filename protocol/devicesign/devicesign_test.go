package devicesign

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// 设备协议 §2.5 的测试向量。密钥只用于文档，不对应任何真实设备。
const (
	tvClientID = "a1B2c3D4e5F.dev-0001"
	tvSecret   = "DocsOnlyDeviceSecretNotReal00001"
	tvET       = 1893456000
	tvSig      = "4f8128cec62cfcc67da5c1053b763d83776d3520bb30c08744b5c861a8747275"
	tvPassword = "v=1&et=1893456000&m=hmacsha256&s=" + tvSig

	tvProductSecret = "DocsOnlyProductSecretNotReal0001"
	tvNonce         = "Qm9vdHN0cmFw0001"
	tvRegisterSig   = "a207cd285e37f2ef8b90f2a3d5dcf94dae0c28fc4099aa451ff0ca0fa284eb51"
	tvRegister      = "v=1&a=register&et=1893456000&n=" + tvNonce + "&m=hmacsha256&s=" + tvRegisterSig
)

func TestSignVectors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, id, secret string
		et               int64
		want             string
	}{
		{name: "TV-1", id: tvClientID, secret: tvSecret, et: tvET, want: tvSig},
		{
			name: "TV-2", id: "a1B2c3D4e5F.meter_07@floor:3", secret: "DocsOnlyDeviceSecretNotReal00002", et: 1767225600,
			want: "6c93b8637de8e052f8ddc97fa7cf930077cd42f225e11fd06e23dbff84e319cb",
		},
		{
			name: "TV-3", id: "k9SubProd01.sensor-0042", secret: "DocsOnlyDeviceSecretNotReal00003", et: tvET,
			want: "07e2d4fb23ead571743a90965362f84a08d716f7c78f87f9ed779bd61a08adc6",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := Sign(tt.id, tt.id, tt.et, []byte(tt.secret)); got != tt.want {
				t.Fatalf("Sign = %s，期望 %s", got, tt.want)
			}
			p, err := Parse(NewPassword(tt.id, tt.id, tt.et, []byte(tt.secret)))
			if err != nil || p.ExpireTime != tt.et || p.Register || !Verify(p, tt.id, tt.id, []byte(tt.secret)) {
				t.Fatalf("生成的口令未通过校验：%v，%v", p, err)
			}
		})
	}
	if got := NewPassword(tvClientID, tvClientID, tvET, []byte(tvSecret)); got != tvPassword {
		t.Fatalf("NewPassword = %s，期望与协议示例逐字节相同", got)
	}
}

func TestRegisterVector(t *testing.T) {
	t.Parallel()
	const pk, dn = "a1B2c3D4e5F", "dev-0002"
	if got := SignRegister(pk, dn, tvET, tvNonce, []byte(tvProductSecret)); got != tvRegisterSig {
		t.Fatalf("SignRegister = %s，期望 TV-4 %s", got, tvRegisterSig)
	}
	pw, err := NewRegisterPassword(pk, dn, tvET, tvNonce, []byte(tvProductSecret))
	if err != nil || pw != tvRegister {
		t.Fatalf("NewRegisterPassword = %s，%v，期望与协议示例逐字节相同", pw, err)
	}
	p, err := Parse(pw)
	if err != nil || !p.Register || p.Nonce != tvNonce || p.ExpireTime != tvET {
		t.Fatalf("Parse = %v，%v", p, err)
	}
	if !VerifyRegister(p, pk, dn, []byte(tvProductSecret)) {
		t.Fatal("注册签名未通过")
	}
	if VerifyRegister(p, pk, "dev-0003", []byte(tvProductSecret)) || VerifyRegister(p, pk, dn, nil) {
		t.Fatal("其他设备或空密钥通过了注册校验")
	}
	if Verify(p, pk+"."+dn, pk+"."+dn, []byte(tvProductSecret)) {
		t.Fatal("注册口令不得用于一机一密")
	}
	if _, err = NewRegisterPassword(pk, dn, tvET, "short", nil); !errors.Is(err, ErrInvalidNonce) {
		t.Fatalf("过短的 n：%v", err)
	}
}

func TestDerivePSKVector(t *testing.T) {
	t.Parallel()
	const want = "b8f881e0aa27e169ddc5be68f5610541f12de3886404d0e3c6569679c9f359c0"
	if got := hex.EncodeToString(DerivePSK(tvClientID, []byte(tvSecret))); got != want {
		t.Fatalf("DerivePSK = %s，期望 TV-5 %s", got, want)
	}
}

func TestParse(t *testing.T) {
	t.Parallel()
	const rest = "&m=hmacsha256&s=" + tvSig
	tests := []struct {
		name, in string
		want     error
	}{
		{name: "协议示例", in: tvPassword},
		{name: "键的顺序不限", in: "s=" + tvSig + "&m=hmacsha256&et=1893456000&v=1"},
		{name: "忽略未知键", in: tvPassword + "&x=1&x=2"},
		{name: "签名大写", in: "v=1&et=1893456000&m=hmacsha256&s=" + strings.ToUpper(tvSig)},
		{name: "百分号编码", in: "v=%31&et=1893456000" + rest},
		{name: "空口令", in: "", want: ErrMalformed},
		{name: "超长", in: tvPassword + "&x=" + strings.Repeat("a", MaxPasswordBytes), want: ErrMalformed},
		{name: "非法的百分号编码", in: tvPassword + "&x=%zz", want: ErrMalformed},
		{name: "分号分隔", in: strings.ReplaceAll(tvPassword, "&", ";"), want: ErrMalformed},
		{name: "缺少 v", in: "et=1893456000" + rest, want: ErrMalformed},
		{name: "缺少 et", in: "v=1" + rest, want: ErrMalformed},
		{name: "缺少 m", in: "v=1&et=1893456000&s=" + tvSig, want: ErrMalformed},
		{name: "缺少 s", in: "v=1&et=1893456000&m=hmacsha256", want: ErrMalformed},
		{name: "重复的 et", in: tvPassword + "&et=1893456001", want: ErrMalformed},
		{name: "重复的 s", in: tvPassword + "&s=" + tvSig, want: ErrMalformed},
		{name: "et 带正号", in: "v=1&et=%2B1893456000" + rest, want: ErrMalformed},
		{name: "et 为负数", in: "v=1&et=-1" + rest, want: ErrMalformed},
		{name: "et 带空白", in: "v=1&et=1893456000+" + rest, want: ErrMalformed},
		{name: "et 超长", in: "v=1&et=" + strings.Repeat("9", maxETDigits+1) + rest, want: ErrMalformed},
		{name: "s 长度不足", in: "v=1&et=1893456000&m=hmacsha256&s=" + tvSig[:62], want: ErrMalformed},
		{name: "s 非十六进制", in: "v=1&et=1893456000&m=hmacsha256&s=" + strings.Repeat("g", 64), want: ErrMalformed},
		{name: "不支持的版本", in: "v=2&et=1893456000" + rest, want: ErrUnsupported},
		{name: "不支持的算法", in: "v=1&et=1893456000&m=hmacsha1&s=" + tvSig, want: ErrUnsupported},
		{name: "未知的动作", in: tvPassword + "&a=login", want: ErrUnsupported},
		{name: "空的动作", in: tvPassword + "&a=", want: ErrUnsupported},
		{name: "注册口令", in: tvRegister},
		{name: "注册口令缺少 n", in: tvPassword + "&a=register", want: ErrMalformed},
		{name: "注册口令的 n 含非法字符", in: tvPassword + "&a=register&n=abc.defgh", want: ErrMalformed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if _, err := Parse(tt.in); !errors.Is(err, tt.want) || (tt.want == nil && err != nil) {
				t.Fatalf("Parse 错误 = %v，期望 %v", err, tt.want)
			}
		})
	}
}

func TestVerifyRejects(t *testing.T) {
	t.Parallel()
	p, err := Parse(tvPassword)
	if err != nil {
		t.Fatal(err)
	}
	other, err := Parse("v=1&et=1893456001&m=hmacsha256&s=" + tvSig)
	if err != nil {
		t.Fatal(err)
	}
	padded, err := Parse("v=1&et=01893456000&m=hmacsha256&s=" + tvSig)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name         string
		p            Password
		id, username string
		secret       string
		want         bool
	}{
		{name: "正确", p: p, id: tvClientID, username: tvClientID, secret: tvSecret, want: true},
		{name: "ClientId 不同", p: p, id: "a1B2c3D4e5F.dev-0002", username: tvClientID, secret: tvSecret},
		{name: "Username 不同", p: p, id: tvClientID, username: "a1B2c3D4e5F.dev-0002", secret: tvSecret},
		{name: "密钥不同", p: p, id: tvClientID, username: tvClientID, secret: tvSecret + "x"},
		{name: "密钥为空", p: p, id: tvClientID, username: tvClientID},
		{name: "et 被改", p: other, id: tvClientID, username: tvClientID, secret: tvSecret},
		{name: "et 的写法与签名时不同", p: padded, id: tvClientID, username: tvClientID, secret: tvSecret},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := Verify(tt.p, tt.id, tt.username, []byte(tt.secret)); got != tt.want {
				t.Fatalf("Verify = %v，期望 %v", got, tt.want)
			}
		})
	}

	// 空密钥算出的签名也不能通过空密钥的校验
	empty, err := Parse(NewPassword(tvClientID, tvClientID, tvET, nil))
	if err != nil {
		t.Fatal(err)
	}
	if Verify(empty, tvClientID, tvClientID, nil) || VerifyRegister(p, "a1B2c3D4e5F", "dev-0001", []byte(tvSecret)) {
		t.Fatal("空密钥或一机一密口令用于注册时必须拒绝")
	}
}

func TestCheckExpiry(t *testing.T) {
	t.Parallel()
	now := time.Unix(tvET, 999_000_000)
	const day = 24 * 3600
	tests := []struct {
		name string
		et   int64
		ttl  time.Duration
		want error
	}{
		{name: "下界之外", et: tvET - 300, ttl: DefaultMaxTTL, want: ErrExpired},
		{name: "下界之内", et: tvET - 299, ttl: DefaultMaxTTL},
		{name: "上界", et: tvET + 30*day, ttl: DefaultMaxTTL},
		{name: "超过上界", et: tvET + 30*day + 1, ttl: DefaultMaxTTL, want: ErrExpiryTooFar},
		{name: "最大可配置有效期", et: tvET + 3650*day, ttl: MaxMaxTTL},
		{name: "注册上界", et: tvET + 600, ttl: RegisterMaxTTL},
		{name: "超过注册上界", et: tvET + 601, ttl: RegisterMaxTTL, want: ErrExpiryTooFar},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := CheckExpiry(tt.et, now, tt.ttl); !errors.Is(err, tt.want) || (tt.want == nil && err != nil) {
				t.Fatalf("CheckExpiry = %v，期望 %v", err, tt.want)
			}
		})
	}
}

func TestPasswordRedacted(t *testing.T) {
	t.Parallel()
	p, err := Parse(tvPassword)
	if err != nil {
		t.Fatal(err)
	}
	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		out := fmt.Sprintf(format, p)
		if strings.Contains(out, tvSig[:8]) || strings.Contains(out, "79, 129") || !strings.Contains(out, "1893456000") {
			t.Fatalf("%s 的输出不符合要求：%s", format, out)
		}
	}
}
