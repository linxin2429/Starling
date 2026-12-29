package devicesign

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/linxin2429/Starling/protocol/identity"
)

// 设备协议 §2.5 TV-3，仅供测试使用。
const (
	subID     = "k9SubProd01.sensor-0042"
	subSecret = "DocsOnlyDeviceSecretNotReal00003"
	subSig    = "07e2d4fb23ead571743a90965362f84a08d716f7c78f87f9ed779bd61a08adc6"
	subObject = `{"productKey":"k9SubProd01","deviceName":"sensor-0042","clientId":"` + subID +
		`","v":"1","et":1893456000,"m":"hmacsha256","s":"` + subSig + `"}`
)

func TestParseSubDeviceTV3(t *testing.T) {
	t.Parallel()
	pw, err := Parse(NewPassword(subID, subID, tvET, []byte(subSecret)))
	if err != nil {
		t.Fatal(err)
	}
	for _, sig := range []string{subSig, strings.ToUpper(subSig)} {
		data := strings.Replace(subObject, subSig, sig, 1)
		d, err := ParseSubDevice([]byte(data))
		if err != nil || d.Password != pw || identity.ClientID(d.ProductKey, d.DeviceName) != subID {
			t.Fatalf("签名对象与 TV-3 不符，err=%v", err)
		}
		if !Verify(d.Password, subID, subID, []byte(subSecret)) || Verify(d.Password, subID, tvClientID, []byte(subSecret)) {
			t.Fatal("子设备验签与协议向量不符")
		}
		out, err := json.Marshal(d)
		if err != nil || string(out) != `{"productKey":"k9SubProd01","deviceName":"sensor-0042"}` ||
			strings.Contains(fmt.Sprintf("%v %#v", d, d), subSig) {
			t.Fatal("应答或格式化输出包含凭据")
		}
	}
}

func TestParseSubDeviceRejectsMalformedFields(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		from, to string
		want     error
	}{
		{subID, "k9SubProd01.sensor-0043", ErrMalformed},
		{subID, "k9SubProd01.sensor.bad", ErrMalformed},
		{"k9SubProd01", "short", ErrMalformed},
		{"sensor-0042", "sensor/0042", ErrMalformed},
		{"clientId", "clientID", ErrMalformed},
		{`"v":"1"`, `"v":"2"`, ErrUnsupported},
		{`"v":"1"`, `"v":1`, ErrMalformed},
		{"hmacsha256", "md5", ErrUnsupported},
		{subSig, "%30" + subSig[1:], ErrMalformed},
		{subSig, "z" + subSig[1:], ErrMalformed},
		{"1893456000", "-1", ErrMalformed},
		{"1893456000", "0", ErrMalformed},
		{"1893456000", "1.0", ErrMalformed},
		{"1893456000", "1e9", ErrMalformed},
		{"1893456000", "1000000000000000000", ErrMalformed},
		{"1893456000", `"1893456000"`, ErrMalformed},
		{"1893456000", "null", ErrMalformed},
		{`"et":1893456000,`, "", ErrMalformed},
		{"}", `,"et":123}`, ErrMalformed},
		{"}", `}{}`, ErrMalformed},
	} {
		d, err := ParseSubDevice([]byte(strings.ReplaceAll(subObject, tc.from, tc.to)))
		if !errors.Is(err, tc.want) || d != (SubDevice{}) {
			t.Errorf("替换为 %q 后应拒绝并清空结果，err=%v", tc.to, err)
		}
	}
}

func FuzzParseSubDevice(f *testing.F) {
	for _, raw := range []string{subObject, "null", "{}", strings.ReplaceAll(subObject, subID, tvClientID)} {
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		d, err := ParseSubDevice([]byte(raw))
		if err != nil {
			if d != (SubDevice{}) || !errors.Is(err, ErrMalformed) && !errors.Is(err, ErrUnsupported) {
				t.Fatal("异常输入未清空结果或返回了未经脱敏的错误")
			}
			return
		}
		p := d.Password
		if identity.ValidateProductKey(d.ProductKey) != nil || identity.ValidateDeviceName(d.DeviceName) != nil ||
			p.Register || p.Nonce != "" || p.ExpireTime <= 0 || p.ExpireTime >= 1e18 {
			t.Fatal("通过校验的子设备签名对象不合法")
		}
	})
}
