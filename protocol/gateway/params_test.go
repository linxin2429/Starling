package gateway

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/protocol/identity"
	"github.com/linxin2429/Starling/protocol/topic"
)

const (
	device       = `{"productKey":"k9SubProd01","deviceName":"sensor-0042"}`
	signedDevice = `{"productKey":"k9SubProd01","deviceName":"sensor-0042","clientId":"k9SubProd01.sensor-0042",` +
		`"v":"1","et":1893456000,"m":"hmacsha256","s":"07e2d4fb23ead571743a90965362f84a08d716f7c78f87f9ed779bd61a08adc6"}`
)

type example struct {
	kind   topic.Kind
	params string
	signed bool
}

func examples() []example {
	return []example{
		{topic.KindTopoAdd, "[" + signedDevice + "]", true},
		{topic.KindTopoDelete, "[" + device + "]", false},
		{topic.KindTopoGet, "{}", false},
		{topic.KindSubRegister, "[" + device + "]", false},
		{topic.KindCombineLogin, signedDevice, true},
		{topic.KindCombineLogout, device, false},
		{topic.KindCombineBatchLogin, `{"deviceList":[` + signedDevice + `]}`, true},
		{topic.KindCombineBatchLogout, `{"deviceList":[` + device + `]}`, false},
	}
}

func TestParseParams(t *testing.T) {
	t.Parallel()
	for _, ex := range examples() {
		list, err := ParseParams(ex.kind, []byte(ex.params))
		if err != nil {
			t.Fatalf("%v: %v", ex.kind, err)
		}
		if ex.kind == topic.KindTopoGet {
			if len(list) != 0 {
				t.Fatal("拓扑查询不应返回子设备")
			}
			continue
		}
		if len(list) != 1 || list[0].ProductKey != "k9SubProd01" || list[0].DeviceName != "sensor-0042" ||
			ex.signed != (list[0].Password.ExpireTime > 0) {
			t.Errorf("%v: 子设备身份或签名不符", ex.kind)
		}
	}
	items := make([]string, MaxDevices)
	for i := range items {
		items[i] = strings.Replace(device, "0042", fmt.Sprintf("%04d", i), 1)
	}
	list, err := ParseParams(topic.KindSubRegister, []byte("["+strings.Join(items, ",")+"]"))
	if err != nil || len(list) != len(items) || list[0].DeviceName != "sensor-0000" || list[49].DeviceName != "sensor-0049" {
		t.Fatal("满批注册须保留原顺序")
	}
}

func TestInvalidParams(t *testing.T) {
	t.Parallel()
	for i, tc := range []struct {
		kind topic.Kind
		data string
		want alink.Code
	}{
		{topic.KindTopoGet, "[]", alink.CodeInvalidParams},
		{topic.KindTopoGet, "{", alink.CodeInvalidParams},
		{topic.KindTopoChange, "{}", alink.CodeInvalidParams},
		{topic.KindTopoAdd, "[" + device + "]", alink.CodeInvalidParams},
		{topic.KindTopoAdd, "[]", alink.CodeInvalidParams},
		{topic.KindTopoAdd, "[" + signedDevice + "," + signedDevice + "]", alink.CodeInvalidParams},
		{topic.KindTopoDelete, "[{}]", alink.CodeInvalidParams},
		{topic.KindTopoDelete, "[" + device + "]{}", alink.CodeInvalidParams},
		{topic.KindSubRegister, "[", alink.CodeInvalidParams},
		{topic.KindSubRegister, "[" + device + "," + device + "]", alink.CodeInvalidParams},
		{topic.KindSubRegister, "[" + strings.Repeat(device+",", MaxDevices) + device + "]", alink.CodeTooLarge},
		{topic.KindCombineLogin, device, alink.CodeInvalidParams},
		{topic.KindCombineLogout, "null", alink.CodeInvalidParams},
		{topic.KindCombineBatchLogin, `{"deviceList":[]}`, alink.CodeInvalidParams},
		{topic.KindCombineBatchLogin, `{"deviceList":[],"deviceList":[]}`, alink.CodeInvalidParams},
		{topic.KindCombineBatchLogout, `{}`, alink.CodeInvalidParams},
		{topic.KindCombineLogin, strings.Repeat(" ", MaxCombineBytes) + signedDevice, alink.CodeTooLarge},
		{topic.KindTopoGet, strings.Repeat(" ", alink.MaxPayloadBytes) + "{}", alink.CodeTooLarge},
	} {
		list, err := ParseParams(tc.kind, []byte(tc.data))
		aerr, ok := errors.AsType[*alink.Error](err)
		if !ok || aerr.Code != tc.want || list != nil {
			t.Errorf("用例 %d: 期望 %d 且无部分结果，err=%v", i, tc.want, err)
		}
	}
}

func FuzzGatewayRequest(f *testing.F) {
	cases := examples()
	for i, tc := range cases {
		f.Add(i, `{"id":"t-901","version":"1.0","params":`+tc.params+`}`)
	}
	f.Fuzz(func(t *testing.T, index int, payload string) {
		if index < 0 || index >= len(cases) {
			return
		}
		tc := cases[index]
		req, err := alink.ParseRequest([]byte(payload))
		if err != nil {
			return
		}
		members, err := ParseParams(tc.kind, req.Params)
		if err != nil {
			if members != nil {
				t.Fatal("失败时泄漏了部分结果")
			}
			return
		}
		if len(members) > MaxDevices || (len(members) == 0) != (tc.kind == topic.KindTopoGet) {
			t.Fatal("子设备数量异常")
		}
		seen := make(map[string]bool)
		for _, m := range members {
			id := identity.ClientID(m.ProductKey, m.DeviceName)
			if _, _, err := identity.ParseClientID(id); err != nil || seen[id] || tc.signed != (m.Password != (devicesign.Password{})) {
				t.Fatal("子设备重复、身份不合法或签名状态异常")
			}
			seen[id] = true
		}
	})
}
