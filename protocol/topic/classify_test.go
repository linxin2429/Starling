package topic

import (
	"errors"
	"strings"
	"testing"
)

const dn = "dev_01@a:b"

// sysTable 逐行对应设备协议 §3.2；S 为 /sys/{pk}/{dn}。
func protocolTable() []struct {
	topic, method, reply string
	kind                 Kind
	down                 bool
	identifier           string
} {
	s, id := "/sys/"+pk+"/"+dn+"/", pk+"/"+dn
	type row = struct {
		topic, method, reply string
		kind                 Kind
		down                 bool
		identifier           string
	}
	up := func(kind Kind, path, method string) row {
		return row{topic: s + path, method: method, reply: s + path + "_reply", kind: kind}
	}
	notify := func(kind Kind, path, method string) row {
		return row{topic: s + path, method: method, kind: kind, down: true}
	}
	request := func(kind Kind, path, method string) row {
		return row{topic: s + path, method: method, reply: s + path + "_reply", kind: kind, down: true}
	}
	fixed := []row{
		up(KindPropertyPost, "thing/property/post", "thing.property.post"),
		request(KindPropertySet, "thing/property/set", "thing.property.set"),
		request(KindPropertyGet, "thing/property/get", "thing.property.get"),
		up(KindBatchPost, "thing/batch/post", "thing.batch.post"),
		up(KindHistoryPost, "thing/history/post", "thing.history.post"),
		up(KindPackPost, "thing/pack/post", "thing.pack.post"),
		{topic: s + "shadow/update", reply: s + "shadow/get", kind: KindShadowUpdate},
		notify(KindShadowGet, "shadow/get", ""),
		up(KindConfigGet, "thing/config/get", "thing.config.get"),
		notify(KindConfigPush, "thing/config/push", "thing.config.push"),
		{topic: "/ext/ntp/" + id + "/request", reply: "/ext/ntp/" + id + "/response", kind: KindNTP},
		up(KindDeviceInfoUpdate, "thing/deviceinfo/update", "thing.deviceinfo.update"),
		up(KindDeviceInfoDelete, "thing/deviceinfo/delete", "thing.deviceinfo.delete"),
		up(KindLogPost, "thing/log/post", "thing.log.post"),
		up(KindFileUploadRequest, "thing/file/upload/request", "thing.file.upload.request"),
		up(KindFileDownload, "thing/file/download", "thing.file.download"),
		up(KindCertRenew, "thing/cert/renew", "thing.cert.renew"),
		notify(KindDisable, "thing/disable", "thing.disable"),
		notify(KindEnable, "thing/enable", "thing.enable"),
		notify(KindCredentialReset, "thing/credential_reset", "thing.credential_reset"),
		notify(KindDelete, "thing/delete", "thing.delete"),
		{topic: "/ota/device/inform/" + id, method: "ota.device.inform", kind: KindOTAInform},
		{topic: "/ota/device/upgrade/" + id, method: "ota.device.upgrade", kind: KindOTAUpgrade, down: true},
		{topic: "/ota/device/progress/" + id, method: "ota.device.progress", kind: KindOTAProgress},
		up(KindOTAFirmwareGet, "thing/ota/firmware/get", "thing.ota.firmware.get"),
		notify(KindJobNotify, "thing/job/notify", "thing.job.notify"),
		up(KindJobUpdate, "thing/job/update", "thing.job.update"),
		up(KindTopoAdd, "thing/topo/add", "thing.topo.add"),
		up(KindTopoDelete, "thing/topo/delete", "thing.topo.delete"),
		up(KindTopoGet, "thing/topo/get", "thing.topo.get"),
		notify(KindTopoChange, "thing/topo/change", "thing.topo.change"),
		up(KindSubRegister, "thing/sub/register", "thing.sub.register"),
		up(KindUpRaw, "thing/model/up_raw", ""),
		request(KindDownRaw, "thing/model/down_raw", ""),
		{
			topic: "/ext/register/" + id + "/request", method: "register.request",
			reply: "/ext/register/" + id + "/response", kind: KindRegister,
		},
	}
	rows := make([]row, 0, len(fixed)+10)
	rows = append(rows, fixed...)
	for kind, action := range map[Kind]string{
		KindCombineLogin: "login", KindCombineLogout: "logout",
		KindCombineBatchLogin: "batch_login", KindCombineBatchLogout: "batch_logout",
	} {
		t := "/ext/session/" + id + "/combine/" + action
		rows = append(rows, row{topic: t, method: "combine." + action, reply: t + "_reply", kind: kind})
	}
	for _, ident := range []string{"overheat", "pump:over_heat", "_x", "a_reply"} {
		ev := up(KindEventPost, "thing/event/"+ident+"/post", "thing.event."+ident+".post")
		ev.identifier = ident
		rows = append(rows, ev)
	}
	for _, ident := range []string{"reboot", "pump:start"} {
		sv := request(KindService, "thing/service/"+ident, "thing.service."+ident)
		sv.identifier = ident
		rows = append(rows, sv)
	}
	return rows
}

func TestClassifyProtocolTable(t *testing.T) {
	t.Parallel()
	seen := map[Kind]bool{}
	for _, tt := range protocolTable() {
		seen[tt.kind] = true
		t.Run(tt.topic, func(t *testing.T) {
			t.Parallel()
			want := Info{
				Kind: tt.kind, Direction: DirectionUp, Method: tt.method, ProductKey: pk, DeviceName: dn,
				Identifier: tt.identifier, replyTopic: tt.reply,
			}
			opposite := DirectionDown
			if tt.down {
				want.Direction, opposite = DirectionDown, DirectionUp
			}
			got, err := Classify(tt.topic)
			if err != nil || got != want {
				t.Fatalf("Classify = %+v，%v，期望 %+v", got, err, want)
			}
			if b := Build(tt.kind, pk, dn, tt.identifier); b != tt.topic {
				t.Fatalf("Build = %q，期望 %q", b, tt.topic)
			}
			if tt.reply == "" || tt.kind == KindShadowUpdate {
				return
			}
			r, err := Classify(got.ReplyTopic())
			want.Direction, want.Reply, want.replyTopic = opposite, true, ""
			if err != nil || r != want {
				t.Fatalf("应答 Topic：Classify = %+v，%v，期望 %+v", r, err, want)
			}
		})
	}
	for k := KindPropertyPost; k <= KindRegister; k++ {
		if !seen[k] {
			t.Errorf("Kind %d 没有用例", k)
		}
	}
}

func TestClassifyPaths(t *testing.T) {
	t.Parallel()
	const path = "a/b-c/d_e"
	got, err := Classify(UserTopic(pk, dn, path))
	if want := (Info{Kind: KindUser, ProductKey: pk, DeviceName: dn, Path: path}); err != nil || got != want {
		t.Fatalf("自定义 Topic：%+v，%v", got, err)
	}
	got, err = Classify(BroadcastTopic(pk, path))
	want := Info{Kind: KindBroadcast, Direction: DirectionDown, ProductKey: pk, Path: path}
	if err != nil || got != want {
		t.Fatalf("广播：%+v，%v", got, err)
	}
	if Build(KindUser, pk, dn, "") != "" || Build(KindBroadcast, pk, dn, "") != "" || Build(0, pk, dn, "") != "" {
		t.Fatal("没有固定 Topic 的 Kind 应返回空字符串")
	}
	if err = ValidatePath(path); err != nil {
		t.Fatalf("ValidatePath = %v", err)
	}
	for _, p := range []string{"", "a//b", "a/", "/a", "+", "a/#", "a/b/c/d/e/f", "a.b", strings.Repeat("a", 65)} {
		if err = ValidatePath(p); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("ValidatePath(%q) = %v", p, err)
		}
	}
	// 服务标识符以 _reply 结尾时，请求 Topic 与另一服务的应答 Topic 同形，按应答识别
	got, err = Classify(Build(KindService, pk, dn, "x_reply"))
	if err != nil || !got.Reply || got.Identifier != "x" || got.Direction != DirectionUp {
		t.Fatalf("服务 x 的应答：%+v，%v", got, err)
	}
}

func TestClassifyRejects(t *testing.T) {
	t.Parallel()
	s, id := "/sys/"+pk+"/"+dn+"/", pk+"/"+dn
	tests := []struct {
		name, topic string
		want        error
	}{
		{name: "空", topic: "", want: ErrInvalidName},
		{name: "只有斜杠", topic: "/", want: ErrInvalidName},
		{name: "不以斜杠开头", topic: "sys/" + id + "/thing/property/post", want: ErrInvalidName},
		{name: "$ 开头", topic: "$SYS/broker", want: ErrInvalidName},
		{name: "末尾斜杠", topic: s + "thing/property/post/", want: ErrInvalidName},
		{name: "空层级", topic: s + "thing//property/post", want: ErrInvalidName},
		{name: "单级通配", topic: s + "thing/+/post", want: ErrInvalidName},
		{name: "多级通配", topic: s + "#", want: ErrInvalidName},
		{name: "空字符", topic: s + "thing/property/post\x00", want: ErrInvalidName},
		{name: "超过 256 字节", topic: "/" + strings.Repeat("a", 256), want: ErrInvalidName},
		{name: "超过 12 级", topic: strings.Repeat("/a", 13), want: ErrInvalidName},
		{name: "只有一级", topic: "/sys", want: ErrUnknown},
		{name: "未知前缀", topic: "/foo/bar", want: ErrUnknown},
		{name: "未知功能", topic: s + "thing/foo", want: ErrUnknown},
		{name: "没有功能段", topic: "/sys/" + id, want: ErrUnknown},
		{name: "productKey 不合法", topic: "/sys/short/" + dn + "/thing/property/post", want: ErrUnknown},
		{name: "deviceName 不合法", topic: "/sys/" + pk + "/a.b1/thing/property/post", want: ErrUnknown},
		{name: "通知没有应答", topic: s + "thing/disable_reply", want: ErrUnknown},
		{name: "影子没有 _reply", topic: s + "shadow/update_reply", want: ErrUnknown},
		{name: "事件缺少动作", topic: s + "thing/event/e1", want: ErrUnknown},
		{name: "事件标识符为空", topic: s + "thing/event/post", want: ErrUnknown},
		{name: "事件标识符不合法", topic: s + "thing/event/1a/post", want: ErrUnknown},
		{name: "事件标识符含斜杠", topic: s + "thing/event/a/b/post", want: ErrUnknown},
		{name: "服务标识符不合法", topic: s + "thing/service/a-b", want: ErrUnknown},
		{name: "服务标识符有两个模块段", topic: s + "thing/service/a:b:c", want: ErrUnknown},
		{name: "服务标识符超长", topic: s + "thing/service/" + strings.Repeat("a", 65), want: ErrUnknown},
		{name: "服务标识符为空", topic: s + "thing/service/_reply", want: ErrUnknown},
		{name: "OTA 未知动作", topic: "/ota/device/foo/" + id, want: ErrUnknown},
		{name: "OTA 缺少 device", topic: "/ota/inform/" + id, want: ErrUnknown},
		{name: "OTA 多余层级", topic: "/ota/device/inform/" + id + "/x", want: ErrUnknown},
		{name: "ext 未知区域", topic: "/ext/foo/" + id + "/request", want: ErrUnknown},
		{name: "ext 身份不合法", topic: "/ext/ntp/x/y/request", want: ErrUnknown},
		{name: "NTP 未知动作", topic: "/ext/ntp/" + id + "/request_reply", want: ErrUnknown},
		{name: "combine 未知动作", topic: "/ext/session/" + id + "/combine/foo", want: ErrUnknown},
		{name: "session 缺少 combine", topic: "/ext/session/" + id + "/login", want: ErrUnknown},
		{name: "广播缺少 path", topic: "/broadcast/" + pk, want: ErrUnknown},
		{name: "广播 path 超过 5 级", topic: BroadcastTopic(pk, "a/b/c/d/e/f"), want: ErrUnknown},
		{name: "自定义 Topic 缺少 user", topic: "/" + id + "/data", want: ErrUnknown},
		{name: "自定义 Topic 缺少 path", topic: "/" + id + "/user", want: ErrUnknown},
		{name: "自定义 Topic path 不合法", topic: UserTopic(pk, dn, "a.b"), want: ErrUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got, err := Classify(tt.topic); !errors.Is(err, tt.want) || got != (Info{}) {
				t.Fatalf("Classify(%q) = %+v，%v，期望 %v", tt.topic, got, err, tt.want)
			}
		})
	}
}
