package topic

import (
	"strings"
	"testing"
)

const (
	otherPK, otherDN = "z9Y8X7W6V5U", "dev-9999"
	subPK, subDN     = "k9SubProd01", "sensor-0042"
	offlineDN        = "sensor-0043"
)

type fakeSubs struct{}

func (fakeSubs) Online(p, d string) bool       { return p == subPK && d == subDN }
func (fakeSubs) Attached(p, d string) bool     { return p == subPK && (d == subDN || d == offlineDN) }
func (fakeSubs) AttachedProduct(p string) bool { return p == subPK }
func (fakeSubs) Classes(productKey string) []Class {
	if productKey != subPK {
		return nil
	}
	return []Class{{Path: "up", Access: AccessPub}, {Path: "down/+", Access: AccessSub}}
}

func classes() []Class {
	return []Class{
		{Path: "data", Access: AccessPub},
		{Path: "cmd/+/set", Access: AccessSub},
		{Path: "log/#", Access: AccessSub},
		{Path: "both", Access: AccessAll},
	}
}

func directACL() *ACL { return &ACL{ProductKey: pk, DeviceName: dn, Classes: classes()} }

func gatewayACL() *ACL {
	a := directACL()
	a.Gateway, a.Subs = true, fakeSubs{}
	return a
}

func TestCanPublishSystem(t *testing.T) {
	t.Parallel()
	direct, gateway := directACL(), gatewayACL()
	for _, tt := range protocolTable() {
		topics := map[string]bool{tt.topic: !tt.down}
		if tt.reply != "" && tt.kind != KindShadowUpdate {
			topics[tt.reply] = tt.down
		}
		for topic, up := range topics {
			want := up && tt.kind != KindRegister
			if _, got := gateway.CanPublish(topic); got != want {
				t.Errorf("网关发布 %s = %v，期望 %v", topic, got, want)
			}
			if _, got := direct.CanPublish(topic); got != (want && !isCombine(tt.kind)) {
				t.Errorf("直连设备发布 %s = %v", topic, got)
			}
			other := strings.ReplaceAll(topic, pk+"/"+dn, otherPK+"/"+otherDN)
			if _, got := gateway.CanPublish(other); got {
				t.Errorf("以他人身份发布 %s 被放行", other)
			}
		}
	}
}

func TestCanPublish(t *testing.T) {
	t.Parallel()
	sub, offline := "/sys/"+subPK+"/"+subDN+"/", "/sys/"+subPK+"/"+offlineDN+"/"
	tests := []struct {
		name, topic     string
		direct, gateway bool
	}{
		{name: "发布类", topic: UserTopic(pk, dn, "data"), direct: true, gateway: true},
		{name: "双向类", topic: UserTopic(pk, dn, "both"), direct: true, gateway: true},
		{name: "订阅类", topic: UserTopic(pk, dn, "cmd/a/set")},
		{name: "没有定义的类", topic: UserTopic(pk, dn, "other")},
		{name: "他人的自定义 Topic", topic: UserTopic(otherPK, otherDN, "data")},
		{name: "同产品其他设备", topic: UserTopic(pk, otherDN, "data")},
		{name: "广播", topic: BroadcastTopic(pk, "x")},
		{name: "名称不合法", topic: "/sys/#"},
		{name: "子设备属性上报", topic: sub + "thing/property/post", gateway: true},
		{name: "子设备服务应答", topic: sub + "thing/service/s1_reply", gateway: true},
		{name: "子设备 OTA 版本", topic: "/ota/device/inform/" + subPK + "/" + subDN, gateway: true},
		{name: "子设备自定义 Topic", topic: UserTopic(subPK, subDN, "up"), gateway: true},
		{name: "子设备自定义 Topic 没有权限", topic: UserTopic(subPK, subDN, "down/a")},
		{name: "子设备未登录", topic: offline + "thing/property/post"},
		{name: "子设备未登录的自定义 Topic", topic: UserTopic(subPK, offlineDN, "up")},
		{name: "子设备的下行", topic: sub + "thing/property/set"},
		{name: "子设备拓扑", topic: sub + "thing/topo/add"},
		{name: "子设备打包上报", topic: sub + "thing/pack/post"},
		{name: "子设备证书轮换", topic: sub + "thing/cert/renew"},
		{name: "子设备注册", topic: sub + "thing/sub/register"},
		{name: "子设备 NTP", topic: "/ext/ntp/" + subPK + "/" + subDN + "/request"},
		{name: "子设备 combine", topic: "/ext/session/" + subPK + "/" + subDN + "/combine/login"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if _, got := directACL().CanPublish(tt.topic); got != tt.direct {
				t.Errorf("直连设备 = %v，期望 %v", got, tt.direct)
			}
			if _, got := gatewayACL().CanPublish(tt.topic); got != tt.gateway {
				t.Errorf("网关 = %v，期望 %v", got, tt.gateway)
			}
		})
	}
}

func TestCanSubscribe(t *testing.T) {
	t.Parallel()
	s, id := "/sys/"+pk+"/"+dn, pk+"/"+dn
	sub := "/sys/" + subPK + "/" + subDN
	tests := []struct {
		name, filter    string
		direct, gateway bool
	}{
		{name: "推荐订阅：系统", filter: s + "/#", direct: true, gateway: true},
		{name: "推荐订阅：OTA", filter: "/ota/device/upgrade/" + id, direct: true, gateway: true},
		{name: "推荐订阅：NTP", filter: "/ext/ntp/" + id + "/response", direct: true, gateway: true},
		{name: "推荐订阅：广播", filter: "/broadcast/" + pk + "/#", direct: true, gateway: true},
		{name: "单级通配", filter: s + "/thing/+/set", direct: true, gateway: true},
		{name: "全单级通配", filter: s + "/+/+/+", direct: true, gateway: true},
		{name: "下行请求", filter: s + "/thing/property/set", direct: true, gateway: true},
		{name: "应答", filter: s + "/thing/property/post_reply", direct: true, gateway: true},
		{name: "影子下行", filter: s + "/shadow/get", direct: true, gateway: true},
		{name: "拓扑变更通知", filter: s + "/thing/topo/change", direct: true, gateway: true},
		{name: "服务", filter: s + "/thing/service/reboot", direct: true, gateway: true},
		{name: "标识符以 _reply 结尾的服务", filter: s + "/thing/service/x_reply", direct: true, gateway: true},
		{name: "广播具体 Topic", filter: BroadcastTopic(pk, "news"), direct: true, gateway: true},
		{name: "广播单级通配", filter: "/broadcast/" + pk + "/+/x", direct: true, gateway: true},
		{name: "订阅类具体 Topic", filter: UserTopic(pk, dn, "cmd/a/set"), direct: true, gateway: true},
		{name: "与订阅类相同的通配", filter: UserTopic(pk, dn, "cmd/+/set"), direct: true, gateway: true},
		{name: "订阅类 log/# 之内", filter: UserTopic(pk, dn, "log/+/x"), direct: true, gateway: true},
		{name: "订阅类 log/# 的父级", filter: UserTopic(pk, dn, "log"), direct: true, gateway: true},
		{name: "双向类", filter: UserTopic(pk, dn, "both"), direct: true, gateway: true},
		{name: "combine 全部", filter: "/ext/session/" + id + "/#", gateway: true},
		{name: "combine 单级通配", filter: "/ext/session/" + id + "/combine/+", gateway: true},
		{name: "combine 应答", filter: "/ext/session/" + id + "/combine/login_reply", gateway: true},
		{name: "子设备系统 Topic", filter: sub + "/#", gateway: true},
		{name: "子设备预先订阅", filter: "/sys/" + subPK + "/" + offlineDN + "/thing/property/set", gateway: true},
		{name: "子设备 OTA", filter: "/ota/device/upgrade/" + subPK + "/" + subDN, gateway: true},
		{name: "子设备自定义 Topic", filter: UserTopic(subPK, subDN, "down/+"), gateway: true},
		{name: "子设备产品广播", filter: "/broadcast/" + subPK + "/#", gateway: true},

		{name: "全部", filter: "#"},
		{name: "全部（带斜杠）", filter: "/#"},
		{name: "全部系统 Topic", filter: "/sys/#"},
		{name: "全部产品", filter: "/sys/+/+/#"},
		{name: "本产品全部设备", filter: "/sys/" + pk + "/+/thing/property/set"},
		{name: "本产品多级通配", filter: "/sys/" + pk + "/#"},
		{name: "首级通配", filter: "/+/" + id + "/#"},
		{name: "他人设备", filter: "/sys/" + otherPK + "/" + otherDN + "/#"},
		{name: "同产品其他设备", filter: "/sys/" + pk + "/" + otherDN + "/#"},
		{name: "全部广播", filter: "/broadcast/#"},
		{name: "任意产品广播", filter: "/broadcast/+/news"},
		{name: "他人产品广播", filter: "/broadcast/" + otherPK + "/#"},
		{name: "广播缺少 path", filter: "/broadcast/" + pk},
		{name: "共享订阅", filter: "$share/g" + s + "/#"},
		{name: "$SYS", filter: "$SYS/#"},
		{name: "自己的上行", filter: s + "/thing/property/post"},
		{name: "未定义的 Topic", filter: s + "/thing/foo"},
		{name: "只有身份", filter: s},
		{name: "OTA 通配", filter: "/ota/device/+/" + id},
		{name: "OTA 上行", filter: "/ota/device/inform/" + id},
		{name: "NTP 通配", filter: "/ext/ntp/" + id + "/#"},
		{name: "NTP 上行", filter: "/ext/ntp/" + id + "/request"},
		{name: "动态注册", filter: "/ext/register/" + id + "/response"},
		{name: "session 缺少通配段", filter: "/ext/session/" + pk + "/#"},
		{name: "自定义全部", filter: "/" + id + "/#"},
		{name: "自定义 user 全部", filter: "/" + id + "/user/#"},
		{name: "超出订阅类范围", filter: UserTopic(pk, dn, "cmd/#")},
		{name: "发布类", filter: UserTopic(pk, dn, "data")},
		{name: "他人的自定义 Topic", filter: UserTopic(pk, otherDN, "cmd/a/set")},
		{name: "通配的 deviceName", filter: "/" + pk + "/+/user/log/a"},
		{name: "未关联的子设备", filter: "/sys/" + subPK + "/" + otherDN + "/#"},
		{name: "子设备 NTP", filter: "/ext/ntp/" + subPK + "/" + subDN + "/response"},
		{name: "子设备 combine", filter: "/ext/session/" + subPK + "/" + subDN + "/combine/login_reply"},
		{name: "子设备 combine 通配", filter: "/ext/session/" + subPK + "/" + subDN + "/#"},
		{name: "# 不在末级", filter: s + "/#/post"},
		{name: "通配符未单独占一级", filter: s + "/thing+"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := directACL().CanSubscribe(tt.filter); got != tt.direct {
				t.Errorf("直连设备 = %v，期望 %v", got, tt.direct)
			}
			if got := gatewayACL().CanSubscribe(tt.filter); got != tt.gateway {
				t.Errorf("网关 = %v，期望 %v", got, tt.gateway)
			}
		})
	}
	// 没有子设备信息的网关（P2）只能使用自身的 Topic
	p2 := gatewayACL()
	p2.Subs = nil
	if p2.CanSubscribe(sub+"/#") || p2.CanSubscribe("/broadcast/"+subPK+"/#") {
		t.Error("没有子设备信息时放行了子设备 Topic")
	}
	if _, ok := p2.CanPublish(sub + "/thing/property/post"); ok {
		t.Error("没有子设备信息时放行了代子设备发布")
	}
}
