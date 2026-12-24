package topic

import (
	"errors"
	"strings"
	"testing"
)

// FuzzClassify 断言：失败一定是已声明的错误；成功时能以 Build 还原，应答 Topic 识别为同一功能的反方向。
func FuzzClassify(f *testing.F) {
	for _, r := range protocolTable() {
		f.Add(r.topic)
		f.Add(r.reply)
	}
	for _, s := range []string{UserTopic(pk, dn, "a/b"), BroadcastTopic(pk, "x"), "", "/", "/sys//", "/a/+/#", "\x00"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, topic string) {
		info, err := Classify(topic)
		if err != nil {
			if !errors.Is(err, ErrInvalidName) && !errors.Is(err, ErrUnknown) {
				t.Fatalf("未声明的错误：%v", err)
			}
			return
		}
		if len(topic) > MaxTopicBytes || strings.ContainsAny(topic, "+#\x00") || !strings.Contains(topic, info.ProductKey) {
			t.Fatalf("通过的 Topic 不合法：%q", topic)
		}
		switch {
		case info.Kind == KindUser:
			if UserTopic(info.ProductKey, info.DeviceName, info.Path) != topic {
				t.Fatalf("自定义 Topic 不能还原：%q", topic)
			}
		case info.Kind == KindBroadcast:
			if BroadcastTopic(info.ProductKey, info.Path) != topic {
				t.Fatalf("广播不能还原：%q", topic)
			}
		case info.Reply:
			req, err := Classify(Build(info.Kind, info.ProductKey, info.DeviceName, info.Identifier))
			// 标识符以 _reply 结尾的服务，请求 Topic 与另一服务的应答同形
			if err != nil || (req.ReplyTopic() != topic && info.Kind != KindService) {
				t.Fatalf("应答不能还原：%q → %+v，%v", topic, req, err)
			}
		default:
			if Build(info.Kind, info.ProductKey, info.DeviceName, info.Identifier) != topic {
				t.Fatalf("不能还原：%q", topic)
			}
		}
	})
}

// matchReference 是按 MQTT 5.0 §4.7 逐级比较的直接实现，用来对照 MatchFilter。
func matchReference(filter, topic string) bool {
	if filter == "" || topic == "" || strings.ContainsAny(topic, "+#") {
		return false
	}
	fl, tl := strings.Split(filter, "/"), strings.Split(topic, "/")
	for i, l := range fl {
		if strings.ContainsAny(l, "+#") && (len(l) > 1 || (l == "#" && i != len(fl)-1)) {
			return false
		}
	}
	if topic[0] == '$' && (fl[0] == "+" || fl[0] == "#") {
		return false
	}
	for i, l := range fl {
		if l == "#" {
			return true
		}
		if i >= len(tl) || (l != "+" && l != tl[i]) {
			return false
		}
	}
	return len(fl) == len(tl)
}

func FuzzMatchFilter(f *testing.F) {
	for _, s := range [][2]string{{"a/+/#", "a/b"}, {"a/#", "a"}, {"#", "$SYS"}, {"/+", "/"}, {"a//b", "a//b"}, {"+/", "/"}} {
		f.Add(s[0], s[1])
	}
	f.Fuzz(func(t *testing.T, filter, topic string) {
		// 直接实现中 # 匹配父级本身需要单独处理：a/# 匹配 a
		want := matchReference(filter, topic) ||
			(strings.HasSuffix(filter, "/#") && matchReference(strings.TrimSuffix(filter, "/#"), topic) &&
				matchReference(filter, topic+"/x"))
		if got := MatchFilter(filter, topic); got != want {
			t.Fatalf("MatchFilter(%q, %q) = %v，期望 %v", filter, topic, got, want)
		}
	})
}

// FuzzACL 断言越权不变式：放行的发布只能是本设备或已登录子设备的 Topic；放行的订阅不能匹配任何他人的 Topic。
func FuzzACL(f *testing.F) {
	for _, s := range []string{
		"#", "/#", "/sys/#", "/sys/" + pk + "/+/#", "/sys/" + pk + "/" + dn + "/#", "/broadcast/#", "/+/+/user/#",
		"/broadcast/" + pk + "/#", "/" + pk + "/" + dn + "/user/log/#", "/ext/session/" + pk + "/" + dn + "/#",
		"/sys/" + subPK + "/" + subDN + "/#", "$share/g/sys/#", "/sys/" + pk + "/" + dn + "/thing/property/post",
	} {
		f.Add(s)
	}
	foreign := []string{
		UserTopic(otherPK, otherDN, "data"), UserTopic(pk, otherDN, "data"), UserTopic(pk, otherDN, "log/a"),
		BroadcastTopic(otherPK, "x"), UserTopic(pk, dn, "data"), UserTopic(pk, dn, "secret"),
	}
	for _, r := range protocolTable() {
		if r.kind == KindRegister {
			foreign = append(foreign, r.topic, r.reply)
		}
		for _, id := range []string{otherPK + "/" + otherDN, pk + "/" + otherDN, subPK + "/" + otherDN} {
			foreign = append(foreign, strings.ReplaceAll(r.topic, pk+"/"+dn, id))
		}
	}
	acls := map[string]*ACL{"直连": directACL(), "网关": gatewayACL()}
	f.Fuzz(func(t *testing.T, s string) {
		for name, a := range acls {
			if info, ok := a.CanPublish(s); ok {
				own := info.ProductKey == pk && info.DeviceName == dn
				viaGateway := name == "网关" && info.ProductKey == subPK && info.DeviceName == subDN
				if (!own && !viaGateway) || info.Direction == DirectionDown {
					t.Fatalf("%s越权发布：%q", name, s)
				}
			}
			if !a.CanSubscribe(s) {
				continue
			}
			if ValidateFilter(s) != nil {
				t.Fatalf("%s放行了不合法的过滤器：%q", name, s)
			}
			for _, topic := range foreign {
				if MatchFilter(s, topic) {
					t.Fatalf("%s的订阅 %q 能匹配 %q", name, s, topic)
				}
			}
		}
	})
}
