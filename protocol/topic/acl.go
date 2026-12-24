package topic

import (
	"strings"

	"github.com/linxin2429/Starling/protocol/identity"
)

// Class 是产品的自定义 Topic 类（设备协议 §3.3）。
type Class struct {
	// Path 是 {path}，只有订阅类可以含通配符。
	Path string
	// Access 是设备权限。
	Access Access
}

// CanPublish 报告设备能否向 {path} 为 path 的自定义 Topic 发布。
func (c Class) CanPublish(path string) bool {
	return (c.Access == AccessPub || c.Access == AccessAll) && c.Path == path
}

// CanSubscribe 报告设备能否以 path 为过滤器订阅：path 匹配的全部 Topic 都须在本类的范围之内。
func (c Class) CanSubscribe(path string) bool {
	return (c.Access == AccessSub || c.Access == AccessAll) && covers(c.Path, path)
}

// SubDevices 提供网关代理子设备的判定依据（§3.4），由接入层按连接实现。
type SubDevices interface {
	// Online 报告子设备是否已通过本连接的 combine/login 上线。
	Online(productKey, deviceName string) bool
	// Attached 报告子设备与本网关是否存在拓扑关系。
	Attached(productKey, deviceName string) bool
	// AttachedProduct 报告本网关是否至少有一个属于该产品的子设备。
	AttachedProduct(productKey string) bool
	// Classes 返回子设备产品的自定义 Topic 类。
	Classes(productKey string) []Class
}

// ACL 是一个连接的 Topic 权限（§3.4）。判定只依据认证得到的身份，不信任报文内容。
type ACL struct {
	// ProductKey 是设备的 productKey。
	ProductKey string
	// DeviceName 是设备的 deviceName。
	DeviceName string
	// Gateway 表示节点类型为网关，可以使用 /ext/session/{pk}/{dn}/combine/*。
	Gateway bool
	// Classes 是产品的自定义 Topic 类。
	Classes []Class
	// Subs 是网关代理的子设备；nil 时子设备 Topic 一律拒绝。
	Subs SubDevices
}

// CanPublish 判定设备能否向 topic 发布，同时返回分类结果供后续处理使用。动态注册的 Topic 只用于注册连接，不经本方法放行。
func (a *ACL) CanPublish(topic string) (Info, bool) {
	info, err := Classify(topic)
	if err != nil {
		return Info{}, false
	}
	own := a.own(info)
	if info.Kind == KindUser {
		classes := a.Classes
		if !own {
			if !a.proxy() || !a.Subs.Online(info.ProductKey, info.DeviceName) {
				return info, false
			}
			classes = a.Subs.Classes(info.ProductKey)
		}
		for _, c := range classes {
			if c.CanPublish(info.Path) {
				return info, true
			}
		}
		return info, false
	}
	if info.Direction != DirectionUp || info.Kind == KindRegister {
		return info, false
	}
	if own {
		return info, a.Gateway || !isCombine(info.Kind)
	}
	return info, a.proxy() && subDeviceCanPublish(info.Kind) && a.Subs.Online(info.ProductKey, info.DeviceName)
}

// CanSubscribe 判定设备能否订阅 filter。通配范围只要可能超出 §3.4 列出的 Topic 就拒绝；共享订阅一律拒绝，
// 需要区分原因码时先用 IsShared 判断。
func (a *ACL) CanSubscribe(filter string) bool {
	if ValidateFilter(filter) != nil {
		return false
	}
	if !strings.ContainsAny(filter, "+#") {
		return a.canSubscribeTopic(filter)
	}
	return a.canSubscribeWildcard(filter)
}

// canSubscribeTopic 判定不含通配符的订阅。
func (a *ACL) canSubscribeTopic(topic string) bool {
	info, err := Classify(topic)
	if err != nil {
		return false
	}
	switch info.Kind {
	case KindUser:
		return a.canSubscribeUser(info.ProductKey, info.DeviceName, info.Path)
	case KindBroadcast:
		return a.canSubscribeBroadcast(info.ProductKey)
	case KindRegister:
		return false
	case KindService:
		// 服务标识符可以以 _reply 结尾，此时请求 Topic 与另一服务的应答 Topic 同形，因此两者都允许订阅。
		// 上行不在 broker 内路由（§3.4），订阅到上行 Topic 不会收到报文。
	default:
		if info.Direction != DirectionDown {
			return false
		}
	}
	if a.own(info) {
		return a.Gateway || !isCombine(info.Kind)
	}
	return a.proxy() && info.Kind != KindNTP && !isCombine(info.Kind) &&
		a.Subs.Attached(info.ProductKey, info.DeviceName)
}

// canSubscribeWildcard 判定含通配符的订阅：前缀与身份必须是字面值，通配符只能出现在允许整体订阅的范围之内。
func (a *ACL) canSubscribeWildcard(filter string) bool {
	head, rest, _ := strings.Cut(filter[1:], "/")
	switch head {
	case "sys":
		pk, dn, sub := cutIdentity(rest)
		return sub != "" && a.canSubscribeIdentity(pk, dn)
	case "ext":
		area, rest, _ := strings.Cut(rest, "/")
		pk, dn, sub := cutIdentity(rest)
		return area == "session" && sub != "" && a.Gateway && pk == a.ProductKey && dn == a.DeviceName
	case "broadcast":
		pk, path, _ := strings.Cut(rest, "/")
		return path != "" && a.canSubscribeBroadcast(pk)
	default: // /ota/device/upgrade 只能按完整 Topic 订阅，也落入此处并被拒绝
		dn, path, _ := strings.Cut(rest, "/")
		path, ok := strings.CutPrefix(path, userInfix[1:])
		return ok && a.canSubscribeUser(head, dn, path)
	}
}

// canSubscribeIdentity 报告能否订阅该设备 /sys/ 前缀下的通配范围：设备自身，或已挂载的子设备。
func (a *ACL) canSubscribeIdentity(pk, dn string) bool {
	if !validIdentity(pk, dn) {
		return false
	}
	return (pk == a.ProductKey && dn == a.DeviceName) || (a.proxy() && a.Subs.Attached(pk, dn))
}

func (a *ACL) canSubscribeUser(pk, dn, path string) bool {
	var classes []Class
	switch {
	case pk == a.ProductKey && dn == a.DeviceName:
		classes = a.Classes
	case a.proxy() && validIdentity(pk, dn) && a.Subs.Attached(pk, dn):
		classes = a.Subs.Classes(pk)
	default:
		return false
	}
	for _, c := range classes {
		if c.CanSubscribe(path) {
			return true
		}
	}
	return false
}

func (a *ACL) canSubscribeBroadcast(pk string) bool {
	return pk == a.ProductKey ||
		(a.proxy() && identity.ValidateProductKey(pk) == nil && a.Subs.AttachedProduct(pk))
}

func (a *ACL) own(info Info) bool {
	return info.ProductKey == a.ProductKey && info.DeviceName == a.DeviceName
}

// proxy 报告连接能否代理子设备。
func (a *ACL) proxy() bool { return a.Gateway && a.Subs != nil }

func isCombine(k Kind) bool {
	return k == KindCombineLogin || k == KindCombineLogout || k == KindCombineBatchLogin || k == KindCombineBatchLogout
}

// subDeviceCanPublish 报告网关能否代子设备发布该功能的报文：只属于网关的 Topic、证书轮换与 /ext/ 下的 Topic 除外（§3.4）。
func subDeviceCanPublish(k Kind) bool {
	switch k {
	case KindTopoAdd, KindTopoDelete, KindTopoGet, KindSubRegister, KindPackPost, KindCertRenew, KindNTP:
		return false
	default:
		return !isCombine(k)
	}
}

// cutIdentity 把 {pk}/{dn}/{rest} 拆为三段，缺少的段为空。
func cutIdentity(s string) (pk, dn, rest string) {
	pk, s, _ = strings.Cut(s, "/")
	dn, rest, _ = strings.Cut(s, "/")
	return pk, dn, rest
}
