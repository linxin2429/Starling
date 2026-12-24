package topic

import (
	"errors"
	"strings"

	"github.com/linxin2429/Starling/protocol/identity"
)

// Topic 分类失败的原因。错误文本不含 Topic 内容。
var (
	// ErrInvalidName 表示 Topic 名称不满足设备协议 §3.1：为空、不以 / 开头、超过 256 字节或 12 级、含空层级、
	// 空字符或通配符。
	ErrInvalidName = errors.New("topic: Topic 名称不合法")
	// ErrUnknown 表示名称合法，但不是设备协议 §3.2 列出的 Topic，或其中的身份、标识符、路径不合法。
	ErrUnknown = errors.New("topic: 不是协议定义的 Topic")
	// ErrInvalidPath 表示自定义 Topic 或广播的 {path} 不合法。
	ErrInvalidPath = errors.New("topic: path 须为 1～5 级，每级 1～64 个字母、数字、下划线或连字符，" +
		"总长不超过 150 字节")
)

// Kind 是 Topic 的功能（设备协议 §3.2 的行）。请求与它的应答属于同一个 Kind，以 Info.Reply 区分。
type Kind int

// Topic 的功能。
const (
	// KindUser 是自定义 Topic（§3.3、§10.2）。
	KindUser Kind = iota + 1
	// KindBroadcast 是产品广播（§10.1）。
	KindBroadcast
	// KindPropertyPost 是属性上报（§5.1）。
	KindPropertyPost
	// KindPropertySet 是属性设置（§5.2）。
	KindPropertySet
	// KindPropertyGet 是属性获取（§5.3）。
	KindPropertyGet
	// KindEventPost 是事件上报（§5.4），Info.Identifier 为事件标识符。
	KindEventPost
	// KindService 是服务调用（§5.5），Info.Identifier 为服务标识符。
	KindService
	// KindBatchPost 是批量上报（§5.6）。
	KindBatchPost
	// KindHistoryPost 是历史补传（§5.7）。
	KindHistoryPost
	// KindPackPost 是网关打包上报（§9.6）。
	KindPackPost
	// KindShadowUpdate 是设备侧影子请求（第 6 章），应答发到 KindShadowGet 的 Topic。
	KindShadowUpdate
	// KindShadowGet 是平台侧影子报文（第 6 章）。
	KindShadowGet
	// KindConfigGet 是远程配置获取（§7.1）。
	KindConfigGet
	// KindConfigPush 是远程配置推送（§7.1）。
	KindConfigPush
	// KindNTP 是校时（§7.2）。
	KindNTP
	// KindDeviceInfoUpdate 是标签上报（§7.3）。
	KindDeviceInfoUpdate
	// KindDeviceInfoDelete 是标签删除（§7.3）。
	KindDeviceInfoDelete
	// KindLogPost 是设备日志上报（§7.4）。
	KindLogPost
	// KindFileUploadRequest 是文件上传请求（§7.5）。
	KindFileUploadRequest
	// KindFileDownload 是文件分片下载（§8.5）。
	KindFileDownload
	// KindCertRenew 是证书轮换（§7.6）。
	KindCertRenew
	// KindDisable 是禁用通知（§9.8）。
	KindDisable
	// KindEnable 是启用通知（§9.8）。
	KindEnable
	// KindCredentialReset 是凭证重置通知（§9.8）。
	KindCredentialReset
	// KindDelete 是删除通知（§9.8）。
	KindDelete
	// KindOTAInform 是 OTA 版本上报（§8.1）。
	KindOTAInform
	// KindOTAUpgrade 是 OTA 升级通知（§8.2）。
	KindOTAUpgrade
	// KindOTAProgress 是 OTA 进度上报（§8.3）。
	KindOTAProgress
	// KindOTAFirmwareGet 是 OTA 升级查询（§8.4）。
	KindOTAFirmwareGet
	// KindJobNotify 是 Job 通知（§8.6）。
	KindJobNotify
	// KindJobUpdate 是 Job 状态上报（§8.6）。
	KindJobUpdate
	// KindTopoAdd 是添加拓扑关系（§9.2）。
	KindTopoAdd
	// KindTopoDelete 是删除拓扑关系（§9.2）。
	KindTopoDelete
	// KindTopoGet 是查询拓扑关系（§9.2）。
	KindTopoGet
	// KindTopoChange 是拓扑变更通知（§9.2）。
	KindTopoChange
	// KindSubRegister 是子设备动态注册（§9.3）。
	KindSubRegister
	// KindCombineLogin 是子设备上线（§9.4）。
	KindCombineLogin
	// KindCombineLogout 是子设备下线（§9.4）。
	KindCombineLogout
	// KindCombineBatchLogin 是子设备批量上线（§9.4）。
	KindCombineBatchLogin
	// KindCombineBatchLogout 是子设备批量下线（§9.4）。
	KindCombineBatchLogout
	// KindUpRaw 是透传上行（§10.3）。
	KindUpRaw
	// KindDownRaw 是透传下行（§10.3）。
	KindDownRaw
	// KindRegister 是 MQTT 动态注册（§2.6.2）。
	KindRegister
)

// Direction 是报文方向。
type Direction int

// 报文方向。
const (
	// DirectionUp 设备发布、平台订阅。
	DirectionUp Direction = iota + 1
	// DirectionDown 平台发布、设备订阅。
	DirectionDown
)

// Info 是 Topic 的分类结果。
type Info struct {
	// Kind 是功能。
	Kind Kind
	// Direction 是方向；自定义 Topic 的方向由 Topic 类的权限决定，取零值。
	Direction Direction
	// Reply 表示这是应答 Topic（_reply，以及 NTP 与动态注册的 response）。
	Reply bool
	// Method 是请求报文的 method（§3.2 的推导规则），应答 Topic 给出对应请求的 method。没有固定 method 的 Topic
	// （影子、NTP、透传、广播、自定义）为空。
	Method string
	// ProductKey 是 Topic 中的 productKey。
	ProductKey string
	// DeviceName 是 Topic 中的 deviceName，广播为空。
	DeviceName string
	// Identifier 是事件或服务的标识符（模块内为 {module}:{identifier}），其他 Topic 为空。
	Identifier string
	// Path 是自定义 Topic 与广播的 {path}，其他 Topic 为空。
	Path string

	replyTopic string
}

// ReplyTopic 返回请求的应答 Topic（§3.1）；应答、通知与没有应答的 Topic 返回空字符串。
func (i Info) ReplyTopic() string { return i.replyTopic }

const (
	replySuffix  = "_reply"
	eventPrefix  = "thing/event/"
	eventSuffix  = "/post"
	servicePfx   = "thing/service/"
	shadowGet    = "shadow/get"
	maxIdentByte = 64
)

// layout 是 Topic 中身份的位置。
type layout int

const (
	layoutSys      layout = iota + 1 // /sys/{pk}/{dn}/{path}
	layoutOTA                        // /ota/device/{path}/{pk}/{dn}
	layoutSession                    // /ext/session/{pk}/{dn}/combine/{path}
	layoutNTP                        // /ext/ntp/{pk}/{dn}/request
	layoutRegister                   // /ext/register/{pk}/{dn}/request
)

// spec 是 §3.2 的一行。
type spec struct {
	kind   Kind
	layout layout
	path   string
	method string
	down   bool
	// reply 表示应答 Topic 为请求 Topic 加 _reply。
	reply bool
}

// specs 是 §3.2 中路径固定的行。事件与服务的路径含标识符，单独处理。
var specs = []spec{
	{kind: KindPropertyPost, layout: layoutSys, path: "thing/property/post", reply: true},
	{kind: KindPropertySet, layout: layoutSys, path: "thing/property/set", down: true, reply: true},
	{kind: KindPropertyGet, layout: layoutSys, path: "thing/property/get", down: true, reply: true},
	{kind: KindBatchPost, layout: layoutSys, path: "thing/batch/post", reply: true},
	{kind: KindHistoryPost, layout: layoutSys, path: "thing/history/post", reply: true},
	{kind: KindPackPost, layout: layoutSys, path: "thing/pack/post", reply: true},
	{kind: KindShadowUpdate, layout: layoutSys, path: "shadow/update"},
	{kind: KindShadowGet, layout: layoutSys, path: shadowGet, down: true},
	{kind: KindConfigGet, layout: layoutSys, path: "thing/config/get", reply: true},
	{kind: KindConfigPush, layout: layoutSys, path: "thing/config/push", down: true},
	{kind: KindNTP, layout: layoutNTP},
	{kind: KindDeviceInfoUpdate, layout: layoutSys, path: "thing/deviceinfo/update", reply: true},
	{kind: KindDeviceInfoDelete, layout: layoutSys, path: "thing/deviceinfo/delete", reply: true},
	{kind: KindLogPost, layout: layoutSys, path: "thing/log/post", reply: true},
	{kind: KindFileUploadRequest, layout: layoutSys, path: "thing/file/upload/request", reply: true},
	{kind: KindFileDownload, layout: layoutSys, path: "thing/file/download", reply: true},
	{kind: KindCertRenew, layout: layoutSys, path: "thing/cert/renew", reply: true},
	{kind: KindDisable, layout: layoutSys, path: "thing/disable", down: true},
	{kind: KindEnable, layout: layoutSys, path: "thing/enable", down: true},
	{kind: KindCredentialReset, layout: layoutSys, path: "thing/credential_reset", down: true},
	{kind: KindDelete, layout: layoutSys, path: "thing/delete", down: true},
	{kind: KindOTAInform, layout: layoutOTA, path: "inform"},
	{kind: KindOTAUpgrade, layout: layoutOTA, path: "upgrade", down: true},
	{kind: KindOTAProgress, layout: layoutOTA, path: "progress"},
	{kind: KindOTAFirmwareGet, layout: layoutSys, path: "thing/ota/firmware/get", reply: true},
	{kind: KindJobNotify, layout: layoutSys, path: "thing/job/notify", down: true},
	{kind: KindJobUpdate, layout: layoutSys, path: "thing/job/update", reply: true},
	{kind: KindTopoAdd, layout: layoutSys, path: "thing/topo/add", reply: true},
	{kind: KindTopoDelete, layout: layoutSys, path: "thing/topo/delete", reply: true},
	{kind: KindTopoGet, layout: layoutSys, path: "thing/topo/get", reply: true},
	{kind: KindTopoChange, layout: layoutSys, path: "thing/topo/change", down: true},
	{kind: KindSubRegister, layout: layoutSys, path: "thing/sub/register", reply: true},
	{kind: KindCombineLogin, layout: layoutSession, path: "login", reply: true},
	{kind: KindCombineLogout, layout: layoutSession, path: "logout", reply: true},
	{kind: KindCombineBatchLogin, layout: layoutSession, path: "batch_login", reply: true},
	{kind: KindCombineBatchLogout, layout: layoutSession, path: "batch_logout", reply: true},
	{kind: KindUpRaw, layout: layoutSys, path: "thing/model/up_raw", reply: true},
	{kind: KindDownRaw, layout: layoutSys, path: "thing/model/down_raw", down: true, reply: true},
	{kind: KindRegister, layout: layoutRegister},
}

type specKey struct {
	layout layout
	path   string
}

var (
	specByPath = func() map[specKey]spec {
		m := make(map[specKey]spec, len(specs))
		for _, s := range specs {
			s.method = methodOf(s)
			m[specKey{s.layout, s.path}] = s
		}
		return m
	}()
	specByKind = func() map[Kind]spec {
		m := make(map[Kind]spec, len(specs))
		for _, s := range specs {
			m[s.kind] = s
		}
		return m
	}()
)

// methodOf 按 §3.2 的规则推导 method。
func methodOf(s spec) string {
	switch s.kind {
	case KindShadowUpdate, KindShadowGet, KindNTP, KindUpRaw, KindDownRaw:
		return ""
	case KindRegister:
		return "register.request"
	default:
	}
	switch s.layout {
	case layoutOTA:
		return "ota.device." + s.path
	case layoutSession:
		return "combine." + s.path
	default:
		return strings.ReplaceAll(s.path, "/", ".")
	}
}

// Classify 识别 Topic 的功能、方向与其中的身份（§3.2、§3.3、§10.1）。只按 Topic 判断，不检查权限；权限见 ACL。
// 名称不合法时返回 ErrInvalidName，不是协议定义的 Topic 时返回 ErrUnknown。
func Classify(topic string) (Info, error) {
	if !validName(topic) {
		return Info{}, ErrInvalidName
	}
	head, rest, ok := strings.Cut(topic[1:], "/")
	if !ok {
		return Info{}, ErrUnknown
	}
	switch head {
	case "sys":
		return classifySys(topic, rest)
	case "ota":
		return classifyOTA(rest)
	case "ext":
		return classifyExt(topic, rest)
	case "broadcast":
		pk, path, _ := strings.Cut(rest, "/")
		if identity.ValidateProductKey(pk) != nil || !validUserPath(path) {
			return Info{}, ErrUnknown
		}
		return Info{Kind: KindBroadcast, Direction: DirectionDown, ProductKey: pk, Path: path}, nil
	default:
		return classifyUser(head, rest)
	}
}

func classifyUser(pk, rest string) (Info, error) {
	dn, path, _ := strings.Cut(rest, "/")
	path, ok := strings.CutPrefix(path, userInfix[1:])
	if !ok || !validIdentity(pk, dn) || !validUserPath(path) {
		return Info{}, ErrUnknown
	}
	return Info{Kind: KindUser, ProductKey: pk, DeviceName: dn, Path: path}, nil
}

func classifySys(topic, rest string) (Info, error) {
	pk, rest, _ := strings.Cut(rest, "/")
	dn, path, _ := strings.Cut(rest, "/")
	if !validIdentity(pk, dn) {
		return Info{}, ErrUnknown
	}
	info := Info{ProductKey: pk, DeviceName: dn}
	base, isReply := strings.CutSuffix(path, replySuffix)
	if s, ok := specByPath[specKey{layoutSys, base}]; ok {
		if isReply && !s.reply {
			return Info{}, ErrUnknown
		}
		return fill(info, s, topic, isReply), nil
	}

	s := spec{reply: true}
	if eid, ok := strings.CutPrefix(base, eventPrefix); ok {
		if info.Identifier, ok = strings.CutSuffix(eid, eventSuffix); !ok {
			return Info{}, ErrUnknown
		}
		s.kind, s.method = KindEventPost, "thing.event."+info.Identifier+".post"
	} else if sid, ok := strings.CutPrefix(base, servicePfx); ok {
		info.Identifier = sid
		s.kind, s.down, s.method = KindService, true, "thing.service."+sid
	} else {
		return Info{}, ErrUnknown
	}
	if !validIdentifier(info.Identifier) {
		return Info{}, ErrUnknown
	}
	return fill(info, s, topic, isReply), nil
}

func classifyOTA(rest string) (Info, error) {
	rest, ok := strings.CutPrefix(rest, "device/")
	if !ok {
		return Info{}, ErrUnknown
	}
	action, id, _ := strings.Cut(rest, "/")
	pk, dn, _ := strings.Cut(id, "/")
	s, ok := specByPath[specKey{layoutOTA, action}]
	if !ok || !validIdentity(pk, dn) {
		return Info{}, ErrUnknown
	}
	return fill(Info{ProductKey: pk, DeviceName: dn}, s, "", false), nil
}

func classifyExt(topic, rest string) (Info, error) {
	area, rest, _ := strings.Cut(rest, "/")
	pk, rest, _ := strings.Cut(rest, "/")
	dn, path, _ := strings.Cut(rest, "/")
	if !validIdentity(pk, dn) {
		return Info{}, ErrUnknown
	}
	info := Info{ProductKey: pk, DeviceName: dn}
	switch area {
	case "session":
		base, isReply := strings.CutSuffix(path, replySuffix)
		action, ok := strings.CutPrefix(base, "combine/")
		s, known := specByPath[specKey{layoutSession, action}]
		if !ok || !known {
			return Info{}, ErrUnknown
		}
		return fill(info, s, topic, isReply), nil
	case "ntp", "register":
		s := specByPath[specKey{layout: layoutNTP}]
		if area == "register" {
			s = specByPath[specKey{layout: layoutRegister}]
		}
		switch path {
		case "request":
			info = fill(info, s, topic, false)
			info.replyTopic = strings.TrimSuffix(topic, path) + "response"
			return info, nil
		case "response":
			return fill(info, s, topic, true), nil
		default:
		}
	default:
	}
	return Info{}, ErrUnknown
}

// fill 以 spec 填写功能、方向、method 与应答 Topic。
func fill(info Info, s spec, topic string, isReply bool) Info {
	info.Kind, info.Method, info.Reply = s.kind, s.method, isReply
	info.Direction = DirectionUp
	if s.down != isReply {
		info.Direction = DirectionDown
	}
	switch {
	case isReply:
	case s.reply:
		info.replyTopic = topic + replySuffix
	case s.kind == KindShadowUpdate:
		info.replyTopic = sysPrefix(info.ProductKey, info.DeviceName) + shadowGet
	default:
	}
	return info
}

// Build 构造请求或通知 Topic，是 Classify 的逆运算；应答 Topic 由 Info.ReplyTopic 取得。identifier 只用于
// KindEventPost 与 KindService。自定义 Topic 与广播用 UserTopic、BroadcastTopic，对它们与未定义的 kind 返回空字符串。
// 调用方负责传入合法的身份与标识符。
func Build(kind Kind, productKey, deviceName, identifier string) string {
	switch kind {
	case KindEventPost:
		return sysPrefix(productKey, deviceName) + eventPrefix + identifier + eventSuffix
	case KindService:
		return sysPrefix(productKey, deviceName) + servicePfx + identifier
	default:
	}
	s, ok := specByKind[kind]
	if !ok {
		return ""
	}
	id := productKey + "/" + deviceName
	switch s.layout {
	case layoutOTA:
		return "/ota/device/" + s.path + "/" + id
	case layoutSession:
		return "/ext/session/" + id + "/combine/" + s.path
	case layoutNTP:
		return "/ext/ntp/" + id + "/request"
	case layoutRegister:
		return "/ext/register/" + id + "/request"
	default:
		return sysPrefix(productKey, deviceName) + s.path
	}
}

// UserTopic 返回设备的自定义 Topic /{pk}/{dn}/user/{path}。
func UserTopic(productKey, deviceName, path string) string {
	return "/" + productKey + "/" + deviceName + userInfix + path
}

// BroadcastTopic 返回产品广播的 Topic /broadcast/{pk}/{path}。
func BroadcastTopic(productKey, path string) string { return "/broadcast/" + productKey + "/" + path }

// ValidatePath 校验不含通配符的 {path}（自定义下行与广播，§3.3、§10.1）：1～5 级，每级 [A-Za-z0-9_-]{1,64}，
// 总长不超过 150 字节。不合法时返回 ErrInvalidPath。
func ValidatePath(path string) error {
	if !validUserPath(path) {
		return ErrInvalidPath
	}
	return nil
}

func sysPrefix(pk, dn string) string { return "/sys/" + pk + "/" + dn + "/" }

func validIdentity(pk, dn string) bool {
	return identity.ValidateProductKey(pk) == nil && identity.ValidateDeviceName(dn) == nil
}

// validName 检查 Topic 名称（§3.1）。层级数按 / 的个数计：Topic 以 / 开头，首个 / 之前没有层级。
func validName(topic string) bool {
	return validShape(topic) && !strings.ContainsAny(topic, "+#")
}

// validShape 检查 Topic 与过滤器共同的规则：以 / 开头、长度、层级、没有空层级与空字符。
func validShape(s string) bool {
	return len(s) > 1 && len(s) <= MaxTopicBytes && s[0] == '/' && s[len(s)-1] != '/' &&
		strings.Count(s, "/") <= MaxTopicLevels && !strings.Contains(s, "//") && strings.IndexByte(s, 0) < 0
}

func validUserPath(path string) bool {
	if len(path) > MaxUserPathBytes {
		return false
	}
	for n := 1; ; n++ {
		level, rest, more := strings.Cut(path, "/")
		if n > MaxUserPathLevels || !validLevel(level) {
			return false
		}
		if !more {
			return true
		}
		path = rest
	}
}

// validIdentifier 检查物模型标识符 [A-Za-z_][A-Za-z0-9_]{0,63}，模块内为 {module}:{identifier}（§2.1、§3.1）。
func validIdentifier(s string) bool {
	module, id, ok := strings.Cut(s, ":")
	if !ok {
		return validIdentPart(s)
	}
	return validIdentPart(module) && validIdentPart(id)
}

func validIdentPart(s string) bool {
	if s == "" || len(s) > maxIdentByte || (s[0] >= '0' && s[0] <= '9') {
		return false
	}
	for i := range len(s) {
		if !isAlnum(s[i]) && s[i] != '_' {
			return false
		}
	}
	return true
}
