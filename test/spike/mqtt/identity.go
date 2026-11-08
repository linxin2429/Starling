package mqttspike

import (
	"regexp"
	"strings"

	"github.com/google/uuid"
)

// identityNamespace 是原型派生租户、产品与设备 ID 的 UUIDv5 命名空间（固定值，只用于技术验证）。
var identityNamespace = uuid.MustParse("6f1c7c4e-3d0a-4b51-9a57-0d4b5f2e8a10")

// 设备身份的字符集（协议规范 2.1 节）：pk 为 1～32 位字母数字，dn 为 1～64 位字母数字与 -_@:。
var (
	productKeyPattern = regexp.MustCompile(`^[A-Za-z0-9]{1,32}$`)
	deviceNamePattern = regexp.MustCompile(`^[A-Za-z0-9_@:-]{1,64}$`)
)

// Identity 是认证得到的设备身份（ACL 只依据身份，不信任报文内容，协议规范 3.4 节）。
type Identity struct {
	// ClientID 为 MQTT ClientId，格式 {pk}.{dn}。
	ClientID string
	// ProductKey 与 DeviceName 为设备三元组中的 pk 与 dn。
	ProductKey string
	DeviceName string
	// TenantID、ProductID 与 DeviceID 由 pk / dn 确定性派生（生产实现由 device 服务的认证接口返回）。
	TenantID  uuid.UUID
	ProductID uuid.UUID
	DeviceID  uuid.UUID
}

// ParseIdentity 解析 {pk}.{dn} 形式的 ClientId；格式不合法时 ok 为 false。
func ParseIdentity(clientID string) (Identity, bool) {
	pk, dn, ok := strings.Cut(clientID, ".")
	if !ok || !productKeyPattern.MatchString(pk) || !deviceNamePattern.MatchString(dn) {
		return Identity{}, false
	}
	tenant := uuid.NewSHA1(identityNamespace, []byte("tenant/"+pk))
	product := uuid.NewSHA1(identityNamespace, []byte("product/"+pk))
	return Identity{
		ClientID:   clientID,
		ProductKey: pk,
		DeviceName: dn,
		TenantID:   tenant,
		ProductID:  product,
		DeviceID:   uuid.NewSHA1(product, []byte(dn)),
	}, true
}

// TopicPrefix 返回该设备系统 Topic 的前缀 /sys/{pk}/{dn}/。
func (id Identity) TopicPrefix() string {
	return "/sys/" + id.ProductKey + "/" + id.DeviceName + "/"
}

// Allowed 判断设备能否发布或订阅 topic：原型只放行本设备的系统 Topic（含通配订阅）。
func (id Identity) Allowed(topic string) bool {
	return strings.HasPrefix(topic, id.TopicPrefix()) && len(topic) > len(id.TopicPrefix())
}
