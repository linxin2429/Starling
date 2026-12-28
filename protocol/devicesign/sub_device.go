package devicesign

import (
	"encoding/json/jsontext"
	"encoding/json/v2"

	"github.com/linxin2429/Starling/protocol/identity"
)

// SubDevice 是子设备身份和解析后的签名。仅身份可回写到拓扑或上下线应答。
type SubDevice struct {
	// ProductKey 是子设备所属产品的 Key。
	ProductKey string `json:"productKey"`
	// DeviceName 是产品内的设备名称。
	DeviceName string `json:"deviceName"`
	// Password 是待校验的口令。无需签名的操作中为零值。
	Password Password `json:"-"`
}

// ParseSubDevice 解析 topo/add、combine/login 共用的 JSON 签名对象（设备协议 §9.2、§9.4）。
// 只核对身份和签名格式。调用方仍须按产品配置检查有效期，并以子设备的 ClientId 同时作为
// clientID 和 username 调用 Verify。失败时不返回可能包含凭据的 JSON 错误。
func ParseSubDevice(data []byte) (SubDevice, error) {
	var obj struct {
		ProductKey string         `json:"productKey"`
		DeviceName string         `json:"deviceName"`
		ClientID   string         `json:"clientId"`
		Version    string         `json:"v"`
		ExpireTime jsontext.Value `json:"et"`
		Method     string         `json:"m"`
		Signature  string         `json:"s"`
	}
	if err := json.Unmarshal(data, &obj); err != nil {
		return SubDevice{}, ErrMalformed
	}
	pk, dn, err := identity.ParseClientID(obj.ClientID)
	if err != nil || pk != obj.ProductKey || dn != obj.DeviceName {
		return SubDevice{}, ErrMalformed
	}
	// 保留整数 et 的原文。禁止引号、指数记法和小数，避免重编码导致签名串变化。
	p, err := parseFields(obj.Version, string(obj.ExpireTime), "", obj.Method, obj.Signature, false)
	if err != nil {
		return SubDevice{}, err
	}
	if p.ExpireTime == 0 {
		return SubDevice{}, ErrMalformed
	}
	return SubDevice{ProductKey: pk, DeviceName: dn, Password: p}, nil
}
