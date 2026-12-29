package devicesign

import "encoding/hex"

// ParseRegisterFields 解析 HTTPS 注册请求的 v、et、n、m、s，签名与随机串使用 MQTT 注册口令的规则。
// et 是 JSON 整数的十进制原文，范围为 1～2^53。调用方还须校验产品与设备名、过期窗口、去重并验签。
func ParseRegisterFields(v, et, nonce, m, s string) (Password, error) {
	p, err := parseFields(v, et, nonce, m, s, true)
	if err != nil {
		return Password{}, err
	}
	if et[0] == '0' || p.ExpireTime > 1<<53 {
		return Password{}, ErrMalformed
	}
	return p, nil
}

// RegisterSignature 返回转交给 device.AuthorizeDeviceRegistration 的 et 原文与小写十六进制签名。
// 仅注册口令可取。签名在到期前等同凭据，禁止持久化、记录日志或写入追踪。
func (p Password) RegisterSignature() (et, signature string, ok bool) {
	if !p.Register || p.et == "" || !validNonce(p.Nonce) {
		return "", "", false
	}
	return p.et, hex.EncodeToString(p.sig[:]), true
}
