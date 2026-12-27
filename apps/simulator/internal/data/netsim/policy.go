// Package netsim 封装模拟器访问固定平台地址的出站策略和故障连接。
package netsim

import (
	"net/netip"
	"strings"

	"github.com/linxin2429/Starling/pkg/egress"
)

// Policy 只为显式配置的 IP 开放私网例外，DNS 返回的地址仍需经过 egress 解析及逐地址校验。
func Policy(host string) egress.PolicyConfig {
	if addr, err := netip.ParseAddr(host); err == nil {
		return egress.PolicyConfig{AllowCIDRs: []string{addr.Unmap().String()}}
	}
	if strings.EqualFold(host, "localhost") {
		return egress.PolicyConfig{AllowCIDRs: []string{"127.0.0.1", "::1"}}
	}
	return egress.PolicyConfig{}
}
