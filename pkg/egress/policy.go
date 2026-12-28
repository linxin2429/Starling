// Package egress 是平台统一的出站访问库，防止 SSRF（SEC-02、SEC-70，详见 docs/standards/security.md §8）。
//
// 所有访问租户提供的地址或外部系统的出站请求（webhook、rule-sink、通知渠道、外部拉流、OIDC 发现等）
// 都必须经过本包：
//
//   - Policy：目标策略。默认禁止私网、回环、链路本地、CGNAT、云元数据、组播、IPv6 ULA 等地址，
//     支持 Allow / Deny 的 CIDR 与主机名单、端口白名单；
//   - ValidateURL：配置期校验（协议、凭据、非规范 IP 写法、主机名单、端口、DNS 解析结果）；
//   - Dialer：通用 TCP 拨号器，只连接被允许的 IP，并在 net.Dialer.Control 中按实际连接的 IP 再校验一次，
//     使 DNS rebinding 失效；供 Kafka / MQTT / AMQP / DB 等 sink 使用；
//   - Client：HTTP 客户端，逐跳校验重定向并限制次数，带超时、响应体上限与可选的出站代理，
//     不传播 baggage 与内部认证头；
//   - Sign / VerifySignature：webhook 的 HMAC-SHA256 签名头 X-Iot-Signature: t=…,v1=…。
package egress

import (
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
)

// BlockReason 是拒绝原因，作为指标 iot_egress_blocked_total 的 reason 标签（低基数）。
type BlockReason string

// 拒绝原因。
const (
	ReasonScheme        BlockReason = "scheme"         // 不支持的协议
	ReasonCredentials   BlockReason = "credentials"    // URL 中带用户名或口令
	ReasonAmbiguousIP   BlockReason = "ambiguous_ip"   // 十进制 / 八进制 / 十六进制等非规范 IPv4 写法
	ReasonHost          BlockReason = "host"           // 主机名被名单禁止或不在白名单中
	ReasonPort          BlockReason = "port"           // 端口不在白名单中或非法
	ReasonAddress       BlockReason = "address"        // IP 地址被禁止（内网、保留、元数据等）
	ReasonNetwork       BlockReason = "network"        // 不支持的网络类型（仅允许 TCP）
	ReasonRedirectLimit BlockReason = "redirect_limit" // 重定向次数超过上限
)

// ErrBlocked 是所有策略拒绝错误的哨兵，用 errors.Is(err, ErrBlocked) 判断。
var ErrBlocked = errors.New("egress: 目标被出站策略禁止")

// BlockedError 描述一次被策略拒绝的出站访问。
type BlockedError struct {
	// Reason 为拒绝原因。
	Reason BlockReason
	// Target 为被拒绝的对象（主机、地址或 URL 中的相关部分），不含凭据。
	Target string
}

// Error 实现 error 接口。
func (e *BlockedError) Error() string {
	return fmt.Sprintf("egress: 目标被出站策略禁止（%s）: %s", e.Reason, e.Target)
}

// Is 使 errors.Is(err, ErrBlocked) 成立。
func (e *BlockedError) Is(target error) bool { return target == ErrBlocked }

func blocked(reason BlockReason, target string) error {
	return &BlockedError{Reason: reason, Target: target}
}

// ReasonOf 返回错误链中的拒绝原因；不是策略拒绝时返回空字符串。
func ReasonOf(err error) BlockReason {
	var be *BlockedError
	if errors.As(err, &be) {
		return be.Reason
	}
	return ""
}

// PolicyConfig 是出站目标策略的配置。
type PolicyConfig struct {
	// Targets 非空时启用严格模式：按域名、端口和全部解析地址联合收窄，禁用代理与重定向。
	Targets []Target `koanf:"targets"`
	// AllowCIDRs 显式放行的网段或单个 IP（可放行默认禁止的私网，例如私有化部署的接收端）。
	// 云元数据等硬禁止地址（见 hardBlocked）不能被放行；/0 网段视为误配置而拒绝。
	AllowCIDRs []string `koanf:"allow_cidrs"`
	// DenyCIDRs 额外禁止的网段或单个 IP（如平台自身的公网出口、内部服务网段），优先级最高。
	DenyCIDRs []string `koanf:"deny_cidrs"`
	// AllowHosts 非空时进入白名单模式，只允许这些主机名（支持 *.example.com 匹配子域名）。
	AllowHosts []string `koanf:"allow_hosts"`
	// DenyHosts 禁止的主机名（支持 *.example.com），优先于 AllowHosts。
	DenyHosts []string `koanf:"deny_hosts"`
	// AllowedPorts 非空时只允许这些目标端口。
	AllowedPorts []int `koanf:"allowed_ports"`
}

// Policy 是编译后的出站目标策略，可并发使用。
type Policy struct {
	targets    map[targetKey][]netip.Prefix
	allow      []netip.Prefix
	deny       []netip.Prefix
	allowHosts []string
	denyHosts  []string
	ports      []uint16
}

// hardBlocked 是任何 AllowCIDRs 都不能放行的地址（云厂商元数据与平台虚拟地址），只有 DenyCIDRs 可以继续追加。
// 运维为放行私有化部署的接收端配置较宽的网段（例如 169.254.0.0/16）时，元数据服务仍然不可达。
var hardBlocked = mustPrefixes(
	"169.254.169.254/32", // AWS / GCP / Azure / 华为云 / Oracle 等实例元数据
	"169.254.170.2/32",   // AWS ECS 任务元数据
	"169.254.0.23/32",    // 腾讯云元数据（metadata.tencentyun.com）
	"100.100.100.200/32", // 阿里云元数据
	"192.0.0.192/32",     // Oracle 云元数据
	"168.63.129.16/32",   // Azure WireServer
	"fd00:ec2::254/128",  // AWS IPv6 实例元数据
)

// globalUnicast6 是 IPv6 全球单播地址空间；其余 IPv6 地址（::/8 中的各类保留与转换地址、ULA、链路本地、组播等）
// 默认一律禁止，2000::/3 内的特殊用途网段再由 defaultBlocked 逐个列出。
var globalUnicast6 = netip.MustParsePrefix("2000::/3")

// defaultBlocked 是默认禁止的网段：非公网单播地址，以及嵌入 IPv4 的 IPv6 过渡地址
// （NAT64、6to4、Teredo、IPv4-compatible、SIIT，可借此访问内网 IPv4）。
// 2000::/3 以外的 IPv6 地址已由 globalUnicast6 规则整体禁止，这里列出只为说明与便于 AllowCIDRs 对照。
var defaultBlocked = mustPrefixes(
	// IPv4
	"0.0.0.0/8",        // 「本网络」，含 0.0.0.0（在 Linux 上等价于回环）
	"10.0.0.0/8",       // 私网
	"100.64.0.0/10",    // CGNAT（含阿里云元数据 100.100.100.200）
	"127.0.0.0/8",      // 回环
	"169.254.0.0/16",   // 链路本地（含 AWS / GCP / Azure / 华为云 / 腾讯云元数据地址）
	"172.16.0.0/12",    // 私网
	"192.0.0.0/24",     // IETF 协议分配（含 Oracle 云元数据 192.0.0.192）
	"192.0.2.0/24",     // TEST-NET-1
	"192.88.99.0/24",   // 6to4 中继任播（已废弃）
	"192.168.0.0/16",   // 私网
	"198.18.0.0/15",    // 基准测试
	"198.51.100.0/24",  // TEST-NET-2
	"203.0.113.0/24",   // TEST-NET-3
	"224.0.0.0/4",      // 组播
	"240.0.0.0/4",      // 保留（含广播 255.255.255.255）
	"168.63.129.16/32", // Azure 平台虚拟地址（WireServer），属于公网段
	// IPv6
	"::/128",          // 未指定地址
	"::1/128",         // 回环
	"::/96",           // IPv4-compatible（已废弃）
	"::ffff:0:0:0/96", // IPv4-translated（SIIT / NAT46，形如 ::ffff:0:7f00:1）
	"64:ff9b::/96",    // NAT64 知名前缀
	"64:ff9b:1::/48",  // NAT64 本地前缀
	"100::/64",        // 丢弃前缀
	"2001::/23",       // IETF 协议分配（含 Teredo 2001::/32）
	"2001:db8::/32",   // 文档
	"2002::/16",       // 6to4
	"3fff::/20",       // 文档
	"5f00::/16",       // SRv6 SID
	"fc00::/7",        // ULA（含 AWS IPv6 元数据 fd00:ec2::254）
	"fe80::/10",       // 链路本地
	"fec0::/10",       // 站点本地（已废弃）
	"ff00::/8",        // 组播
)

func mustPrefixes(ss ...string) []netip.Prefix {
	out, err := parsePrefixes(ss)
	if err != nil {
		panic(err)
	}
	return out
}

// parsePrefixes 解析网段，单个 IP 视为 /32 或 /128；IPv4-mapped 网段规范化为 IPv4 网段。
func parsePrefixes(ss []string) ([]netip.Prefix, error) {
	out := make([]netip.Prefix, 0, len(ss))
	for _, s := range ss {
		s = strings.TrimSpace(s)
		var p netip.Prefix
		if strings.Contains(s, "/") {
			var err error
			if p, err = netip.ParsePrefix(s); err != nil {
				return nil, fmt.Errorf("egress: 网段 %q 非法: %w", s, err)
			}
		} else {
			a, err := netip.ParseAddr(s)
			if err != nil {
				return nil, fmt.Errorf("egress: 地址 %q 非法: %w", s, err)
			}
			a = a.WithZone("")
			p = netip.PrefixFrom(a, a.BitLen())
		}
		if p.Addr().Is4In6() && p.Bits() >= 96 {
			p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

// NewPolicy 编译策略配置。
func NewPolicy(cfg PolicyConfig) (*Policy, error) {
	allow, err := parsePrefixes(cfg.AllowCIDRs)
	if err != nil {
		return nil, err
	}
	for _, a := range allow {
		if a.Bits() == 0 {
			return nil, fmt.Errorf("egress: allow_cidrs 不允许 /0 网段 %s（等同于关闭出站防护）", a)
		}
	}
	deny, err := parsePrefixes(cfg.DenyCIDRs)
	if err != nil {
		return nil, err
	}
	allowHosts, err := parseHostPatterns(cfg.AllowHosts)
	if err != nil {
		return nil, err
	}
	denyHosts, err := parseHostPatterns(cfg.DenyHosts)
	if err != nil {
		return nil, err
	}
	ports := make([]uint16, 0, len(cfg.AllowedPorts))
	for _, p := range cfg.AllowedPorts {
		if p < 1 || p > 65535 {
			return nil, fmt.Errorf("egress: 端口 %d 非法", p)
		}
		ports = append(ports, uint16(p))
	}
	p := &Policy{allow: allow, deny: deny, allowHosts: allowHosts, denyHosts: denyHosts, ports: ports}
	if err := p.setTargets(cfg.Targets); err != nil {
		return nil, err
	}
	return p, nil
}

// DefaultPolicy 返回只包含默认禁止规则的策略。
func DefaultPolicy() *Policy { return &Policy{} }

// CheckAddr 校验 IP 地址：先还原 IPv4-mapped 并去掉 zone，再依次匹配 Deny 名单、硬禁止地址、Allow 名单、
// 默认禁止网段；IPv6 默认只允许全球单播 2000::/3。
func (p *Policy) CheckAddr(a netip.Addr) error {
	if !a.IsValid() {
		return blocked(ReasonAddress, "invalid")
	}
	a = a.Unmap().WithZone("")
	switch {
	case containsAddr(p.deny, a), containsAddr(hardBlocked, a):
		return blocked(ReasonAddress, a.String())
	case containsAddr(p.allow, a):
		return nil
	case containsAddr(defaultBlocked, a), a.Is6() && !globalUnicast6.Contains(a):
		return blocked(ReasonAddress, a.String())
	default:
		return nil
	}
}

func containsAddr(prefixes []netip.Prefix, a netip.Addr) bool {
	return slices.ContainsFunc(prefixes, func(p netip.Prefix) bool { return p.Contains(a) })
}

// CheckPort 校验目标端口。
func (p *Policy) CheckPort(port int) error {
	if port < 1 || port > 65535 {
		return blocked(ReasonPort, fmt.Sprint(port))
	}
	if len(p.ports) > 0 && !slices.Contains(p.ports, uint16(port)) {
		return blocked(ReasonPort, fmt.Sprint(port))
	}
	return nil
}

// CheckHost 校验主机（主机名或 IP 字面量）：
// 非规范 IPv4 写法一律拒绝；IP 字面量按 CheckAddr 校验；主机名按 localhost 规则与 Deny / Allow 名单校验。
func (p *Policy) CheckHost(host string) error {
	if p.strict() {
		return p.checkFixedHost(host)
	}
	if host == "" {
		return blocked(ReasonHost, "empty")
	}
	if a, err := netip.ParseAddr(host); err == nil {
		if err := p.checkHostLists(a.String()); err != nil {
			return err
		}
		return p.CheckAddr(a)
	}
	name := normalizeHost(host)
	if endsInNumber(name) {
		return blocked(ReasonAmbiguousIP, host)
	}
	if name == "localhost" || strings.HasSuffix(name, ".localhost") {
		return blocked(ReasonHost, name)
	}
	return p.checkHostLists(name)
}

func (p *Policy) checkHostLists(name string) error {
	if matchHost(p.denyHosts, name) {
		return blocked(ReasonHost, name)
	}
	if len(p.allowHosts) > 0 && !matchHost(p.allowHosts, name) {
		return blocked(ReasonHost, name)
	}
	return nil
}

func normalizeHost(h string) string { return strings.TrimSuffix(strings.ToLower(h), ".") }

// endsInNumber 判断主机名最后一段是否为数字（十进制、0 开头的八进制、0x 开头的十六进制）。
// 合法 DNS 主机名的顶级域不会是纯数字，这类写法只会被当作 IPv4 解析（WHATWG URL「ends in a number」规则），
// 例如 2130706433、0177.0.0.1、0x7f.1、127.1，在不同解析器中含义不一致，统一拒绝。
func endsInNumber(name string) bool {
	last := name[strings.LastIndexByte(name, '.')+1:]
	if last == "" {
		return false
	}
	if rest, ok := strings.CutPrefix(last, "0x"); ok {
		return strings.Trim(rest, "0123456789abcdef") == ""
	}
	return strings.Trim(last, "0123456789") == ""
}

func parseHostPatterns(ss []string) ([]string, error) {
	out := make([]string, 0, len(ss))
	for _, s := range ss {
		h := normalizeHost(strings.TrimSpace(s))
		bare := strings.TrimPrefix(h, "*.")
		if bare == "" || strings.ContainsAny(bare, "*/:@ ") {
			return nil, fmt.Errorf("egress: 主机名模式 %q 非法", s)
		}
		out = append(out, h)
	}
	return out, nil
}

// matchHost 判断主机名是否命中模式：精确匹配，或 *.example.com 匹配任意层级的子域名（不含 example.com 本身）。
func matchHost(patterns []string, name string) bool {
	return slices.ContainsFunc(patterns, func(p string) bool {
		if suffix, ok := strings.CutPrefix(p, "*"); ok {
			return strings.HasSuffix(name, suffix)
		}
		return p == name
	})
}
