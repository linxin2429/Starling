package egress

import (
	"errors"
	"fmt"
	"net/netip"
	"strings"
)

// Target 是运维批准的精确目标，三者须同时满足。CIDRs 只能缩小默认允许的公网地址集合。
type Target struct {
	Host  string   `koanf:"host"`
	Port  int      `koanf:"port"`
	CIDRs []string `koanf:"cidrs"`
}

type targetKey struct {
	host string
	port int
}

// CheckFQDN 只接受规范的小写 ASCII 域名，不允许通配符、单标签名和地址字面量。
func CheckFQDN(host string) error {
	if len(host) > 253 || !strings.Contains(host, ".") || endsInNumber(host) {
		return blocked(ReasonHost, host)
	}
	for part := range strings.SplitSeq(host, ".") {
		if part == "" || len(part) > 63 || part[0] == '-' || part[len(part)-1] == '-' {
			return blocked(ReasonHost, host)
		}
		for _, c := range part {
			if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
				return blocked(ReasonHost, host)
			}
		}
	}
	return nil
}

func (p *Policy) setTargets(targets []Target) error {
	if len(targets) == 0 {
		return nil
	}
	if len(p.allow) > 0 {
		return errors.New("egress: 固定目标名单不能同时配置 allow_cidrs")
	}
	rules := make(map[targetKey][]netip.Prefix, len(targets))
	for _, t := range targets {
		if err := CheckFQDN(t.Host); err != nil {
			return err
		}
		if err := p.CheckHost(t.Host); err != nil {
			return err
		}
		if err := p.CheckPort(t.Port); err != nil {
			return err
		}
		key := targetKey{t.Host, t.Port}
		if len(t.CIDRs) == 0 || rules[key] != nil {
			return fmt.Errorf("egress: 固定目标 %s:%d 未指定网段或重复", t.Host, t.Port)
		}
		nets, err := parsePrefixes(t.CIDRs)
		if err != nil {
			return err
		}
		for _, n := range nets {
			if n.Bits() == 0 {
				return errors.New("egress: 固定目标不允许 /0 网段")
			}
		}
		rules[key] = nets
	}
	p.targets = rules
	return nil
}

func (p *Policy) strict() bool { return len(p.targets) > 0 }

// CheckTarget 按协议已确定的域名和端口整体匹配，不能把两条规则拆开组合。
func (p *Policy) CheckTarget(host string, port int) error {
	if err := p.CheckPort(port); err != nil {
		return err
	}
	if err := p.CheckHost(host); err != nil {
		return err
	}
	if p.strict() && p.targets[targetKey{host, port}] == nil {
		return blocked(ReasonHost, host)
	}
	return nil
}

func (p *Policy) checkCandidate(host string, port int, a netip.Addr) error {
	if err := p.CheckAddr(a); err != nil {
		return err
	}
	if p.strict() && (a.Zone() != "" || !containsAddr(p.targets[targetKey{host, port}], a.Unmap())) {
		return blocked(ReasonAddress, a.String())
	}
	return nil
}

// 规则在装载时已校验 CheckHost 的常规拒绝条件。
func (p *Policy) checkFixedHost(host string) error {
	for key := range p.targets {
		if host == key.host {
			return nil
		}
	}
	return blocked(ReasonHost, host)
}
