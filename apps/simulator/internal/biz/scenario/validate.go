package scenario

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"time"
)

// 防止有误的配置造成计数溢出。覆盖百万设备和十万条/秒的集群场景。
const maxScale = math.MaxInt32

type problems []error

func (p *problems) check(ok bool, format string, args ...any) {
	if !ok {
		*p = append(*p, fmt.Errorf(format, args...))
	}
}

func (s *Scenario) validate() error {
	var p problems
	p.check(s.Version == 1, "version 须为 1")
	p.check(ValidName(s.Name), "name 格式错误")
	p.check(s.Seed != nil, "缺少 seed")
	p.check(s.Connect.Rate > 0 && s.Connect.Rate <= maxScale, "connect.rate 须为正整数")
	p.check(s.Connect.Margin >= 0, "connect.margin 不能为负")
	p.check(len(s.Targets) > 0 && len(s.Targets) <= 16, "targets 须有 1～16 个接入地址")
	p.check(len(s.Tenants) > 0 && len(s.Tenants) <= 16, "tenants 须有 1～16 个账号")
	for i, v := range s.Tenants {
		p.check(ValidAlias(v) && !slices.Contains(s.Tenants[:i], v), "tenants[%d] 非法或重复", i)
	}
	s.validateLoad(&p)
	groups := s.validateGroups(&p)
	phases := s.validatePhases(&p)
	s.validateSampling(&p)
	s.validateActions(&p, groups, phases)
	s.validateEndpoints(&p)
	s.validateRequirements(&p)
	return errors.Join(p...)
}

func (s *Scenario) validateLoad(p *problems) {
	l, d := s.Load, s.Downlink
	p.check(l.Rate >= 0 && l.Rate <= maxScale, "load.rate 须为非负整数")
	p.check(l.Rate == 0 && l.Mix == (Mix{}) || l.Mix.valid(), "load.mix 各项须在 0～100，合计 100")
	p.check(l.Offline == "skip" || l.Offline == "buffer", "load.offline 应为 skip 或 buffer")
	p.check(ratio(l.ExtRatio), "load.ext_ratio 取值应在 0～1")
	b := l.Batch
	p.check(b.EventPoints >= 0 && b.EventPoints <= 255 && b.TimeGroups >= 0 && b.TimeGroups <= 255 &&
		b.EventPoints+b.TimeGroups > 0, "load.batch 时间组数和事件数非法")
	p.check(d.Rate >= 0 && d.Rate <= maxScale, "downlink.rate 须为非负整数")
	p.check(d.Rate == 0 && d.Mix == (CommandMix{}) ||
		percent(d.Mix.PropertySet, d.Mix.ServiceAsync, d.Mix.ServiceSync), "downlink.mix 各项须在 0～100，合计 100")
	p.check(d.TTL >= 10*time.Second && d.TTL <= 7*24*time.Hour, "downlink.ttl 应在 10s～168h")
	p.check(d.SyncTimeout >= time.Second && d.SyncTimeout <= 30*time.Second, "downlink.sync_timeout 应在 1s～30s")
}

func ratio(v float64) bool { return v >= 0 && v <= 1 }

func percent(items ...int) bool {
	sum := 0
	for _, v := range items {
		if v < 0 || v > 100 {
			return false
		}
		sum += v
	}
	return sum == 100
}

func (m Mix) valid() bool { return percent(m.Property, m.Event, m.Batch, m.Reply) }

// Width 是一个完整属性组的标量属性数，含 seq。
func Width(profile string) int {
	switch profile {
	case "json2":
		return 2
	case "json4", "raw4":
		return 4
	case "json8":
		return 8
	case "json16":
		return 16
	case "json32":
		return 32
	default:
		return 0
	}
}

func (s *Scenario) validateGroups(p *problems) map[string]*Group {
	groups := map[string]*Group{}
	products := map[[2]string]string{}
	p.check(len(s.Groups) > 0 && len(s.Groups) <= 16, "groups 须有 1～16 个分组")
	n := 0
	for i := range s.Groups {
		g := &s.Groups[i]
		p.check(ValidName(g.Name) && groups[g.Name] == nil, "groups[%d].name 非法或重复", i)
		groups[g.Name] = g
		g.validate(p, s)
		if g.Count > 0 && g.Count <= maxScale {
			n += g.Count
		}
		for _, alias := range s.Tenants {
			if g.Tenant != "" && g.Tenant != alias {
				continue
			}
			key := [2]string{alias, g.Product}
			p.check(products[key] == "" || products[key] == g.Profile, "租户 %s 的产品 %s 绑定多个 profile", alias, g.Product)
			products[key] = g.Profile
		}
	}
	p.check(n <= maxScale, "设备总数过大")
	return groups
}

func (g *Group) validate(p *problems, s *Scenario) {
	g.Auth = cmp.Or(g.Auth, "secret")
	g.Product = cmp.Or(g.Product, g.Profile)
	g.MQTT = cmp.Or(g.MQTT, "5")
	if g.Mix == nil {
		g.Mix = &s.Load.Mix
	}
	if g.Weight == nil {
		g.Weight = new(1)
	}
	if n := g.ColumnSets; n != nil {
		p.check(*n >= 2 && *n <= 5 && g.Profile == "json8" && g.Mix.Property == 100,
			"%s.column_sets 须为 2～5，仅限 json8 纯属性分组", g.Name)
	}
	b := s.Load.Batch
	p.check(g.Count > 0 && g.Count <= maxScale, "%s.count 须为正整数", g.Name)
	p.check(g.Tenant == "" || slices.Contains(s.Tenants, g.Tenant), "%s.tenant 未登记", g.Name)
	p.check(g.MQTT == "5" || g.MQTT == "3.1.1", "%s.mqtt 非法", g.Name)
	p.check(g.Auth == "secret" || g.Auth == "x509", "%s.auth 非法", g.Name)
	p.check(Width(g.Profile) > 0, "%s.profile 未定义", g.Name)
	p.check(ValidName(g.Product), "%s.product 非法", g.Name)
	p.check(*g.Weight >= 1 && *g.Weight <= 10, "%s.weight 应在 1～10", g.Name)
	p.check(ratio(g.Lost.StayOfflineRatio), "%s.stay_offline_ratio 应在 0～1", g.Name)
	p.check(s.Load.Rate == 0 && *g.Mix == (Mix{}) || g.Mix.valid(), "%s.mix 非法", g.Name)
	p.check(g.Mix.Batch == 0 || Width(g.Profile)*b.TimeGroups+b.EventPoints <= 500, "%s 批量数据点超过 500", g.Name)
}

func (s *Scenario) validateEndpoints(p *problems) {
	cert := slices.ContainsFunc(s.Groups, func(g Group) bool { return g.Auth == "x509" })
	for i, addr := range s.Targets {
		u, err := url.Parse(addr)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			p.check(false, "targets[%d] 非法", i)
			continue
		}
		port, err := strconv.ParseUint(u.Port(), 10, 16)
		p.check(err == nil && port > 0, "targets[%d] 缺少有效端口", i)
		ws := u.Scheme == "ws" || u.Scheme == "wss"
		p.check(ws || u.Scheme == "tcp" || u.Scheme == "tls", "targets[%d] 协议非法", i)
		p.check(u.Path == "" || ws && u.Path == "/mqtt", "targets[%d] 路径非法", i)
		p.check(!cert || u.Scheme == "tls" || u.Scheme == "wss", "targets[%d] 证书认证需要 TLS", i)
	}
}

func (s *Scenario) validateRequirements(p *problems) {
	for _, list := range [][][]string{s.ScriptPools.Same, s.ScriptPools.Different} {
		for _, pair := range list {
			p.check(len(pair) == 2 && pair[0] != pair[1] && slices.Contains(s.Tenants, pair[0]) &&
				slices.Contains(s.Tenants, pair[1]), "script_pools 必须含两个不同的已登记租户")
		}
	}
}

// CheckAccess 核对传输和脚本池限制。accounts 包含全部可用账号及其所在池。
func (s *Scenario) CheckAccess(accounts map[string]string, allowPlain bool) error {
	var p problems
	for _, alias := range s.Tenants {
		_, ok := accounts[alias]
		p.check(ok, "未配置租户 %q", alias)
	}
	for _, v := range s.Targets {
		u, err := url.Parse(v)
		if err != nil {
			return errors.New("接入地址非法")
		}
		ip, _ := netip.ParseAddr(u.Hostname())
		secure := u.Scheme == "tls" || u.Scheme == "wss"
		p.check(secure || allowPlain || ip.IsLoopback() || u.Hostname() == "localhost", "向非回环地址明文连接须显式允许")
	}
	for same, list := range map[bool][][]string{true: s.ScriptPools.Same, false: s.ScriptPools.Different} {
		for _, pair := range list {
			a, b := accounts[pair[0]], accounts[pair[1]]
			p.check(a != "" && b != "" && (a == b) == same, "租户 %s、%s 的脚本池不符合要求", pair[0], pair[1])
		}
	}
	return errors.Join(p...)
}
