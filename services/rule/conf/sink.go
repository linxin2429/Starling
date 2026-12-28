package conf

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// Sink 只允许 eval 指定多个分组，外发工作进程只能持有本组清单。
type Sink struct {
	// SinkRoute 是单一分组的兼容配置。
	SinkRoute `koanf:",squash"`
	// Routes 是 eval 多分组路由，不能与单一分组的租户清单混用。
	Routes []SinkRoute `koanf:"routes"`
	// Bindings 是部署层声明的组与租户关系，用于交叉验证挂载的路由配置。
	Bindings string `koanf:"bindings"`
	// Repairs 只接受运维审批过的逐条指针补发，默认空。
	Repairs []sink.Repair `koanf:"repairs"`
}

// SinkRoute 把流、PG 登录名、租户和出站授权绑定到同一分组。
type SinkRoute struct {
	// Group 是规则组名，同时参与构造 PG 登录名、服务身份和 durable 名。
	Group string `koanf:"group"`
	// Tenants 是本组允许处理的租户 UUID。
	Tenants []string `koanf:"tenants"`
	// RouteRevision 是运维迁组时递增的路由修订。
	RouteRevision int64 `koanf:"route_revision"`
	// PolicyRevision 是每次变更出口或协议白名单时递增的策略修订。
	PolicyRevision int64 `koanf:"policy_revision"`
	// Slots 是本组可用的目标槽数。按租户划分，停用未删的目标继续占用。
	Slots int `koanf:"slots"`
	// Endpoints 是允许的精确端点与资源。空数组关闭全部出站。
	Endpoints []SinkEndpoint `koanf:"endpoints"`
	// DenyCIDRs 额外禁止访问本集群与平台自身地址。
	DenyCIDRs []string `koanf:"deny_cidrs"`
}

// SinkEndpoint 限定一种协议、一个主机端口和一组允许的固定资源键。
type SinkEndpoint struct {
	// Protocol 是协议登记名。
	Protocol string `koanf:"protocol"`
	// Host 是规范化小写 ASCII 域名，禁止 IP 字面量、单标签或通配符。
	Host string `koanf:"host"`
	// Port 是协议登记的 TLS 端口。
	Port int `koanf:"port"`
	// CIDRs 是允许的公网解析结果，不能放宽默认保留地址规则。
	CIDRs []string `koanf:"cidrs"`
	// Resources 是平台审批的固定路径、表、主题等资源键。
	Resources []string `koanf:"resources"`
	// Verified 仅在该端点协议实测通过后显式启用。
	Verified bool `koanf:"verified"`
	// VerificationID 是当前证据批次，启用后必须与目标配置一致。
	VerificationID string `koanf:"verification_id"`
	// DedupMode 和 DedupRetention 固化接收方实测的去重保证，默认无。
	DedupMode      string        `koanf:"dedup_mode"`
	DedupRetention time.Duration `koanf:"dedup_retention"`
}

func defaultSink() Sink {
	return Sink{SinkRoute: SinkRoute{Group: "default", RouteRevision: 1, PolicyRevision: 1, Slots: 16}}
}

func (s Sink) validate(unit string) error {
	_, err := s.Registry(unit)
	return err
}

// Registry 在启动时创建只读清单。不配置任何路由的 eval 可以启动，但任何外部目标均不可用。
func (s Sink) Registry(unit string) (sink.Registry, error) {
	routes, err := s.configured(unit)
	if err != nil {
		return nil, err
	}
	if len(s.Repairs) > 64 || len(s.Repairs) > 0 && unit != "eval" {
		return nil, errors.New("rule: 出站修复任务只允许在 eval 一次配置至多 64 项")
	}
	seen := map[string]bool{}
	for i := range s.Repairs {
		approval := &s.Repairs[i]
		if seen[approval.ApprovalID] || !approval.Valid(routes[approval.Tenant]) {
			return nil, errors.New("rule: 出站修复审批重复或缺少独立核验证据")
		}
		seen[approval.ApprovalID] = true
	}
	return routes, nil
}

func (s Sink) configured(unit string) (sink.Registry, error) {
	if s.Bindings != "" {
		expected, err := s.bindings(unit)
		if err != nil {
			return nil, err
		}
		if len(s.Routes) == 0 && len(s.Tenants) == 0 && len(s.Endpoints) == 0 {
			return expected, nil
		}
		actual, err := s.registry(unit)
		if err != nil {
			return nil, err
		}
		if len(actual) != len(expected) {
			return nil, errors.New("rule: 部署租户与路由清单不一致")
		}
		for tenant, r := range expected {
			if actual[tenant].Group != r.Group {
				return nil, errors.New("rule: 部署分组与路由清单不一致")
			}
		}
		return actual, nil
	}
	return s.registry(unit)
}

func (s Sink) bindings(unit string) (sink.Registry, error) {
	var routes []SinkRoute
	for group := range strings.SplitSeq(s.Bindings, ";") {
		name, tenants, ok := strings.Cut(group, "=")
		if !ok || name == "" || tenants == "" || unit == "sink" && name != s.Group {
			return nil, errors.New("rule: 无效的出站部署清单")
		}
		r := s.SinkRoute
		r.Group = name
		r.Tenants = strings.Split(tenants, ",")
		r.Endpoints = nil
		r.Slots = cmp.Or(r.Slots, 16)
		if len(s.Routes) > 0 {
			r.Slots = 256
		}
		routes = append(routes, r)
	}
	return Sink{Routes: routes}.registry("eval")
}

func (s Sink) registry(unit string) (sink.Registry, error) {
	out := make(sink.Registry)
	routes := s.Routes
	switch {
	case len(routes) > 0:
		if unit != "eval" || len(s.Tenants) > 0 || len(s.Endpoints) > 0 {
			return nil, errors.New("rule: 只有 eval 可以单独配置 sink.routes")
		}
	case unit == "eval" && len(s.Tenants) == 0 && len(s.Endpoints) == 0:
		return out, nil
	default:
		routes = []SinkRoute{s.SinkRoute}
	}
	seen := map[string]bool{}
	for _, r := range routes {
		if !mq.ValidSinkGroup(r.Group) || seen[r.Group] || r.RouteRevision <= 0 || r.PolicyRevision <= 0 {
			return nil, errors.New("rule: 出站组名、路由修订或策略修订无效")
		}
		seen[r.Group] = true
		if err := r.assign(out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (r SinkRoute) assign(out sink.Registry) error {
	endpoints := make([]sink.Endpoint, 0, len(r.Endpoints))
	seen := map[[2]string]bool{}
	for i := range r.Endpoints {
		e := &r.Endpoints[i]
		key := [2]string{e.Protocol, e.Host}
		if seen[key] {
			return errors.New("rule: 同一出站组中协议与主机不能重复")
		}
		seen[key] = true
		item, err := e.endpoint(r.DenyCIDRs)
		if err != nil {
			return err
		}
		endpoints = append(endpoints, item)
	}
	slots := cmp.Or(r.Slots, 16)
	if len(r.Tenants) == 0 || slots < len(r.Tenants) || slots > 256 {
		return errors.New("rule: 出站组租户清单或槽位不足")
	}
	r.Tenants = slices.Clone(r.Tenants)
	slices.Sort(r.Tenants)
	for i, raw := range r.Tenants {
		id, err := uuid.Parse(raw)
		if err != nil || id == uuid.Nil() || id.String() != raw || out[raw].Group != "" {
			return errors.New("rule: 出站租户标识无效或重复")
		}
		quota := slots / len(r.Tenants)
		if i < slots%len(r.Tenants) {
			quota++
		}
		out[raw] = sink.Route{
			Group: r.Group, Revision: r.RouteRevision, PolicyRevision: r.PolicyRevision,
			Endpoints: endpoints, DenyCIDRs: slices.Clone(r.DenyCIDRs), Slots: quota,
		}
	}
	return nil
}

func (e SinkEndpoint) endpoint(deny []string) (sink.Endpoint, error) {
	if e.Port <= 0 || e.Port != sink.PortFor(e.Protocol) || len(e.Resources) == 0 ||
		e.Verified && strings.TrimSpace(e.VerificationID) == "" {
		return sink.Endpoint{}, errors.New("rule: 出站协议、端口、资源或验收依据缺失")
	}
	mode := cmp.Or(e.DedupMode, sink.NoDedup)
	capability := sink.Destination{
		Protocol: e.Protocol, VerificationID: e.VerificationID, DedupMode: mode,
		DedupRetention: e.DedupRetention,
	}
	if (e.Verified || mode != sink.NoDedup || e.DedupRetention != 0) && !capability.ValidDedup() {
		return sink.Endpoint{}, errors.New("rule: 去重能力或期限不符合目标协议")
	}
	_, err := egress.NewPolicy(egress.PolicyConfig{
		AllowedPorts: []int{e.Port}, DenyCIDRs: deny,
		Targets: []egress.Target{{Host: e.Host, Port: e.Port, CIDRs: e.CIDRs}},
	})
	if err != nil {
		return sink.Endpoint{}, fmt.Errorf("rule: 出站组静态策略校验失败: %w", err)
	}
	return sink.Endpoint{
		Protocol: e.Protocol, Host: e.Host, Port: e.Port, CIDRs: slices.Clone(e.CIDRs),
		Resources: slices.Clone(e.Resources), Verified: e.Verified, VerificationID: e.VerificationID,
		DedupMode: mode, DedupRetention: e.DedupRetention,
	}, nil
}
