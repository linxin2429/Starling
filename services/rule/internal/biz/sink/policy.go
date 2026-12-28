package sink

import (
	"bytes"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// Endpoint 是平台审批记录。每一条只适用于当前分组的单一协议、端点、出口和资源清单。
type Endpoint struct {
	Protocol, Host, VerificationID string
	Port                           int
	CIDRs, Resources               []string
	Verified                       bool
	DedupMode                      string
	DedupRetention                 time.Duration
}

// Route 将租户、分组、修订和出口绑定到同一份运维清单。
type Route struct {
	Group                    string
	Revision, PolicyRevision int64
	StreamCreatedNS          int64
	Endpoints                []Endpoint
	DenyCIDRs                []string
	Slots                    int
}

// Registry 按已认证租户定位唯一的当前路由。启动后只读。
type Registry map[string]Route

// Match 校验目标及所有候选代理，不允许把不同清单的授权拼接起来。
// 单纯存草稿可引用待验收端点。所有试连、发布、绑定和真实交付均需当前验收记录。
func (r Route) Match(d *Destination, draft bool) ([]Endpoint, error) {
	if err := d.Validate(); err != nil {
		return nil, err
	}
	hosts := append([]string{d.Host}, d.Brokers...)
	out := make([]Endpoint, 0, len(hosts))
	seen := make(map[string]bool, len(hosts))
	for _, host := range hosts {
		if seen[host] {
			return nil, ErrEndpoint
		}
		seen[host] = true
		t, ok := r.find(d, host)
		if !ok {
			return nil, ErrEndpoint
		}
		if !draft && !t.approves(d) {
			return nil, ErrUnverified
		}
		out = append(out, t)
	}
	return out, nil
}

func (r Route) find(d *Destination, host string) (Endpoint, bool) {
	for i := range r.Endpoints {
		t := &r.Endpoints[i]
		if t.Protocol == d.Protocol && t.Host == host && t.Port == d.Port && len(t.CIDRs) > 0 &&
			slices.Contains(t.Resources, d.Resource()) {
			return *t, true
		}
	}
	return Endpoint{}, false
}

// Credential 持有仅限一次尝试的秘密。数据层必须加密存储，不得记录。
type Credential struct {
	Scheme, Login             string
	SigningKey, Secret, Chain []byte
}

// Clear 在密钥离开本次受控使用范围时清理可写副本。
func (c *Credential) Clear() {
	clear(c.SigningKey)
	clear(c.Secret)
	clear(c.Chain)
	*c = Credential{}
}

// ValidFor 校验认证方式与目标协议匹配，禁止从其他身份或环境变量补全。
func (c *Credential) ValidFor(protocol string) bool {
	if !c.hasKey() {
		return false
	}
	return c.matches(protocol)
}

func (c *Credential) hasKey() bool {
	if len(c.SigningKey) < 32 || len(c.SigningKey) > 128 || bytes.Equal(c.SigningKey, c.Secret) ||
		len(bytes.Trim(c.SigningKey, "*")) == 0 || len(c.Secret) > 0 && len(bytes.Trim(c.Secret, "*")) == 0 {
		return false
	}
	return true
}

func (c *Credential) matches(protocol string) bool {
	switch c.Scheme {
	case "":
		return protocol == Webhook && c.empty()
	case "token":
		return slices.Contains([]string{Webhook, Elastic, Influx}, protocol) && c.validToken()
	case "certificate":
		return protocol == Kafka && c.validCert()
	case "access_key":
		return protocol == S3 && resourceName.MatchString(c.Login) && validSecret(c.Secret)
	case "account":
		return c.accountFor(protocol)
	default:
		return false
	}
}

func (c *Credential) accountFor(protocol string) bool {
	switch protocol {
	case Redis, MQTT, Rabbit, NATS, Postgres, MySQL, TDengine, ClickHouse, Elastic, Webhook:
		return c.Login != "" && len(c.Login) <= 256 && !strings.ContainsAny(c.Login, ":\x00\r\n") &&
			validSecret(c.Secret)
	default:
		return false
	}
}

func validSecret(v []byte) bool {
	return len(v) > 0 && len(v) <= 4096 && utf8.Valid(v) && !bytes.ContainsAny(v, "\x00\r\n")
}

func printable(v []byte) bool {
	for _, b := range v {
		if b < 33 || b > 126 {
			return false
		}
	}
	return true
}

func (c *Credential) empty() bool { return len(c.Secret) == 0 && c.Login == "" && len(c.Chain) == 0 }

func (c *Credential) validToken() bool {
	return len(c.Secret) > 0 && len(c.Secret) <= 4096 && printable(c.Secret)
}

func (c *Credential) validCert() bool {
	return len(c.Chain) > 0 && len(c.Chain) <= 16384 && len(c.Secret) > 0 && len(c.Secret) <= 8192
}

// SignsRequest 表示仅 HTTPS 原始请求需要在每次尝试前生成短期签名。
// 存储型签名在冻结时生成，S3 则使用其专用的协议身份。
func (d *Destination) SignsRequest() bool {
	switch d.Protocol {
	case Webhook, Elastic, ClickHouse, TDengine, Influx:
		return true
	default:
		return false
	}
}

// TransportFor 校验本次发出的最小传输身份，拒绝多余密钥或认证方式不兼容的响应。
func (c *Credential) TransportFor(d *Destination) bool {
	if d.SignsRequest() {
		return c.ValidFor(d.Protocol)
	}
	return len(c.SigningKey) == 0 && len(c.Secret) > 0 && len(bytes.Trim(c.Secret, "*")) > 0 && c.matches(d.Protocol)
}

func (e *Endpoint) approves(d *Destination) bool {
	if !e.Verified || e.VerificationID == "" || e.VerificationID != d.VerificationID {
		return false
	}
	return d.DedupMode == NoDedup || (e.DedupMode == d.DedupMode && d.DedupRetention <= e.DedupRetention)
}
