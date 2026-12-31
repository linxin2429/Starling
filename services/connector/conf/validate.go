package conf

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nkeys"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ratelimit"
)

type checks []error

func (v *checks) require(ok bool, message string) {
	if !ok {
		*v = append(*v, errors.New(message))
	}
}

// Validate 校验节点生产约束、上行与 JetStream 预算、缓存和身份配置。
func (c Config) Validate() error {
	v := checks{
		c.App.Validate(), c.NATS.Validate(), c.Cache.Validate(), c.Leader.Validate(),
		c.validateTransport(), c.validateRegistry(), c.validateUplink(), c.validateLimits(), c.validateIdentity(),
		c.validateFreshness(), c.validateDownlink(), c.validateNATS(), c.validateProxy(),
	}
	v.require(c.App.Name == Name, "app.name 须为 connector")
	v.require(c.App.Shutdown.Timeout > 10*time.Second, "app.shutdown.timeout 须留出 10s 清理时间")
	v.require(!c.IsProd() || !c.App.Admin.EnablePprof, "生产环境禁止启用 app.admin.enable_pprof")
	v.require(slices.Equal(c.Units, []string{"mqtt"}), "units 只支持 mqtt")
	v.require(regexp.MustCompile(`^[a-z0-9_-]{1,57}$`).MatchString(strings.ToLower(c.Node.Name)), "node.name 非法")
	v.require(c.Node.RenewInterval > 0 && c.Node.RenewInterval <= c.Node.LeaseTTL/3,
		"node.renew_interval 须为正且不超过 lease_ttl 的三分之一")
	v.require(c.GRPC.Addr != "", "grpc.addr 不能为空")
	for key, peer := range map[string]grpcx.ClientConfig{
		"iam": c.IAM, "device": c.Device, "product": c.Product, "pki": c.PKI,
	} {
		v.require(peer.Target != "" && peer.Timeout > 0, key+".target 不能为空且 timeout 须为正")
	}
	return errors.Join(v...)
}

func (c Config) validateTransport() error {
	var v checks
	m := c.MQTT
	enabled := false
	for key, addr := range map[string]string{
		"tcp_addr": m.TCPAddr, "tls_addr": m.TLSAddr, "ws_addr": m.WSAddr, "wss_addr": m.WSSAddr,
	} {
		if addr == "" {
			continue
		}
		enabled = true
		_, port, err := net.SplitHostPort(addr)
		v.require(err == nil && port != "", "mqtt."+key+" 地址非法")
	}
	v.require(enabled, "mqtt 至少需要一个监听地址")
	if m.TLSAddr != "" || m.WSSAddr != "" {
		v.require(m.TLS.CertPath != "" && m.TLS.KeyPath != "" && m.TLS.ClientCAPath != "",
			"mqtt.tls 需要 cert_path、key_path 与 client_ca_path")
	}
	for _, origin := range m.WS.AllowedOrigins {
		u, err := url.Parse(origin)
		v.require(err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Host != "" &&
			origin == u.Scheme+"://"+u.Host,
			"mqtt.ws.allowed_origins 中只允许包含协议和主机名的来源")
	}
	return errors.Join(v...)
}

func (c Config) validateProxy() error {
	var v checks
	m := c.MQTT
	pp := m.ProxyProtocol
	v.require(pp.Mode == "off" || pp.Mode == "require" && len(pp.TrustedCIDRs) > 0,
		"mqtt.proxy_protocol.mode 须为 off 或带 trusted_cidrs 的 require")
	for _, raw := range pp.TrustedCIDRs {
		p, err := netip.ParsePrefix(raw)
		v.require(err == nil && (!c.IsProd() || pp.Mode != "require" || p.Bits() > 0),
			"mqtt.proxy_protocol.trusted_cidrs 非法")
	}
	v.require(m.MaxConnections > 0 && m.MaxPendingConnects > 0, "mqtt.max_connections 与 max_pending_connects 须为正")
	v.require(m.SessionWait >= time.Second && m.SessionWait <= m.ConnectTimeout/2,
		"mqtt.session_wait 须介于 1s 与 connect_timeout 的一半之间")
	v.require(m.MaxPacketBytes > 0 && m.MaxPacketBytes <= 262144, "mqtt.max_packet_bytes 须在 1～262144 内")
	v.require(m.ReceiveMaximum > 0 && m.ReceiveMaximum <= math.MaxUint16, "mqtt.receive_maximum 须在 1～65535 内")
	v.require(m.MaxSubscriptions > 0 && m.WriteQueue > 0, "mqtt.max_subscriptions 与 write_queue 须为正")
	return errors.Join(v...)
}

func (c Config) validateRegistry() error {
	var v checks
	r := c.Registry
	v.require(r.ReconcileInterval > 0 && r.KickTimeout > 0, "registry.reconcile_interval 与 kick_timeout 须为正")
	v.require(r.OpTimeout >= 100*time.Millisecond && r.OpTimeout <= time.Second, "registry.op_timeout 须在 100ms～1s 内")
	v.require(r.WaitAOFTimeout >= 1100*time.Millisecond && r.WaitAOFTimeout <= 5*time.Second,
		"registry.waitaof_timeout 须在 1100ms～5s 内")
	v.require(r.WaitReplicas >= 0 && (!c.IsProd() || r.WaitReplicas >= 1),
		"registry.wait_replicas 不能为负，生产环境至少为 1")
	v.require(c.Cache.MaxRetries == -1 && c.Cache.ReadTimeout == r.OpTimeout && c.Cache.WriteTimeout == r.OpTimeout,
		"cache.max_retries 须为 -1，读写超时须等于 registry.op_timeout")
	v.require(c.Cache.PoolTimeout <= r.OpTimeout/2,
		"cache.pool_timeout 不能超过 registry.op_timeout 的一半，取到连接后须留足读写时间")
	v.require(!c.Cache.ReadOnly && !c.Cache.RouteByLatency && !c.Cache.RouteRandomly,
		"cache 必须读取主节点，禁止路由到副本")
	v.require(c.Reaper.Interval > 0 && c.Reaper.Rate > 0, "reaper.interval 与 rate 须为正")
	return errors.Join(v...)
}

func (c Config) validateFreshness() error {
	var v checks

	a := c.AuthCache
	v.require(a.TTL > 0 && a.TTL <= 5*time.Minute &&
		a.NegativeTTL > 0 && a.NegativeTTL <= 30*time.Second && a.NegativeTTL <= a.TTL,
		"auth_cache.ttl 最长 5 分钟，negative_ttl 不超过 30 秒和正缓存 TTL")
	v.require(a.MaxNegativeEntries > 0 && a.RecheckRate > 0, "auth_cache.max_negative_entries 与 recheck_rate 须为正")
	for k, d := range map[string]time.Duration{
		"tenant_state.resync_interval": c.TenantState.ResyncInterval,
		"x509.binding_ttl":             c.X509.BindingTTL, "x509.crl_interval": c.X509.CRLInterval,
	} {
		v.require(d >= time.Minute && d <= 5*time.Minute, k+" 须在 1～5 分钟内")
	}
	v.require(c.X509.RecheckRate > 0, "x509.recheck_rate 须为正")
	v.require(c.TenantState.MaxVersionJump >= 1, "tenant_state.max_version_jump 至少为 1")
	return errors.Join(v...)
}

func (c Config) validateUplink() error {
	var v checks
	u, e := c.Uplink, c.ConnEvents
	v.require(u.CommitTimeout > 0 && u.CommitTimeout <= 30*time.Second &&
		u.AttemptTimeout > 0 && u.AttemptTimeout <= u.CommitTimeout,
		"uplink 提交时限须为正且不超过 30s，单次尝试不得超出该时限")
	v.require(u.RetryBackoff > 0 && u.StallAfter >= u.CommitTimeout,
		"uplink.retry_backoff 须为正，stall_after 不能小于 commit_timeout")
	v.require(c.NATS.AsyncPublishTimeout == u.AttemptTimeout,
		"nats.async_publish_timeout 必须与 uplink.attempt_timeout 一致")
	v.require(u.InflightPerConnection > 0 && u.InflightPerConnection <= c.MQTT.ReceiveMaximum,
		"uplink.inflight_per_connection 须为正且不超过 mqtt.receive_maximum")
	total := 0
	for _, n := range []int{u.InflightPerNode, u.QoS0Inflight, e.Inflight, c.Reaper.Inflight, c.Trace.Inflight} {
		v.require(n > 0 && n <= mq.DefaultAsyncMaxPending, "五类在途名额须在 1～4096 内")
		total += n
	}
	v.require(c.NATS.AsyncMaxPending >= total && c.NATS.AsyncMaxPending <= mq.DefaultAsyncMaxPending,
		"nats.async_max_pending 须容纳五类名额且不超过 4096")
	v.require(c.NATS.Partitions > 0 && e.PendingLow > 0 && e.PendingLow < e.PendingHigh &&
		e.PendingHigh < c.MQTT.MaxConnections*2/c.NATS.Partitions,
		"conn_events 水位须满足 0 < pending_low < pending_high < 2 × 连接上限 ÷ 分区数")
	v.require(!c.Telemetry.Enabled || mq.CheckTelemetryPartitions(c.NATS.Partitions) == nil,
		"telemetry.enabled 要求 nats.partitions 不超过 512")
	v.require(e.TotalRate > 0 && c.Trace.Window > 0, "conn_events.total_rate 与 trace.window 须为正")
	v.require(e.DrainRate >= 0 && e.DrainRate <= e.TotalRate, "conn_events.drain_rate 须在 0 和 total_rate 之间")
	return errors.Join(v...)
}

func (c Config) validateDownlink() error {
	var v checks

	d := c.Downlink
	v.require(d.Inflight >= 1 && d.Inflight <= 64 && d.Rate > 0, "downlink.inflight 须在 1～64 内，rate 须为正")
	v.require(d.Workers >= 1 && d.Workers <= 64 && d.BroadcastWorkers >= 1 && d.BroadcastWorkers <= 16,
		"downlink.workers 须在 1～64 内，broadcast_workers 须在 1～16 内")
	v.require(c.Drain.RatioPerSecond > 0 && c.Drain.RatioPerSecond <= 0.01, "drain.ratio_per_second 须在 (0,0.01] 内")
	return errors.Join(v...)
}

func (c Config) validateLimits() error {
	a := c.Admission
	var v checks
	for name, l := range map[string]ratelimit.Limit{
		"accept_rate": a.AcceptRate, "ip": a.IP, "auth_failures": a.AuthFailures, "device_connect": a.DeviceConnect,
		"tenant_connect": a.TenantConnect, "resolve": a.Resolve, "resolve_per_product": a.ResolvePerProduct,
		"uplink": a.Uplink, "uplink_bytes": a.UplinkBytes, "gateway_uplink": a.GatewayUplink,
		"gateway_uplink_bytes": a.GatewayUplinkBytes,
	} {
		v.require(l.Validate() == nil, "admission."+name+" 的速率、突发量、周期均须为正")
	}
	speed := func(l ratelimit.Limit) float64 { return float64(l.Rate) / l.Period.Seconds() }
	v.require(speed(a.ResolvePerProduct) < speed(a.Resolve), "admission.resolve_per_product 速率须小于 resolve")
	v.require(min(a.UplinkBytes.Burst, a.GatewayUplinkBytes.Burst) >= c.MQTT.MaxPacketBytes,
		"admission 上行字节突发量须至少容纳一条最大报文")
	v.require(a.BlocklistInterval >= 5*time.Second && a.BlocklistInterval <= 5*time.Minute,
		"admission.blocklist_interval 须在 5s～5min 内")
	return errors.Join(v...)
}

// SigningKeys 解析本服务签名密钥，密钥标识与环境变量小写规则一致。
func (c Config) SigningKeys() (*authn.KeySet, error) {
	cfg := authn.KeySetConfig{Active: c.ServiceToken.Active}
	if cfg.Active == "" {
		return nil, errors.New("service_token.active 不能为空")
	}
	valid := regexp.MustCompile(`^[a-z0-9]+$`)
	for _, kid := range slices.Sorted(maps.Keys(c.ServiceToken.Keys)) {
		if !valid.MatchString(kid) {
			return nil, errors.New("service_token.keys 的 kid 须为小写字母数字")
		}
		cfg.Keys = append(cfg.Keys, authn.KeyConfig{ID: kid, PrivateKey: c.ServiceToken.Keys[kid].PrivateKey})
	}
	keys, err := authn.NewKeySetFromConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("service_token: %w", err)
	}
	return keys, nil
}

func (c Config) validateIdentity() error {
	var v checks
	pt := c.PrincipalToken
	v.require(pt.Audience == authn.DefaultPrincipalTokenConfig().Audience && pt.Issuer != "" &&
		pt.TTL > 0 && pt.TTL <= time.Minute && pt.Leeway >= 0, "principal_token 受众、签发方或时限非法")
	for _, k := range pt.Keys {
		v.require(k.Service == "apigw", "principal_token.keys 仅信任 apigw")
	}
	if _, _, err := authn.NewVerifierKeys(pt.Keys); err != nil {
		v = append(v, fmt.Errorf("principal_token.keys: %w", err))
	}
	if _, err := c.SigningKeys(); err != nil {
		v = append(v, err)
	}
	return errors.Join(v...)
}

func (c Config) validateNATS() error {
	var v checks

	s := c.NATSSigning
	v.require(c.NATS.NKeySeed == "" && c.NATS.Token == "" && c.NATS.CredsPath == "", "nats 不支持其他认证方式")
	if s.Seed == "" {
		v.require(!c.IsProd() && s.Account == "" && c.NATS.Password != "",
			"nats_signing 生产环境必填，其余环境与 nats.password 二选一")
	} else {
		prefix, seed, err := nkeys.DecodeSeed([]byte(s.Seed))
		clear(seed)
		v.require(c.NATS.Password == "" && err == nil && prefix == nkeys.PrefixByteAccount &&
			nkeys.IsValidPublicAccountKey(s.Account),
			"nats_signing 需要账号公钥与受限签名种子，不能与 nats.password 同时使用")
	}
	return errors.Join(v...)
}
