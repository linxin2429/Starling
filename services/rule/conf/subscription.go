package conf

import (
	"errors"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"uuid"

	"github.com/linxin2429/Starling/pkg/httpx"
)

// Subscription 配置托管订阅入口和本次部署独占的物理容量，空租户清单关闭发布。
type Subscription struct {
	// WSAddr 是仅对可信反向代理开放的监听地址。
	WSAddr string `koanf:"ws_addr"`
	// TrustedProxies 指定提供客户端地址和 TLS 证明的可信代理网段。
	TrustedProxies []string `koanf:"trusted_proxies"`
	// StreamEpoch 在重建或恢复 SUB 时必须更新，与流创建时间共同界定原序号。
	StreamEpoch string `koanf:"stream_epoch"`
	// MaxEntries 是部署内所有租户的活跃位置总额。
	MaxEntries int64 `koanf:"max_entries"`
	// BytesPerSecond 是包含消息头和存储开销的总写入速率。
	BytesPerSecond int64 `koanf:"bytes_per_second"`
	// Tenants 与内部总线权限清单一致，按租户等分以上两个额度。
	Tenants []string `koanf:"tenants"`
}

func defaultSubscription() Subscription {
	return Subscription{WSAddr: ":8080", StreamEpoch: "sub-v1", MaxEntries: 400000, BytesPerSecond: 2560}
}

func (s Subscription) validate() error {
	_, port, err := net.SplitHostPort(s.WSAddr)
	if err != nil {
		return fmt.Errorf("rule: subscription.ws_addr 格式错误: %w", err)
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 {
		return errors.New("rule: subscription.ws_addr 必须指定有效端口")
	}
	if _, err := httpx.ParseTrustedProxies(s.TrustedProxies); err != nil {
		return fmt.Errorf("rule: 订阅可信代理: %w", err)
	}
	if !regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`).MatchString(s.StreamEpoch) {
		return errors.New("rule: 订阅流代次格式错误")
	}
	count := int64(max(1, len(s.Tenants)))
	if s.MaxEntries < count || s.MaxEntries > 40_000_000 || s.BytesPerSecond < count || s.BytesPerSecond > 320*1024 {
		return errors.New("rule: 订阅总容量或带宽超出范围")
	}
	return s.validateTenants()
}

func (s Subscription) validateTenants() error {
	seen := map[string]bool{}
	for _, raw := range s.Tenants {
		id, parseErr := uuid.Parse(raw)
		if parseErr != nil || id.String() != raw || seen[raw] || id[6]>>4 != 7 || id[8]>>6 != 2 {
			return errors.New("rule: 订阅租户清单重复或含非法租户")
		}
		seen[raw] = true
	}
	return nil
}
