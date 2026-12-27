// Package certificates 核验 PKI 主库的设备绑定，独立验证签发者的全量 CRL，并复核已建立的会话。
package certificates

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/time/rate"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

const (
	negativeTTL  = 30 * time.Second
	tombstoneTTL = 10 * time.Minute
)

type issuerKey [sha256.Size]byte

type identity struct {
	tenant      uuid.UUID
	fingerprint string
}

type binding struct {
	tenant, device uuid.UUID
	issuer         *issuer
	serial         string
}

// issuer 与签发证书一一对应。最高编号和历史序列号须保留到节点退出，不能随绑定一起淘汰。
type issuer struct {
	id                           string
	key                          issuerKey
	cert                         *x509.Certificate
	refresh                      chan struct{}
	firstSeen, lastGood          time.Time
	highest                      *revocations
	ok, regressed, idle, started bool
}

// Cache 为单个接入节点的所有连接共享同一份绑定、墓碑与 CRL 状态。
type Cache struct {
	client     pkiv1.InternalServiceClient
	cfg        conf.X509
	clock      clock.Clock
	log        *telemetry.Logger
	metrics    *telemetry.Metrics
	limiter    *rate.Limiter
	discovered chan struct{}

	mu     sync.Mutex
	byCert map[issuerKey]*issuer
	byID   map[string]*issuer
	// 指纹唯一定位一份不可变的正绑定。读取时还要逐次检查租户，失效时只需提供指纹。
	positive            *bounded[string, binding]
	negative            *bounded[identity, issuerKey]
	tombstones          *bounded[string, uint64]
	generation, dropped uint64
}

// New 初始化节点的证书缓存。调用方以 Run 驱动刷新和复核，capacity 与节点连接上限一致。
func New(client pkiv1.InternalServiceClient, cfg conf.X509, capacity int, clk clock.Clock, log *telemetry.Logger,
	metrics *telemetry.Metrics,
) *Cache {
	return &Cache{
		client: client, cfg: cfg, clock: clk, log: log, metrics: metrics,
		limiter:    rate.NewLimiter(rate.Limit(cfg.RecheckRate), 1),
		discovered: make(chan struct{}, 1),
		byCert:     make(map[issuerKey]*issuer), byID: make(map[string]*issuer),
		positive:   newBounded[string, binding](capacity),
		negative:   newBounded[identity, issuerKey](10000),
		tombstones: newBounded[string, uint64](10000),
	}
}

// Invalidate 同时失效正绑定并写墓碑，阻止先于吊销的查询把旧结果带回认证或缓存。
func (c *Cache) Invalidate(fingerprint string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.invalidateLocked(fingerprint, c.clock.Now())
}

func (c *Cache) invalidateLocked(fingerprint string, now time.Time) {
	c.positive.remove(fingerprint)
	c.generation++
	if old := c.tombstones.put(fingerprint, c.generation, now.Add(tombstoneTTL)); old != nil {
		c.dropped = max(c.dropped, old.value)
	}
}

// Refresh 合并同一签发者的通知。没有经验证的签发证书时，等待首次绑定查询后再拉取。
func (c *Cache) Refresh(issuerID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if a := c.byID[issuerID]; a != nil {
		signal(a.refresh)
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func jitter(period time.Duration) time.Duration {
	// 仅打散节点定时任务与缓存到期时间。
	return period - period/10 + rand.N(period/5+1) //nolint:gosec // 不参与生成凭证。
}

// Verify 核对由 TLS 验证的叶证书、签发者与认证上下文。证书链和 CN 由接入层预先验证。
func (c *Cache) Verify(ctx context.Context, cert biz.Certificate) biz.Result {
	if len(cert.Chain) < 2 || cert.Chain[0] == nil || cert.Chain[1] == nil || cert.Chain[0].SerialNumber == nil {
		return biz.AuthFailed
	}
	leaf := cert.Chain[0]
	now := c.clock.Now()
	if now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) || leaf.SerialNumber.Sign() <= 0 {
		return biz.AuthFailed
	}
	fp := sha256.Sum256(leaf.Raw)
	if cert.Fingerprint != hex.EncodeToString(fp[:]) || cert.Device.TenantID == uuid.Nil ||
		cert.Device.DeviceID == uuid.Nil {
		return biz.AuthFailed
	}
	return c.lookup(ctx, cert, false)
}
