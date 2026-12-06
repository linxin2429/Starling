package productclient

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
)

// product 缓存失效广播的 subject 与 ce-type（product 设计第 10 节、ADR-0033）。
const (
	SubjectProductChanged = "dom.product.product.changed"
	TypeProductChanged    = "iot.product.product.changed.v1"
)

// broadcastConfig 是 product 广播组件的身份（组件名、指标子系统与帮助文本是已登记的契约，不得修改）。
var broadcastConfig = broadcast.Config{
	Name: "product-broadcast", Subsystem: "productclient", Description: "product 缓存失效广播",
}

// BroadcastOption 定制广播组件。
type BroadcastOption = broadcast.Option

// WithRegisterer 指定广播组件的指标注册表（通常为 app.Metrics()）；不指定时不导出指标。
func WithRegisterer(reg prometheus.Registerer) BroadcastOption { return broadcast.WithRegisterer(reg) }

// NewBroadcast 创建 dom.product.product.changed 的订阅组件（app.Component），收到的广播用于失效 cache。
func NewBroadcast(conn *mq.Conn, logger *slog.Logger, cache *Cache, opts ...BroadcastOption,
) (*broadcast.Broadcast, error) {
	if cache == nil {
		return nil, errors.New("productclient: 广播订阅需要缓存")
	}
	return broadcast.New(conn, logger, broadcastConfig, []broadcast.Handler{NewChangedHandler(cache)}, opts...)
}

// ChangedHandler 处理 dom.product.product.changed：把产品两种键的已观测 revision 提升到事件值并失效更旧的条目；
// revision 未变大时返回 broadcast.ErrIgnored。Reset 只递增复核代数并标记待复核，不清除已观测 revision
// （与 iam 广播在重连时整体清空的做法不同，设计第 6.3 节）。
type ChangedHandler struct{ cache *Cache }

var _ broadcast.Handler = (*ChangedHandler)(nil)

// NewChangedHandler 创建产品变更处理器。
func NewChangedHandler(cache *Cache) *ChangedHandler { return &ChangedHandler{cache: cache} }

// Subject 实现 broadcast.Handler。
func (h *ChangedHandler) Subject() string { return SubjectProductChanged }

// Handle 实现 broadcast.Handler。DomainEvent 的 aggregate_id 为产品 ID，tenant_id 为产品所属租户。
func (h *ChangedHandler) Handle(_ context.Context, m *mq.Message) error {
	var p productv1.ProductChangedPayload
	ev, err := broadcast.DecodeDomainEvent(m, TypeProductChanged, &p)
	if err != nil {
		return err
	}
	tenantID, err := uuid.Parse(ev.GetTenantId())
	if err != nil {
		return fmt.Errorf("租户 ID 非法: %w", err)
	}
	productID, err := uuid.Parse(ev.GetAggregateId())
	if err != nil {
		return fmt.Errorf("产品 ID（aggregate_id）非法: %w", err)
	}
	if p.GetProductKey() == "" || p.GetRevision() <= 0 {
		return errors.New("缺少 product_key 或 revision 不是正数")
	}
	if !h.cache.observe(tenantID, productID, p.GetProductKey(), p.GetRevision(), p.GetChange()) {
		return broadcast.ErrIgnored
	}
	return nil
}

// Reset 实现 broadcast.Handler：标记全部条目待复核（保留已观测 revision）。
func (h *ChangedHandler) Reset() { h.cache.markStale() }
