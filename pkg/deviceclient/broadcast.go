package deviceclient

import (
	"context"
	"errors"
	"log/slog"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
)

const (
	// SubjectDeviceChanged 是设备认证变更的广播主题。
	SubjectDeviceChanged = "dom.device.device.changed"
	// TypeDeviceChanged 是该广播的 CloudEvents 类型。
	TypeDeviceChanged = "iot.device.device.changed.v1"
)

// NewBroadcast 创建各节点独立订阅的认证缓存失效组件。
func NewBroadcast(conn *mq.Conn, logger *slog.Logger, cache *Cache, opts ...broadcast.Option,
) (*broadcast.Broadcast, error) {
	if cache == nil {
		return nil, errors.New("deviceclient: 广播订阅需要缓存")
	}
	if cache.initErr != nil {
		return nil, cache.initErr
	}
	cfg := broadcast.Config{Name: "device-broadcast", Subsystem: "deviceclient", Description: "设备认证缓存失效广播"}
	return broadcast.New(conn, logger, cfg, []broadcast.Handler{NewChangedHandler(cache)}, opts...)
}

// ChangedHandler 校验变更信封并使指定设备的旧版本缓存失效。
type ChangedHandler struct{ cache *Cache }

// NewChangedHandler 创建单节点广播处理器。
func NewChangedHandler(cache *Cache) *ChangedHandler { return &ChangedHandler{cache: cache} }

// Subject 实现 broadcast.Handler。
func (*ChangedHandler) Subject() string { return SubjectDeviceChanged }

// Reset 将条目标记为待复核，保留已观测版本。
func (h *ChangedHandler) Reset() { h.cache.markStale() }

// Handle 校验广播并在锁外通知在线会话。
func (h *ChangedHandler) Handle(_ context.Context, m *mq.Message) error {
	var p devicev1.DeviceChangedPayload
	ev, err := broadcast.DecodeDomainEvent(m, TypeDeviceChanged, &p)
	if err != nil {
		return err
	}
	if !validID(ev.GetTenantId()) || !validID(p.GetDeviceId()) || !validID(p.GetProductId()) ||
		ev.GetAggregateId() != p.GetDeviceId() || ev.GetAggregateVersion() != p.GetRevision() ||
		p.GetRevision() <= 0 || p.GetCredentialRevision() <= 0 || p.GetProductKey() == "" || p.GetDeviceName() == "" ||
		p.GetChange() == devicev1.DeviceChangedPayload_CHANGE_UNSPECIFIED {
		return errors.New("deviceclient: 设备变更事件身份或版本无效")
	}
	k := deviceKey{p.GetProductKey(), p.GetDeviceName()}
	if !h.cache.observe(k, observation{id: p.GetDeviceId(), revision: p.GetRevision(), change: p.GetChange()}) {
		return broadcast.ErrIgnored
	}
	if changed := h.cache.opts.OnChange; changed != nil {
		changed(k.productKey, k.deviceName)
	}
	return nil
}

func (c *Cache) observe(k deviceKey, obs observation) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	removed := obs.change == devicev1.DeviceChangedPayload_CHANGE_CREATED && c.negatives.Remove(k)
	if prev, ok := c.observations.Peek(k); ok && prev.id == obs.id && prev.revision >= obs.revision {
		return removed
	}
	if _, evicted := c.observations.AddWithEviction(k, obs); evicted {
		c.metrics.evictions.WithLabelValues(observed).Inc()
	}
	if e, ok := c.entries.Peek(k); ok && (e.Context.GetDeviceId() != obs.id || e.Context.GetRevision() < obs.revision) {
		c.removeLocked(e)
	}
	return true
}
