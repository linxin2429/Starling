package session

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// HandleControl 完成状态隔离后即可返回。批量断开不占用控制请求的往返时限。
func (h *Hub) HandleControl(ctx context.Context, c biz.Control) (biz.Outcome, int) {
	if ctx.Err() != nil {
		return biz.Rejected, 0
	}
	switch c.Action {
	case biz.Drain:
		h.RequestDrain()
		return biz.Done, 0
	case biz.KickCertificate:
		h.InvalidateCertificate(c.Fingerprint)
	case biz.KickTenant:
		h.InvalidateTenants()
	case biz.KickDevice, biz.KickSession:
	default:
		return biz.Rejected, 0
	}
	return h.applyTargets(ctx, c)
}

func (h *Hub) applyTargets(ctx context.Context, c biz.Control) (biz.Outcome, int) {
	affected := 0
	var closeLater []*link
	for _, l := range h.table.targets(c) {
		match, shouldClose := l.apply(c)
		if match {
			affected++
		}
		if shouldClose {
			closeLater = append(closeLater, l)
		}
	}
	if affected == 0 {
		return biz.NotFound, 0
	}
	reason := biz.Reason(c.Reason)
	if c.Action == biz.KickTenant {
		h.batch(ctx, closeLater, reason)
	} else {
		for _, l := range closeLater {
			l.sendClose(ctx, reason)
		}
	}
	return biz.Done, affected
}

func (l *link) apply(c biz.Control) (bool, bool) {
	l.down.Lock()
	defer l.down.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()
	s := &l.session
	if s.TenantID != c.TenantID || l.state >= closing {
		return false, false
	}
	switch c.Action {
	case biz.KickSession:
		if s.Epoch == 0 {
			l.kickedBelow = max(l.kickedBelow, c.Epoch)
			return true, false
		}
		if s.Epoch >= c.Epoch {
			return false, false
		}
	case biz.KickDevice:
		if s.DeviceID != c.DeviceID || (c.Revision != 0 && s.Revision >= c.Revision) {
			return false, false
		}
	case biz.KickTenant:
	case biz.Drain:
		return false, false
	case biz.KickCertificate:
		if !matchesCertificate(s, c.DeviceID, c.Fingerprint) {
			return false, false
		}
	}
	return true, l.markLocked(biz.Reason(c.Reason))
}

func matchesCertificate(s *biz.Session, id uuid.UUID, fingerprint string) bool {
	return s.DeviceID == id && s.Fingerprint != "" && s.Fingerprint == fingerprint
}

// RevokeDevice 在水位持久化之后，按事件的版本和设备 ID 定向踢线。
func (h *Hub) RevokeDevice(ctx context.Context, d biz.Device, reason biz.Reason) error {
	s, found, err := h.Registry.Watermark(ctx, d)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	c := biz.Control{
		Action: biz.KickDevice, TenantID: d.TenantID, DeviceID: d.DeviceID,
		Reason: string(reason), Revision: d.Revision,
	}
	return h.notify(ctx, s.Node, c)
}

// RevokeCertificate 先使本节点绑定失效并断开指定设备的证书会话。通知失败由签发者周期复核兜底。
func (h *Hub) RevokeCertificate(ctx context.Context, tenantID, deviceID uuid.UUID, fingerprint, issuerID string) error {
	c := biz.Control{
		Action: biz.KickCertificate, TenantID: tenantID, DeviceID: deviceID,
		Fingerprint: fingerprint, Reason: string(biz.CertificateRevoked),
	}
	h.HandleControl(ctx, c)
	h.RefreshCRL(issuerID)
	if err := h.broadcast(ctx, c); err != nil {
		h.Log.Failure(ctx, "notify_certificate", err)
	}
	return nil
}

// KickTenant 由停用事件或租户全量对账调用，周期性对账只影响本节点。
func (h *Hub) KickTenant(ctx context.Context, id uuid.UUID, allNodes bool) error {
	c := biz.Control{Action: biz.KickTenant, TenantID: id, Reason: string(biz.Suspended)}
	// 同步任务合并完成后已整体失效本地缓存；远端仍经 HandleControl 逐个失效。
	h.applyTargets(ctx, c)
	if allNodes {
		return h.broadcast(ctx, c)
	}
	return nil
}

func (h *Hub) broadcast(ctx context.Context, c biz.Control) error {
	nodes, err := h.Registry.Nodes(ctx)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, h.opts.KickTimeout)
	defer cancel()
	failures := make(chan error, len(nodes))
	var group sync.WaitGroup
	for _, node := range nodes {
		if node == h.opts.Node {
			continue
		}
		group.Go(func() {
			if err := h.notify(ctx, node, c); err != nil {
				failures <- err
			}
		})
	}
	group.Wait()
	close(failures)
	var result error
	for err := range failures {
		result = errors.Join(result, err)
	}
	return result
}

func (h *Hub) notify(ctx context.Context, node string, c biz.Control) error {
	result := h.Control.Send(ctx, node, c)
	switch result {
	case biz.Done, biz.NotFound:
		return nil
	case biz.NoResponder:
		nodes, err := h.Registry.Nodes(ctx)
		if err != nil {
			return err
		}
		if !slices.Contains(nodes, node) {
			return nil
		}
	case biz.Rejected, biz.Timeout:
	}
	return fmt.Errorf("connector: 节点控制 %s 未完成: %s", c.Action, result)
}
