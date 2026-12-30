package session

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

const reconcileBatchSize = 500

// 会话登记后不可变，接管会创建新连接。只记录重建索引时入选的位置，比较时仍取原连接的代次。
type reconcileSnapshot struct {
	links    []*link
	selected []bool
	count    int
}

func (s *reconcileSnapshot) next(batch []biz.Session) []biz.Session {
	batch = batch[:0]
	for len(batch) < cap(batch) && len(s.links) > 0 {
		if s.selected[0] {
			batch = append(batch, s.links[0].Session())
		}
		s.links = s.links[1:]
		s.selected = s.selected[1:]
	}
	return batch
}

// RunReconcile 按节点租约保护会话核对，单批读取失败不会误断设备。
func (h *Hub) RunReconcile(ctx context.Context) error {
	ticker := h.Clock.NewTicker(h.opts.ReconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
			h.round(ctx)
		}
	}
}

func (h *Hub) round(ctx context.Context) {
	result := "skipped"
	var reads time.Duration
	defer func() { h.Metrics.ReconcileDuration.WithLabelValues(result).Observe(reads.Seconds()) }()
	if !h.ValidLease() {
		return
	}
	links := h.table.all()
	slices.SortFunc(links, func(a, b *link) int { return cmp.Compare(a.serialIndex, b.serialIndex) })
	local := reconcileSnapshot{links: links, selected: make([]bool, 0, len(links))}
	keys := make([]biz.Key, 0, min(len(links), reconcileBatchSize))
	for batch := range slices.Chunk(links, reconcileBatchSize) {
		if !h.ValidLease() {
			return
		}
		if err := h.reindex(ctx, batch, &local, keys); err != nil {
			h.Log.Failure(ctx, "reindex", err)
			return
		}
	}
	result = h.compareBatches(ctx, local, &reads)
	if result == "skipped" {
		return
	}
	if !h.ValidLease() {
		result = "skipped"
		return
	}
	if !h.resolveUnknown(ctx) {
		result = "partial"
	}
	for _, l := range links {
		if l.wire.Closed() {
			l.end(ctx, biz.ConnectionLost, true, 0)
		}
	}
	if result == "ok" {
		h.lastReconcile.Store(new(h.Clock.Now()))
	}
}

func (h *Hub) compareBatches(ctx context.Context, local reconcileSnapshot, reads *time.Duration) string {
	result := "ok"
	start := h.Clock.Now()
	processed := 0
	batch := make([]biz.Session, 0, min(local.count, reconcileBatchSize))
	for processed < local.count {
		pause := h.opts.ReconcileInterval * 2 / 3 * time.Duration(processed) / time.Duration(local.count)
		if delay := h.Clock.Until(start.Add(pause)); delay > 0 && !biz.Delay(ctx, h.Clock, delay, h.Tasks.Done()) {
			return "skipped"
		}
		batch = local.next(batch)
		if !h.ValidLease() {
			return "skipped"
		}
		processed += len(batch)
		before := h.Clock.Now()
		mismatches, err := h.Registry.Mismatches(ctx, batch)
		*reads += h.Clock.Since(before)
		if err != nil {
			h.Log.Failure(ctx, "session_read", err)
			result = "partial"
			continue
		}
		for i := range mismatches {
			if !h.ValidLease() {
				return "skipped"
			}
			if err := h.reconcile(ctx, mismatches[i]); err != nil {
				h.Log.Failure(ctx, "session_reconcile", err)
				result = "partial"
			}
		}
	}
	return result
}

// reindex 按固定顺序取得本批涉及的锁，再复核在线状态。避免离线完成后 SADD 把索引成员写回。
func (h *Hub) reindex(ctx context.Context, links []*link, local *reconcileSnapshot, keys []biz.Key) error {
	t := h.table
	for i, l := range links {
		if i == 0 || links[i-1].serialIndex != l.serialIndex {
			t.serial[l.serialIndex].Lock()
		}
	}
	defer func() {
		for i, l := range links {
			if i == 0 || links[i-1].serialIndex != l.serialIndex {
				t.serial[l.serialIndex].Unlock()
			}
		}
	}()
	for _, l := range links {
		s := l.Session()
		selected := false
		if l.Ready() && t.current(s.Key) == l {
			keys = append(keys, s.Key)
			if l.Closing() == "" {
				selected = true
				local.count++
			}
		}
		local.selected = append(local.selected, selected)
	}
	if !h.ValidLease() {
		return context.Canceled
	}
	return h.Registry.Index(ctx, h.opts.Node, keys)
}

func (h *Hub) reconcile(ctx context.Context, s biz.Session) error {
	unlock := h.table.lock(s.Key)
	defer unlock()
	l := h.table.current(s.Key)
	if !h.ValidLease() || l == nil || l.Session().Epoch != s.Epoch || l.Closing() != "" {
		return nil
	}
	status, err := h.Registry.Reconcile(ctx, s)
	if err != nil {
		h.Metrics.Reconciled.WithLabelValues("error").Inc()
		return err
	}
	var reason biz.Reason
	switch status {
	case biz.Superseded:
		reason = biz.SessionTakenOver
	case biz.Revoked:
		reason, _ = h.checkDevice(ctx, s)
		if reason == "" {
			reason = biz.Kicked
		}
	case biz.Restored:
	case biz.Registered:
		return nil
	default:
		return errors.New("对账收到无效状态")
	}
	h.Metrics.Reconciled.WithLabelValues(string(status)).Inc()
	if reason != "" && l.mark(reason) {
		h.batch(ctx, []*link{l}, reason)
	}
	return nil
}

func (h *Hub) resolveUnknown(ctx context.Context) bool {
	ok := true
	for _, key := range h.table.unknown() {
		if !h.ValidLease() {
			return false
		}
		if err := h.checkUnknown(ctx, key); err != nil {
			h.Log.Failure(ctx, "unknown_claim", err)
			ok = false
		}
	}
	return ok
}

func (h *Hub) checkUnknown(ctx context.Context, k biz.Key) error {
	unlock := h.table.lock(k)
	defer unlock()
	sh := h.table.shard(k)
	sh.mu.RLock()
	_, unknown := sh.uncertain[k]
	sh.mu.RUnlock()
	if !unknown {
		return nil
	}
	rows, err := h.Registry.LookupMany(ctx, []biz.Key{k})
	if err != nil {
		return err
	}
	if len(rows) != 1 || rows[0].Err != nil {
		return errors.New("登记核对返回的会话条目无效")
	}
	current := h.table.current(k)
	s := rows[0].Session
	switch {
	case !rows[0].Found || s.Node != h.opts.Node:
		if err := h.Registry.Release(ctx, biz.Session{Device: biz.Device{Key: k}, Node: h.opts.Node}); err != nil {
			return err
		}
	case current == nil || current.Session().Epoch != s.Epoch:
		if current != nil {
			current.close(ctx, biz.SessionTakenOver)
		}
		e := biz.NewEnvelope(s, biz.DisconnectEvent, h.Clock.Now())
		e.Reason = biz.ConnectionLost
		h.Events.Open(k).Disconnected(ctx, e, h.release(s))
		h.Traces.Connection(ctx, e, "", 0)
	}
	h.table.markUnknown(k, false)
	return nil
}
