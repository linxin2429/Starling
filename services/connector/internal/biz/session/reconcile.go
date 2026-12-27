package session

import (
	"context"
	"errors"
	"hash/maphash"
	"slices"
	"time"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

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
	var local []biz.Session
	links := h.table.all()
	for batch := range slices.Chunk(links, 500) {
		if !h.ValidLease() {
			return
		}
		online, err := h.reindex(ctx, batch)
		if err != nil {
			h.Log.Failure(ctx, "reindex", err)
			return
		}
		local = append(local, online...)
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

func (h *Hub) compareBatches(ctx context.Context, local []biz.Session, reads *time.Duration) string {
	result := "ok"
	start := h.Clock.Now()
	processed := 0
	for batch := range slices.Chunk(local, 500) {
		pause := h.opts.ReconcileInterval * 2 / 3 * time.Duration(processed) / time.Duration(len(local))
		if delay := h.Clock.Until(start.Add(pause)); delay > 0 && !biz.Delay(ctx, h.Clock, delay, h.Tasks.Done()) {
			return "skipped"
		}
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
func (h *Hub) reindex(ctx context.Context, links []*link) ([]biz.Session, error) {
	t := h.table
	locks := make([]int, 0, len(links))
	for _, l := range links {
		s := l.Session()
		hash := maphash.Comparable(t.seed, s.Key)
		locks = append(locks, int(hash%uint64(len(t.serial))))
	}
	slices.Sort(locks)
	locks = slices.Compact(locks)
	for _, i := range locks {
		t.serial[i].Lock()
	}
	defer func() {
		for _, i := range locks {
			t.serial[i].Unlock()
		}
	}()
	keys := make([]biz.Key, 0, len(links))
	local := make([]biz.Session, 0, len(links))
	for _, l := range links {
		s := l.Session()
		if l.Ready() && t.current(s.Key) == l {
			keys = append(keys, s.Key)
			if l.Closing() == "" {
				local = append(local, s)
			}
		}
	}
	if !h.ValidLease() {
		return nil, context.Canceled
	}
	return local, h.Registry.Index(ctx, h.opts.Node, keys)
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
