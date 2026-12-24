package reaper

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

const lookupBatch = 500

func (r *Reaper) drain(ctx context.Context, lease biz.Lease, budget *allowance) (int64, error) {
	var cursor uint64
	// SSCAN 可重复返回同一成员。本轮失败的成员只在下一轮重试，避免重复占用发布额度。
	seen := make(map[string]struct{})
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		members, next, err := r.deps.Registry.Scan(ctx, lease.Node, cursor)
		if err != nil {
			return 0, fmt.Errorf("reaper: 扫描节点会话: %w", err)
		}
		for batch := range slices.Chunk(members, lookupBatch) {
			keys := r.keys(ctx, lease.Node, seen, batch)
			if err := r.batch(ctx, lease, budget, keys); err != nil {
				return 0, err
			}
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return r.deps.Registry.FinishReaping(ctx, lease.Node)
}

func (r *Reaper) keys(ctx context.Context, node string, seen map[string]struct{}, batch []string) []biz.Key {
	keys := make([]biz.Key, 0, len(batch))
	for _, member := range batch {
		if _, dup := seen[member]; dup {
			continue
		}
		seen[member] = struct{}{}
		key, err := biz.ParseKey(member)
		if err != nil {
			r.deps.Logger.ErrorContext(ctx, "节点会话索引成员损坏", "node", node, "error", err)
			continue
		}
		keys = append(keys, key)
	}
	return keys
}

func (r *Reaper) batch(ctx context.Context, lease biz.Lease, budget *allowance, keys []biz.Key) error {
	if len(keys) == 0 {
		return nil
	}
	rows, err := r.deps.Registry.LookupMany(ctx, keys)
	// 注册表在逐条解码失败时同时返回批次错误和同序结果。整批失败时不清理任何成员。
	if err != nil && !slices.ContainsFunc(rows, func(row biz.Lookup) bool { return row.Err != nil }) {
		return fmt.Errorf("reaper: 查询会话: %w", err)
	}
	if len(rows) != len(keys) {
		return errors.New("reaper: 会话查询结果条数不匹配")
	}
	owned, stale := r.classify(ctx, lease.Node, keys, rows)
	// 每个成功项只写入已发送的前缀，后续批次不受影响。
	confirmed := owned[:0]
	for len(owned) > 0 {
		n, err := r.reserve(ctx, budget, min(len(owned), r.cfg.Inflight))
		if err != nil {
			return err
		}
		confirmed, err = r.publish(ctx, lease.Expires, owned[:n], confirmed)
		if err != nil {
			return err
		}
		owned = owned[n:]
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(confirmed)+len(stale) == 0 {
		return nil
	}
	n, err := r.deps.Registry.ReleaseReaped(ctx, lease.Node, confirmed, stale)
	if err != nil {
		return fmt.Errorf("reaper: 批量清理会话: %w", err)
	}
	r.deps.Metrics.Reaped.Add(float64(n))
	return nil
}

func (r *Reaper) classify(ctx context.Context, node string, keys []biz.Key, rows []biz.Lookup,
) ([]biz.Session, []biz.Key) {
	var stale []biz.Key
	owned := make([]biz.Session, 0, len(rows))
	for i := range rows {
		row := &rows[i]
		switch {
		case row.Err != nil:
			r.deps.Logger.ErrorContext(ctx, "会话条目损坏，保留索引", "node", node,
				"client_id", keys[i].ClientID(), "error", row.Err)
		case !row.Found || row.Session.Node != node:
			stale = append(stale, keys[i])
		default:
			s := row.Session
			s.Key = keys[i]
			s.RemoteAddr = ""
			owned = append(owned, s)
		}
	}
	return owned, stale
}

// publish 一批内先发起全部异步提交，再按顺序等待确认。失败条目留在索引中。
// 领导权丢失时停止等待，下一任领导者仍以同一租约到期时间和代次补发。
func (r *Reaper) publish(ctx context.Context, expired time.Time, batch, confirmed []biz.Session,
) ([]biz.Session, error) {
	results := make([]<-chan error, len(batch))
	for i := range batch {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		results[i] = r.deps.Publisher.PublishReaped(ctx, batch[i], expired)
	}
	for i, ch := range results {
		if ch == nil {
			r.deps.Logger.Failure(ctx, "reaper_publish", errors.New("回收信封缺少确认通道"))
			continue
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case err, ok := <-ch:
			if !ok {
				err = errors.New("回收信封确认通道提前关闭")
			}
			if err != nil {
				r.deps.Logger.Failure(ctx, "reaper_publish", err)
				continue
			}
			confirmed = append(confirmed, batch[i])
		}
	}
	return confirmed, nil
}

type allowance struct {
	start time.Time
	used  int
}

// reserve 同一任期的所有节点共用每秒预算。按当秒已发数量计算下一批的发起时刻，
// 避免每条消息都等一次定时器；上一批的确认、删除耗时计入间隔。
func (r *Reaper) reserve(ctx context.Context, b *allowance, want int) (int, error) {
	now := r.deps.Clock.Now()
	if b.used > 0 {
		next := b.start.Add(time.Second * time.Duration(b.used) / time.Duration(r.cfg.Rate))
		if delay := next.Sub(now); delay > 0 {
			timer := r.deps.Clock.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-timer.C():
				now = r.deps.Clock.Now()
			}
		}
	}
	// 相邻窗口沿用固定的秒边界，不累加每次定时器调度的滞后。空闲期间不积攒预算。
	switch elapsed := now.Sub(b.start); {
	case b.used == 0 || elapsed >= 2*time.Second:
		b.start = now
		b.used = 0
	case elapsed >= time.Second:
		b.start = b.start.Add(time.Second)
		b.used = 0
	}
	n := min(want, r.cfg.Rate-b.used)
	b.used += n
	return n, nil
}
