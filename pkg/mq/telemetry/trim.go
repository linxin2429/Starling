package telemetry

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/mq"
)

// Trimmer 按位置裁剪两级日志。它不看时间：读者停机时日志增长，写满后把背压传回设备，不会删除未读的数据。
type Trimmer struct {
	log     *Log
	state   *State
	metrics *Metrics

	mu   sync.Mutex
	last map[string]usage // 由 mu 保护
}

type usage struct {
	at    time.Time
	last  uint64
	bytes float64 // 平滑后的写入速率，字节每秒
}

// NewTrimmer 创建裁剪器。l 与 s 使用只有清理权限的维护身份。
func NewTrimmer(l *Log, s *State, m *Metrics) *Trimmer {
	if m == nil {
		m = NewMetrics(nil)
	}
	return &Trimmer{log: l, state: s, metrics: m, last: make(map[string]usage)}
}

// RunOnce 检查全部分区。先读名单再读位置：新读者先加入名单，再读取日志末尾作为起点，
// 因此名单中缺少它时，它的起点一定不早于本次读到的位置。
func (t *Trimmer) RunOnce(ctx context.Context) error {
	readers, err := t.state.Readers(ctx)
	if err != nil {
		return err
	}
	if len(readers) == 0 {
		return fmt.Errorf("%w: 读者名单为空，不裁剪", ErrUnregistered)
	}
	// 各分区、两级日志互不影响。一个分区的身份矛盾不能阻止其他日志裁剪，否则它们写满后会拒绝全部上报。
	var g errgroup.Group
	g.SetLimit(8)
	failed := make([]error, t.log.partitions)
	for p := range failed {
		g.Go(func() error {
			failed[p] = errors.Join(t.standard(ctx, p, readers), t.raw(ctx, p))
			return nil
		})
	}
	_ = g.Wait() // 错误已按分区保存
	if err := errors.Join(failed...); err != nil {
		return err
	}
	t.metrics.trimmed.Set(float64(t.log.clock.Now().Unix()))
	return nil
}

func (t *Trimmer) standard(ctx context.Context, p int, readers []string) error {
	low := uint64(math.MaxInt64)
	for _, name := range readers {
		at, err := t.state.ReaderPosition(ctx, name, p)
		if err != nil {
			return err
		}
		if at.Revision == 0 {
			return fmt.Errorf("%w: 读者 %s 缺少分区 %d 的位置，不裁剪", ErrUnregistered, name, p)
		}
		low = min(low, at.Sequence)
	}
	b, err := t.log.Bounds(ctx, mq.StreamTelemetry, p)
	if err != nil {
		return err
	}
	t.observe(mq.StreamTelemetry, p, b)
	if low > b.Last {
		return fmt.Errorf("%w: 分区 %d 的读者位置 %d 超过末尾 %d", ErrLost, p, low, b.Last)
	}
	// 末帧保存着恢复写入所需的来源终点，始终保留。
	if b.Last == 0 {
		return nil
	}
	if target := min(low, b.Last-1); target >= b.First && target > 0 {
		return t.log.purge(ctx, mq.StreamTelemetry, p, target, b.Last)
	}
	return nil
}

func (t *Trimmer) raw(ctx context.Context, p int) error {
	mark, err := t.state.SourcePosition(ctx, p)
	if err != nil {
		return err
	}
	b, err := t.log.Bounds(ctx, mq.StreamTelemetryRaw, p)
	if err != nil {
		return err
	}
	t.observe(mq.StreamTelemetryRaw, p, b)
	target := uint64(max(mark.Complete(), 0))
	if target > b.Last {
		return fmt.Errorf("%w: 分区 %d 的来源位置 %d 超过末尾 %d", ErrLost, p, target, b.Last)
	}
	if target >= b.First && target > 0 {
		return t.log.purge(ctx, mq.StreamTelemetryRaw, p, target, b.Last)
	}
	return nil
}

// observe 估算剩余容量按当前写入速率可以维持的时间。
func (t *Trimmer) observe(kind string, p int, b Bounds) {
	if b.MaxBytes == 0 {
		return
	}
	key := kind + "." + strconv.Itoa(p)
	now := t.log.clock.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	prev, ok := t.last[key]
	cur := usage{at: now, last: b.Last, bytes: prev.bytes}
	if kept := b.Last - b.First + 1; ok && b.First > 0 && kept > 0 && b.Last >= prev.last {
		if elapsed := now.Sub(prev.at).Seconds(); elapsed > 0 {
			rate := float64(b.Last-prev.last) * float64(b.Bytes) / float64(kept) / elapsed
			// 按约 30 秒平滑，避免单次裁剪间隔内的抖动触发告警。
			weight := min(elapsed/30, 1)
			cur.bytes = prev.bytes + weight*(rate-prev.bytes)
		}
	}
	t.last[key] = cur
	remain := math.Inf(1)
	if cur.bytes > 0 {
		remain = float64(b.MaxBytes-min(b.Bytes, b.MaxBytes)) / cur.bytes
	}
	t.metrics.buffer.WithLabelValues(kind, strconv.Itoa(p)).Set(remain)
}
