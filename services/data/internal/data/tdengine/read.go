package tdengine

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
)

// Reads 在 writer 的回填与探测之间协调驱动连接。查询发出前先预留一个可能超时的名额，
// 否则一批同时超时的查询会在登记 Pending 前穿过限制。完成通知由 tdx 关闭，无常驻监听协程。
type Reads struct {
	Client tdx.Querier
	mu     sync.Mutex
	slots  [4]readSlot
}

type readSlot struct {
	signal  <-chan struct{}
	pending bool
}

func finished(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func (r *Reads) reserve() (func(<-chan struct{}), [4]<-chan struct{}, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var wait [4]<-chan struct{}
	blocked := true
	for i := range r.slots {
		s := &r.slots[i]
		if s.signal == nil || finished(s.signal) {
			ready := make(chan struct{})
			*s = readSlot{signal: ready}
			return func(done <-chan struct{}) {
				r.mu.Lock()
				defer r.mu.Unlock()
				*s = readSlot{signal: done, pending: done != nil}
				close(ready)
			}, wait, false
		}
		wait[i] = s.signal
		blocked = blocked && s.pending
	}
	return nil, wait, blocked
}

// acquire 正常执行的请求占满名额时等待其完成；四个驱动都滞留时直接返回不可用。
func (r *Reads) acquire(ctx context.Context) (func(<-chan struct{}), error) {
	for ctx.Err() == nil {
		release, wait, blocked := r.reserve()
		if release != nil {
			return release, nil
		}
		if blocked {
			return nil, ingest.ErrUnavailable
		}
		select {
		case <-ctx.Done():
		case <-wait[0]:
		case <-wait[1]:
		case <-wait[2]:
		case <-wait[3]:
		}
	}
	return nil, ctx.Err()
}

// Probe 在独立连接上探测可用性，不与业务查询竞争连接。
func (r *Reads) Probe(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	release, err := r.acquire(ctx)
	if err != nil {
		return err
	}
	done, err := r.Client.ServerStatusWithDone(ctx)
	release(done)
	if err != nil {
		return fmt.Errorf("探测 TDengine: %w", err)
	}
	return nil
}
