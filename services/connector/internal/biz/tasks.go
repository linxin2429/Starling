package biz

import (
	"context"
	"sync"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
)

// Tasks 维护动态后台任务的退出信号与所有权。Stop 之后禁止启动新任务。
type Tasks struct {
	mu      sync.Mutex
	done    chan struct{}
	stopped bool
	group   sync.WaitGroup
}

// NewTasks 创建一个未停止的任务组。
func NewTasks() *Tasks { return &Tasks{done: make(chan struct{})} }

// Go 在未停止时启动任务，返回是否接收。
func (t *Tasks) Go(run func()) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		return false
	}
	t.group.Go(run)
	return true
}

// Done 在服务关闭时通知任务尽快结束。
func (t *Tasks) Done() <-chan struct{} { return t.done }

// Stop 停止接收新任务并等待已有任务全部返回。
func (t *Tasks) Stop() {
	t.mu.Lock()
	if !t.stopped {
		t.stopped = true
		close(t.done)
	}
	t.mu.Unlock()
	t.group.Wait()
}

// Delay 按注入的时钟等待，支持调用方取消与节点关闭。
func Delay(ctx context.Context, clk clock.Clock, d time.Duration, done <-chan struct{}) bool {
	timer := clk.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C():
		return true
	case <-ctx.Done():
		return false
	case <-done:
		return false
	}
}
