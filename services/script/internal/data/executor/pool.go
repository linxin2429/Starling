package executor

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data/process"
)

// Observer 报告子进程的生命周期。detail 是异常首行或超时时的耗时，只用于受限的服务日志。
type Observer interface {
	WorkerBusy(delta int)
	WorkerStartFailed(error)
	WorkerExit(key biz.Key, fn biz.Function, reason string, detail ...slog.Attr)
}

// Options 指定受限子进程的宿主、固定槽位数与内存上限。
type Options struct {
	Clock       clock.Clock
	Executable  string
	Slots       int
	MemoryLimit uint64
	Observer    Observer
	DataSize    func(pid int) (uint64, error)
}

// Pool 保持每个槽位恰好一个管理协程，即使没有请求也持续补充缺少的子进程。
type Pool struct {
	cfg      Options
	idle     chan *session
	failures atomic.Int64
	cancel   context.CancelFunc
	exited   chan struct{}
	stopping <-chan struct{}
}

var _ biz.Engine = (*Pool)(nil)

// Open 并发启动全部子进程。每个子进程都已设置资源限制、通过握手后才允许监听。
func Open(ctx context.Context, cfg Options) (*Pool, error) {
	if cfg.Clock == nil || cfg.Observer == nil || cfg.Slots < 1 || cfg.Slots > 32 || cfg.Executable == "" ||
		cfg.MemoryLimit < 256<<20 || cfg.MemoryLimit > 1<<30 {
		return nil, errors.New("script: 无效的子进程池参数")
	}
	if cfg.DataSize == nil {
		cfg.DataSize = process.DataSize
	}
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	p := &Pool{cfg: cfg, idle: make(chan *session), cancel: cancel, exited: make(chan struct{}), stopping: life.Done()}
	started := make(chan error, cfg.Slots)
	var group errgroup.Group
	for range cfg.Slots {
		group.Go(func() error {
			p.slot(life, started)
			return nil
		})
	}
	go func() {
		_ = group.Wait() // 槽位错误通过 started 与健康检查传递，管理协程只在退出时结束。
		close(p.exited)
	}()
	for range cfg.Slots {
		select {
		case err := <-started:
			if err == nil {
				continue
			}
			cancel()
			<-p.exited
			return nil, err
		case <-ctx.Done():
			cancel()
			<-p.exited
			return nil, ctx.Err()
		}
	}
	return p, nil
}

// Ready 在启动连续失败三次时报告不就绪，任意槽位启动成功都会恢复。
func (p *Pool) Ready(context.Context) error {
	if p.failures.Load() >= 3 {
		return errors.New("script: 子进程连续启动失败")
	}
	select {
	case <-p.stopping:
		return errors.New("script: 执行池正在关闭")
	default:
		return nil
	}
}

// Close 在 gRPC 摘流和在途请求完成后关闭全部子进程。
func (p *Pool) Close(ctx context.Context) error {
	p.cancel()
	select {
	case <-p.exited:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Acquire 等待任意空闲的可用槽位。key 和 fn 仅供故障归因，草稿不会作为缓存键发送。
func (p *Pool) Acquire(ctx context.Context, key biz.Key, fn biz.Function) (biz.Session, error) {
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-p.stopping:
			return nil, biz.ErrUnavailable
		case s := <-p.idle:
			s.key, s.fn = key, fn
			p.cfg.Observer.WorkerBusy(1)
			if s.proc.dead() {
				s.Release(func() {})
				continue
			}
			return s, nil
		}
	}
}

func (p *Pool) start(ctx context.Context) (*child, error) {
	w, err := launch(ctx, p.cfg)
	if err != nil {
		if ctx.Err() == nil {
			p.failures.Add(1)
			p.cfg.Observer.WorkerStartFailed(err)
		}
		return nil, err
	}
	p.failures.Store(0)
	return w, nil
}

func (p *Pool) slot(ctx context.Context, started chan<- error) {
	w, err := p.start(ctx)
	started <- err
	if err != nil {
		return
	}
	for ctx.Err() == nil {
		if w == nil {
			w = p.recoverSlot(ctx, err != nil)
			if w == nil {
				return
			}
			err = nil
		}
		s := &session{pool: p, proc: w, replace: make(chan chan *child), release: make(chan func(), 1)}
		select {
		case <-ctx.Done():
			w.stop(true)
			return
		case <-w.exited:
			p.reportExit(w, biz.Key{}, 0, w.stderr.failure())
			w.stop(false)
			w = nil
		case p.idle <- s:
			w, err = p.leased(ctx, s, w)
		}
	}
	if w != nil {
		w.stop(true)
	}
}

func (p *Pool) recoverSlot(ctx context.Context, backoff bool) *child {
	delay := 100 * time.Millisecond
	for ctx.Err() == nil {
		if backoff {
			select {
			case <-ctx.Done():
				return nil
			case <-p.cfg.Clock.After(delay):
			}
			delay = min(2*delay, 5*time.Second)
		}
		w, err := p.start(ctx)
		if err == nil {
			return w
		}
		backoff = true
	}
	return nil
}

// leased 直到 Release 前都归同一批独占。批中更换可以和当前条目的结果处理同时进行。
// 首次补充完成前不会归还租户执行数，即使本批已结束。
func (p *Pool) leased(ctx context.Context, s *session, w *child) (*child, error) {
	var err error
	for {
		select {
		case ready := <-s.replace:
			w, err = p.start(ctx)
			ready <- w
		case done := <-s.release:
			if w != nil && ctx.Err() == nil && p.recycle(w, s) {
				w, err = p.start(ctx)
			}
			done()
			return w, err
		}
	}
}

func (p *Pool) recycle(w *child, s *session) bool {
	n, err := p.cfg.DataSize(w.pid)
	switch {
	case w.dead():
		p.reportExit(w, s.key, s.fn, w.stderr.failure())
	case s.ahead != nil || err != nil || n > p.cfg.MemoryLimit/2:
		// 批次提前结束时，已经送入的输入还没有做完，子进程不能交给下一批。
		// 无法核实剩余内存时也必须更换，避免影响下一个租户。
		p.reportExit(w, s.key, s.fn, "recycle")
	default:
		return false
	}
	w.stop(true)
	return true
}

func (p *Pool) reportExit(w *child, key biz.Key, fn biz.Function, reason string, detail ...slog.Attr) {
	if reason == biz.ReasonCrash {
		text := string(w.stderr.text)
		if text == "" && w.exitErr != nil {
			text = w.exitErr.Error()
		}
		detail = append(detail, slog.String("runtime_error", text))
	}
	p.cfg.Observer.WorkerExit(key, fn, reason, detail...)
}
