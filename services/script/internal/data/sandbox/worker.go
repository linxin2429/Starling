package sandbox

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/dop251/goja"

	"github.com/linxin2429/Starling/pkg/buildinfo"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data/cache"
	"github.com/linxin2429/Starling/services/script/internal/data/frame"
	"github.com/linxin2429/Starling/services/script/internal/data/process"
)

type worker struct {
	clk      clock.Clock
	programs *programs
	cache    *cache.LRU[string, *goja.Program]
	loaded   *goja.Program
}

func newWorker(clk clock.Clock) (*worker, error) {
	p, err := newPrograms()
	if err != nil {
		return nil, errors.New("script: 沙箱初始化失败")
	}
	if _, err := process.CPU(0); err != nil {
		return nil, err
	}
	return &worker{clk: clk, programs: p, cache: cache.New[string, *goja.Program](256, 1<<20)}, nil
}

// Serve 运行子进程。独立的读循环在父进程关闭管道时调用 onEOF，
// 命令入口在回调中直接退出，即使原生函数永远不返回也能被回收。
func Serve(r io.ReadCloser, w io.Writer, onEOF func()) error {
	worker, err := newWorker(clock.Real())
	if err != nil {
		return err
	}
	if err := (frame.Frame{Kind: frame.Ready, Body: []byte(buildinfo.Version)}).Write(w); err != nil {
		return fmt.Errorf("script: 写入就绪帧: %w", err)
	}

	// 父进程可以提前送入 MaxAhead 条输入，队列容得下它们，读循环始终能发现管道关闭。
	requests := make(chan frame.Frame, frame.MaxAhead)
	ended := make(chan error, 1)
	stop := make(chan struct{})
	go func() {
		ended <- readRequests(bufio.NewReader(r), requests, stop, onEOF)
		close(requests)
	}()
	for req := range requests {
		if err := worker.handle(req, w); err != nil {
			close(stop)
			return errors.Join(err, r.Close(), <-ended)
		}
	}
	return <-ended
}

func readRequests(r io.Reader, requests chan<- frame.Frame, stop <-chan struct{}, onEOF func()) error {
	for {
		req, err := frame.Read(r)
		if errors.Is(err, io.EOF) {
			if onEOF != nil {
				onEOF()
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("script: 读取请求: %w", err)
		}
		select {
		case requests <- req:
		case <-stop:
			return nil
		}
	}
}

func (w *worker) handle(req frame.Frame, out io.Writer) error {
	start := w.clk.Now()
	cpu, err := process.CPU(0)
	if err != nil {
		return err
	}
	var res biz.Result
	switch req.Kind {
	case frame.Load:
		key, code, err := req.Source()
		if err != nil {
			return err
		}
		res.Message = w.load(key, code)
	case frame.Run:
		fn, in, err := req.Input()
		if err != nil || w.loaded == nil {
			return frame.ErrInvalid
		}
		res, err = w.run(fn, in, cpu)
		if err != nil {
			return err
		}
	default:
		return frame.ErrInvalid
	}
	end, err := process.CPU(0)
	if err != nil {
		return err
	}
	timing := frame.Timing{Wall: w.clk.Since(start), CPU: end - cpu}
	if req.Kind == frame.Load {
		return frame.NewLoaded(timing, res.Message).Write(out)
	}
	return frame.NewResult(timing, res).Write(out)
}

func (w *worker) load(key, code string) string {
	w.loaded = nil
	if key != "" {
		if hit, ok := w.cache.Get(key); ok {
			w.loaded = hit
			return ""
		}
	}
	p, err := compile("tenant.js", code)
	if err != nil {
		return compileMessage(err)
	}
	w.loaded = p
	if key != "" {
		w.cache.Put(key, p, len(code))
	}
	return ""
}

func (w *worker) run(fn biz.Function, in biz.Input, startCPU time.Duration) (biz.Result, error) {
	r, err := w.programs.create(w.clk)
	if err != nil {
		return biz.Result{}, errors.New("script: 初始化运行时失败")
	}
	stop := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		w.interrupt(r.vm, startCPU, stop)
	}()
	res := r.run(w.programs, w.loaded, fn, in)
	close(stop)
	<-stopped
	return res, nil
}

// Interrupt 只在字节码边界生效。进程外还要限制编译和原生函数。
func (w *worker) interrupt(vm *goja.Runtime, start time.Duration, stop <-chan struct{}) {
	t := w.clk.NewTimer(biz.ExecutionTime)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C():
			cpu, err := process.CPU(0)
			if err != nil || cpu-start >= biz.ExecutionTime {
				vm.Interrupt("timeout")
				return
			}
			t.Reset(biz.ExecutionTime - (cpu - start))
		}
	}
}
