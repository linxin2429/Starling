// Package executor 管理固定数量的受限脚本子进程。每次调用独占一条管道，
// 父进程在子进程不再响应或失控分配内存时，仍能判定当前脚本的结果并补充槽位。
package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/linxin2429/Starling/pkg/buildinfo"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/script/internal/data/frame"
	"github.com/linxin2429/Starling/services/script/internal/data/process"
)

type child struct {
	pid      int
	clk      clock.Clock
	cancel   context.CancelFunc
	in       io.WriteCloser
	out      *os.File
	received atomic.Bool
	exited   chan struct{}
	stderr   firstLine
	stopOnce sync.Once
	exitErr  error
}

// firstLine 只保留标准错误的首行前 200 字节。后续内容仍读完，避免 Go 崩溃栈填满管道。
type firstLine struct {
	text []byte
	done bool
}

func (l *firstLine) Write(data []byte) (int, error) {
	if !l.done {
		before, _, found := bytes.Cut(data, []byte{'\n'})
		l.text = append(l.text, before[:min(200-len(l.text), len(before))]...)
		l.done = found || len(l.text) == 200
	}
	return len(data), nil
}

func (l *firstLine) failure() string {
	line := string(l.text)
	if strings.Contains(line, "out of memory") || strings.Contains(line, "cannot allocate memory") ||
		strings.HasPrefix(line, "SIGSEGV: segmentation violation") {
		return "memory"
	}
	return "crash"
}

func launch(ctx context.Context, cfg Options) (*child, error) {
	// 父进程有自己的摘流顺序。正常退出先关闭输入管道，超时时才由 cancel 终止进程。
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	cmd := exec.CommandContext(life, cfg.Executable, "worker", //nolint:gosec // 路径由 os.Executable 获取，参数只含受检数字
		"--memory-limit-bytes="+strconv.FormatUint(cfg.MemoryLimit, 10))
	// 每条输入使用新的运行时，默认的 GOGC 会让很小的堆频繁回收。堆的上界由 GOMEMLIMIT 控制。
	cmd.Env = []string{
		"TZ=UTC", "GOMAXPROCS=2", "GOTRACEBACK=none", "GOGC=400",
		"GOMEMLIMIT=" + strconv.FormatUint(cfg.MemoryLimit*3/4, 10),
	}
	p := &child{clk: cfg.Clock, cancel: cancel, exited: make(chan struct{})}
	cmd.Stderr = &p.stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("script: 创建输入管道: %w", err)
	}
	// 使用独立的读取端，cmd.Wait 在空闲时就能发现退出，不会关闭正被读取的响应。
	out, writer, err := os.Pipe()
	if err != nil {
		cancel()
		return nil, errors.Join(fmt.Errorf("script: 创建输出管道: %w", err), in.Close())
	}
	cmd.Stdout = writer
	if err := cmd.Start(); err != nil {
		cancel()
		return nil, errors.Join(fmt.Errorf("script: 启动执行子进程: %w", err), out.Close(), writer.Close())
	}
	p.in, p.out, p.pid = in, out, cmd.Process.Pid
	go func() {
		p.exitErr = cmd.Wait()
		close(p.exited)
	}()
	if err := writer.Close(); err != nil {
		p.stop(false)
		return nil, fmt.Errorf("script: 释放子进程管道写端: %w", err)
	}
	if err := p.handshake(ctx); err != nil {
		p.stop(false)
		return nil, err
	}
	return p, nil
}

func (p *child) handshake(ctx context.Context) error {
	ready := make(chan error, 1)
	go func() {
		f, err := frame.Read(p.out)
		switch {
		case err != nil:
			ready <- fmt.Errorf("script: 读取 READY: %w", err)
		case f.Kind != frame.Ready || string(f.Body) != buildinfo.Version:
			ready <- errors.New("script: 执行子进程就绪帧或构建版本不符")
		default:
			_, err = process.CPU(p.pid)
			ready <- err
		}
	}()
	t := p.clk.NewTimer(5 * time.Second)
	defer t.Stop()
	select {
	case err := <-ready:
		return err
	case <-ctx.Done():
		p.stop(false)
		return errors.Join(ctx.Err(), <-ready)
	case <-t.C():
		p.stop(false)
		return errors.Join(errors.New("script: 等待 READY 超时"), <-ready)
	}
}

// stop 同时收回管道与进程。超时终止时先发送 SIGKILL，解除可能阻塞的管道写入。
func (p *child) stop(graceful bool) {
	p.stopOnce.Do(func() {
		if graceful {
			if err := p.in.Close(); err == nil {
				select {
				case <-p.exited:
				case <-p.clk.After(time.Second):
				}
			}
		}
		p.cancel()
		<-p.exited
		// cmd.Wait 也会关闭输入端。管道此时已经没有任何可重试操作。
		_ = p.out.Close()
	})
}

func (p *child) dead() bool {
	select {
	case <-p.exited:
		return true
	default:
		return false
	}
}

// Read 从响应管道读取，并记录本次往返已收到数据。
func (p *child) Read(b []byte) (int, error) {
	n, err := p.out.Read(b)
	if n > 0 {
		p.received.Store(true)
	}
	return n, err
}

// arrived 判断子进程是否已开始写出本次响应。响应在执行结束后才写入，
// 读协程可能因父进程繁忙还没有取走它。
func (p *child) arrived() bool {
	if p.received.Load() {
		return true
	}
	conn, err := p.out.SyscallConn()
	if err != nil {
		return false
	}
	var pending int
	var queryErr error
	err = conn.Control(func(fd uintptr) {
		pending, queryErr = unix.IoctlGetInt(int(fd), unix.TIOCINQ)
	})
	return err == nil && queryErr == nil && pending > 0
}
