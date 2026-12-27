package executor

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data/frame"
	"github.com/linxin2429/Starling/services/script/internal/data/process"
)

// exchange 的失败分为脚本资源类（failure）和调用方取消或预算不足（err）。
type reply struct {
	result  biz.Result
	used    time.Duration
	failure string
	err     error
	detail  []slog.Attr
}

type response struct {
	timing frame.Timing
	result biz.Result
	err    error
}

func (p *child) roundTrip(req frame.Frame, want frame.Kind) response {
	p.received.Store(false)
	if err := req.Write(p.in); err != nil {
		return response{err: err}
	}
	return p.receive(want)
}

func (p *child) receive(want frame.Kind) response {
	p.received.Store(false)
	f, err := frame.Read(p)
	if err != nil {
		return response{err: err}
	}
	t, r, err := f.Response(want)
	return response{timing: t, result: r, err: err}
}

// exchange 一问一答，用于编译与每批的第一条输入。
func (p *child) exchange(ctx context.Context, req frame.Frame, want frame.Kind, wall, cpu time.Duration) reply {
	start := p.clk.Now()
	base, err := process.CPU(p.pid)
	if err != nil {
		return p.died(start)
	}
	ch := make(chan response, 1)
	go func() { ch <- p.roundTrip(req, want) }()
	return p.await(ctx, ch, start, base, wall, cpu)
}

// await 一次只等待一个操作，base 是开始等待时子进程已用的 CPU 时间。
// 到时限后按实际 CPU 时间延长，最长到 250 ms 或本批截止时间。
func (p *child) await(ctx context.Context, ch <-chan response, start time.Time, base time.Duration,
	wall, cpu time.Duration,
) reply {
	timer := p.clk.NewTimer(wall)
	defer timer.Stop()
	arrived := false
	for {
		select {
		case res := <-ch:
			return p.completed(res, start, cpu)
		case <-ctx.Done():
		case <-timer.C():
		}
		elapsed := p.clk.Since(start)
		used, err := process.CPU(p.pid)
		if err != nil || p.dead() {
			return p.ended(ch, start, cpu)
		}
		used -= base
		if extra := extension(elapsed, used, cpu); ctx.Err() == nil && extra > 0 {
			timer.Reset(extra)
			continue
		}
		// 响应已在管道中而读协程还没有得到调度时再等一次，避免把父进程的繁忙算作脚本超时。
		if !arrived && ctx.Err() == nil && p.arrived() {
			arrived = true
			timer.Reset(biz.HardTimeout)
			continue
		}
		// 如果管道结果已经到达，优先读取，避免繁忙宿主调度延迟导致误杀。
		select {
		case res := <-ch:
			return p.completed(res, start, cpu)
		default:
			p.stop(false)
			<-ch
		}
		return interrupted(ctx, elapsed, used, cpu)
	}
}

// ended 在子进程已经退出时取回当前操作的结果。子进程可能写出该结果之后才在下一条输入上退出，
// 因此先读完管道，没有结果时才由当前操作承担。
func (p *child) ended(ch <-chan response, start time.Time, limit time.Duration) reply {
	p.cancel()
	return p.completed(<-ch, start, limit)
}

func (p *child) completed(res response, start time.Time, limit time.Duration) reply {
	if res.err != nil {
		return p.died(start)
	}
	return reply{result: res.result, used: effective(res.timing, limit)}
}

// effective 是计入整批预算归因的耗时。CPU 争用会推迟子进程内的中断，
// 超过限额的部分不是脚本应得的预算，不计入。
func effective(t frame.Timing, limit time.Duration) time.Duration {
	return min(t.CPU, t.Wall, limit)
}

// extension 只补足因 CPU 竞争而未使用的时长，不得突破进程外的墙钟上限。
func extension(elapsed, used, limit time.Duration) time.Duration {
	return max(0, min(biz.MaxWallTime-elapsed, limit-used))
}

// 日志中的 CPU 时间远小于往返时长时，超时不是脚本自身的耗时造成的。
func interrupted(ctx context.Context, elapsed, used, limit time.Duration) reply {
	r := reply{used: min(elapsed, used), failure: biz.ReasonTimeout, detail: []slog.Attr{
		slog.Float64("elapsed_ms", float64(elapsed)/float64(time.Millisecond)),
		slog.Float64("cpu_ms", float64(used)/float64(time.Millisecond)),
	}}
	if errors.Is(ctx.Err(), context.Canceled) {
		r.err = ctx.Err()
	} else if elapsed < biz.MaxWallTime && used < limit {
		r.err = biz.ErrUnavailable
	}
	return r
}

func (p *child) died(start time.Time) reply {
	p.stop(false)
	return reply{used: p.clk.Since(start), failure: p.stderr.failure()}
}
