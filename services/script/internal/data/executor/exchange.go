package executor

import (
	"context"
	"errors"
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
}

type response struct {
	timing frame.Timing
	result biz.Result
	err    error
}

func (p *child) roundTrip(req frame.Frame, want frame.Kind) response {
	if err := req.Write(p.in); err != nil {
		return response{err: err}
	}
	f, err := frame.Read(p.out)
	if err != nil {
		return response{err: err}
	}
	t, r, err := f.Response(want)
	return response{timing: t, result: r, err: err}
}

// 一次只等待一个操作。到时限后按实际 CPU 时间延长，最长到 250 ms 或本批截止时间。
func (p *child) exchange(ctx context.Context, req frame.Frame, want frame.Kind, wall, cpu time.Duration) reply {
	start := p.clk.Now()
	base, err := process.CPU(p.pid)
	if err != nil {
		return p.died(start)
	}
	ch := make(chan response, 1)
	go func() { ch <- p.roundTrip(req, want) }()
	timer := p.clk.NewTimer(wall)
	defer timer.Stop()
	for {
		select {
		case res := <-ch:
			if res.err != nil {
				return p.died(start)
			}
			return reply{result: res.result, used: min(res.timing.CPU, res.timing.Wall)}
		case <-ctx.Done():
		case <-timer.C():
		}
		elapsed := p.clk.Since(start)
		used, err := process.CPU(p.pid)
		if err != nil || p.dead() {
			r := p.died(start)
			<-ch
			return r
		}
		used -= base
		if extra := extension(elapsed, used, cpu); ctx.Err() == nil && extra > 0 {
			timer.Reset(extra)
			continue
		}
		// 如果管道结果已经到达，优先读取，避免繁忙宿主调度延迟导致误杀。
		select {
		case res := <-ch:
			if res.err != nil {
				return p.died(start)
			}
			return reply{result: res.result, used: min(res.timing.CPU, res.timing.Wall)}
		default:
			p.stop(false)
			<-ch
		}
		return interrupted(ctx, elapsed, used, cpu)
	}
}

// extension 只补足因 CPU 竞争而未使用的时长，不得突破进程外的墙钟上限。
func extension(elapsed, used, limit time.Duration) time.Duration {
	return max(0, min(biz.MaxWallTime-elapsed, limit-used))
}

func interrupted(ctx context.Context, elapsed, used, limit time.Duration) reply {
	r := reply{used: min(elapsed, used), failure: biz.ReasonTimeout}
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
