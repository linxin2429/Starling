package executor

import (
	"bytes"
	"context"

	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data/frame"
	"github.com/linxin2429/Starling/services/script/internal/data/process"
)

// stream 是已经提前送入管道的同批输入。子进程仍逐条执行，做完一条立即开始下一条，
// 不必等父进程得到调度。结果按送入次序取回，第一条没有结果的输入就是子进程退出时正在执行的输入。
type stream struct {
	proc    *child
	left    int
	results chan response
}

// send 一次写入全部输入，再逐条读取结果。结果通道容得下全部结果，
// 因此读协程在结果到齐或子进程停止后必定退出。
func (p *child) send(fn biz.Function, inputs []biz.Input) *stream {
	s := &stream{proc: p, left: len(inputs), results: make(chan response, len(inputs))}
	go func() {
		if err := p.write(fn, inputs); err != nil {
			s.results <- response{err: err}
			return
		}
		for range inputs {
			r := p.receive(frame.Result)
			s.results <- r
			if r.err != nil {
				return
			}
		}
	}()
	return s
}

func (p *child) write(fn biz.Function, inputs []biz.Input) error {
	var b bytes.Buffer
	for _, in := range inputs {
		if err := frame.NewRun(fn, in).Write(&b); err != nil {
			return err
		}
	}
	_, err := p.in.Write(b.Bytes())
	return err
}

// next 取回下一条的结果。结果已经到达时直接返回，否则从现在起按单条的时限等待。
func (s *stream) next(ctx context.Context) reply {
	s.left--
	start := s.proc.clk.Now()
	select {
	case r := <-s.results:
		return s.proc.completed(r, start, biz.ExecutionTime)
	default:
	}
	base, err := process.CPU(s.proc.pid)
	if err != nil {
		return s.proc.ended(s.results, start, biz.ExecutionTime)
	}
	return s.proc.await(ctx, s.results, start, base, biz.HardTimeout, biz.ExecutionTime)
}
