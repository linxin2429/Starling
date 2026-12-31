// Package job 实现批量任务的状态迁移和放行规则。调用方在同一事务中
// 读取加锁后的行、传入一次取到的时间和 ID，并提交行、进度增量与归档。
package job

// Progress 与 job_progress 的计数列一一对应。分片内允许负数，判定只使用所有分片的和。
type Progress struct {
	Waiting, Ready, Retrying, Releasing, InProgress int64
	Succeeded, Failed, TimedOut, Rejected, Canceled int64
	AlreadyApplied, Released                        int64
	Round                                           int
	Evaluated, EvaluatedFailed                      int64
}

func (p *Progress) countState(e *Execution) {
	switch e.State {
	case Waiting:
		p.Waiting++
	case Ready:
		p.Ready++
	case Retrying:
		p.Retrying++
	case Releasing:
		p.Releasing++
	case InProgress:
		p.InProgress++
	case Succeeded:
		p.Succeeded++
		if e.ErrorReason == alreadyApplied {
			p.AlreadyApplied++
		}
	case Failed:
		p.Failed++
	case TimedOut:
		p.TimedOut++
	case Rejected:
		p.Rejected++
	case Canceled:
		p.Canceled++
	}
}

// Contribution 返回一行对指定轮次的贡献。零值执行表示插入前不存在的行。
func Contribution(e *Execution, round int) Progress {
	p := Progress{Round: round}
	p.countState(e)
	if e.StageIndex != nil {
		p.Released++
	}
	if round > 0 && e.EvaluationRound == round {
		p.Evaluated++
		if e.LastResult == Failed || e.LastResult == TimedOut || e.LastResult == Rejected {
			p.EvaluatedFailed++
		}
	}
	return p
}

// Delta 用同一个轮次比较迁移前后的贡献，防止旧轮次的失败被扣到新轮次。
func Delta(before, after *Execution, round int) Progress {
	d := Contribution(after, round)
	d.add(Contribution(before, round), -1)
	return d
}

// Add 合并分片或增量。跨轮次只丢弃较早的评估值，状态变化一律累加。
// 读取任务时从 Progress{Round: 任务当前轮次} 开始合并。
func (p *Progress) Add(d Progress) {
	p.add(d, 1)
}

func (p *Progress) add(d Progress, sign int64) {
	p.Waiting += sign * d.Waiting
	p.Ready += sign * d.Ready
	p.Retrying += sign * d.Retrying
	p.Releasing += sign * d.Releasing
	p.InProgress += sign * d.InProgress
	p.Succeeded += sign * d.Succeeded
	p.Failed += sign * d.Failed
	p.TimedOut += sign * d.TimedOut
	p.Rejected += sign * d.Rejected
	p.Canceled += sign * d.Canceled
	p.AlreadyApplied += sign * d.AlreadyApplied
	p.Released += sign * d.Released
	if d.Round > p.Round {
		p.Round, p.Evaluated, p.EvaluatedFailed = d.Round, 0, 0
	}
	if d.Round == p.Round {
		p.Evaluated += sign * d.Evaluated
		p.EvaluatedFailed += sign * d.EvaluatedFailed
	}
}

// InFlight 是放行中和进行中的合计。
func (p Progress) InFlight() int64 { return p.Releasing + p.InProgress }

// Pending 是尚未结束的执行数，包含正在等待上线的设备。
func (p Progress) Pending() int64 { return p.Waiting + p.Ready + p.Retrying + p.InFlight() }

// Total 是百分比阶段取整的分母。
func (p Progress) Total() int64 {
	return p.Pending() + p.Succeeded + p.Failed + p.TimedOut + p.Rejected + p.Canceled
}
