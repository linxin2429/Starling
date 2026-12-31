package job

import (
	"time"

	"github.com/google/uuid"
)

// Bucket 只属于当前选主循环，取得租约时从空桶开始。
// 以“台 × 分钟内的纳秒数”保存余量，分数令牌不因频繁轮询而丢失。
type Bucket struct {
	at            time.Time
	rate, balance int64
}

// NewBucket 使用已经校验的每分钟平台上限（60～60000）。
func NewBucket(now time.Time, rate int64) Bucket { return Bucket{at: now, rate: rate} }

// Allocate 按本轮轮转顺序分配平台令牌，先平均分配，再按原顺序消化剩余量。
func (b *Bucket) Allocate(now time.Time, demand []int64) []int64 {
	if len(demand) == 0 {
		return nil
	}
	if now.After(b.at) {
		b.balance = min(b.rate*int64(time.Second), b.balance+b.rate*int64(min(now.Sub(b.at), time.Second)))
		b.at = now
	}
	out := make([]int64, len(demand))
	left := b.balance / int64(time.Minute)
	n := int64(len(demand))
	share := (left + n - 1) / n
	for _, capPerJob := range []int64{share, left} {
		for i, d := range demand {
			take := min(left, capPerJob, max(0, d-out[i]))
			out[i] += take
			left -= take
			b.balance -= take * int64(time.Minute)
		}
	}
	return out
}

// Budget 在任务行锁持有期间使用。候选按 retrying、ready 的顺序分别查询，
// 两次查询前各取一次 Limit，避免阶段已满时扫描首次放行队列。
type Budget struct {
	job              *Job
	now, base        time.Time
	interval         time.Duration
	available, first int64
	round            int
	stage            *int
}

// Budget 在复核 revision 后，以汇总进度执行失败率判定并重算额度。
// 游标使用 PostgreSQL 的微秒精度，间隔向上取整以保证存取后也不超速。
func (j *Job) Budget(now time.Time, p Progress, platform, batch int64) Budget {
	if !j.Evaluate(now, p) || !j.Window.Open(now) || j.RatePerMinute <= 0 {
		return Budget{}
	}
	now = now.Truncate(time.Microsecond)
	step := time.Duration((time.Minute.Microseconds()+j.RatePerMinute-1)/j.RatePerMinute) * time.Microsecond
	base := now.Add(-max(2*time.Second, step))
	if j.RolloutTAT.After(base) {
		base = j.RolloutTAT
	}
	n := max(0, min(int64(now.Sub(base)/step), j.MaxInFlight-p.InFlight(), platform, batch))
	first := n
	if j.staged() {
		first = max(0, min(n, j.Stages[j.StageIndex].target(p.Total())-p.Released))
	}
	return Budget{job: j, now: now, base: base, interval: step, available: n, first: first, round: j.EvaluationRound}
}

// Limit 返回本批对应队列还可放行的台数。
func (b Budget) Limit(state ExecutionState) int64 {
	switch state {
	case Retrying:
		return b.available
	case Ready:
		return min(b.first, b.available)
	default:
		return 0
	}
}

// Claim 只对占用成功的执行推进速率游标。gatewayBusy 含本批已占用的同网关设备。
func (b *Budget) Claim(e *Execution, mid, gateway uuid.UUID, gatewayBusy int64) (Lease, bool) {
	if b.Limit(e.State) == 0 || e.NextAt.After(b.now) || (e.State == Ready) != (e.StageIndex == nil) {
		return Lease{}, false
	}
	j := b.job
	if j.State != Running || j.EvaluationRound != b.round || mid == uuid.Nil {
		return Lease{}, false
	}
	if gateway != uuid.Nil && gatewayBusy >= j.MaxInFlightPerGateway {
		e.NextAt = b.now.Add(30 * time.Second)
		return Lease{}, false
	}
	if e.StageIndex == nil {
		// 同一批的首次放行共享不可变的阶段编号。后续推进只更新任务行。
		if b.stage == nil {
			index := j.StageIndex
			b.stage = &index
		}
		e.StageIndex = b.stage
		b.first--
	}
	b.available--
	b.base = b.base.Add(b.interval)
	j.RolloutTAT = b.base
	e.GatewayID = gateway
	return e.claim(j, b.now, mid), true
}
