// Package dispatch 负责租户轮转、指令开环下发和平台时钟抽样。
package dispatch

import (
	"context"
	"math"
	"math/rand/v2"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/clock"
)

// Device 只包含下发和抽样所需的身份。连接时间为零表示当前不在线。
type Device struct {
	TenantID, DeviceID string
	AcceptedMS         func() int64
}

// Request 是单次北向命令；Nonce 和签名由适配器在每次调用时生成。
type Request struct {
	TenantID, DeviceID, Kind string
	TTL, SyncTimeout         time.Duration
	Number                   int64
}

// Platform 不进行写请求的自动重试。
type Platform interface {
	Send(ctx context.Context, r Request) (mid, result string)
	ChangeTime(ctx context.Context, tenant, id string) (int64, error)
}

type queue struct {
	devices []Device
	next    int
}

// Runner 为所有租户共享一个有限并发的北向发送队列。
type Runner struct {
	platform       Platform
	clk            clock.Clock
	cfg            scenario.Downlink
	queues         []queue
	next           int
	order          []string
	count          int64
	fraction, rate float64
	jobs           errgroup.Group
	record         func(int, ledger.Command)
}

// New 在租户之间交替下发，每个租户只轮询本分片拥有的设备。
func New(s *scenario.Scenario, devices []Device, platform Platform, clk clock.Clock,
	record func(int, ledger.Command),
) *Runner {
	r := &Runner{platform: platform, clk: clk, cfg: s.Downlink, record: record}
	r.jobs.SetLimit(1024)
	if s.Downlink.Rate == 0 || len(devices) == 0 {
		return r
	}
	r.rate = float64(s.Downlink.Rate) * float64(len(devices)) / float64(s.Count())
	tenants := map[string]int{}
	for _, d := range devices {
		i, ok := tenants[d.TenantID]
		if !ok {
			i = len(r.queues)
			tenants[d.TenantID] = i
			r.queues = append(r.queues, queue{})
		}
		r.queues[i].devices = append(r.queues[i].devices, d)
	}
	rnd := rand.New(rand.NewPCG(*s.Seed, 861)) //nolint:gosec // G404：只用于可复现的分布
	for i := range r.queues {
		devices := r.queues[i].devices
		rnd.Shuffle(len(devices), func(i, j int) { devices[i], devices[j] = devices[j], devices[i] })
	}
	mix := r.cfg.Mix
	for range mix.PropertySet {
		r.order = append(r.order, "property_set")
	}
	for range mix.ServiceAsync {
		r.order = append(r.order, "service_async")
	}
	for range mix.ServiceSync {
		r.order = append(r.order, "service_sync")
	}
	rnd.Shuffle(len(r.order), func(i, j int) { r.order[i], r.order[j] = r.order[j], r.order[i] })
	return r
}

func (r *Runner) request() Request {
	q := &r.queues[r.next]
	r.next = (r.next + 1) % len(r.queues)
	d := q.devices[q.next]
	q.next = (q.next + 1) % len(q.devices)
	kind := r.order[r.count%int64(len(r.order))]
	r.count++
	return Request{
		TenantID: d.TenantID, DeviceID: d.DeviceID, Kind: kind, Number: r.count,
		TTL: r.cfg.TTL, SyncTimeout: r.cfg.SyncTimeout,
	}
}

// Step 在一个时间片内启动应有的下发。并发耗尽时不阻塞负载生成，返回实际启动数供有效性检查。
func (r *Runner) Step(ctx context.Context, phase int, duration time.Duration, ratio float64) (float64, int) {
	target := r.rate * ratio * duration.Seconds()
	r.fraction += target
	planned := int(math.Floor(r.fraction + 1e-9))
	r.fraction -= float64(planned)
	issued := 0
	for range planned {
		req := r.request()
		if !r.jobs.TryGo(func() error {
			start := r.clk.Now()
			mid, result := r.platform.Send(ctx, req)
			r.record(phase, ledger.Command{
				ID: mid, Kind: req.Kind, DeviceID: req.DeviceID, Result: result,
				SentMS: start.UnixMilli(), ElapsedMS: r.clk.Since(start).Milliseconds(),
			})
			return nil
		}) {
			break
		}
		issued++
	}
	return target, issued
}

// Wait 等待正在发送的北向请求，结果按次记录，不把平台业务错误视为运行错误。
func (r *Runner) Wait() error { return r.jobs.Wait() }

// Clocks 以每秒不超过 10 次抽查平台最近的状态变化时间。在查询期间变更连接的样本顺延。
func Clocks(ctx context.Context, devices []Device, p Platform, clk clock.Clock) bool {
	return checkClocks(ctx, devices, p, clk, 999)
}

// SampleClocks 对双属性运行施加跨主机时钟偏差上限，拒绝缺少时钟样本。
func SampleClocks(ctx context.Context, devices []Device, p Platform, clk clock.Clock) bool {
	return len(devices) > 0 && checkClocks(ctx, devices, p, clk, scenario.ClockToleranceMS)
}

// ObserveClock 从建连前至排空后采集 UTC 时间和单调耗时。半分钟采一次，为调度抖动留出余量。
func ObserveClock(ctx context.Context, clk clock.Clock) []ledger.ClockObservation {
	start := clk.Now()
	out := []ledger.ClockObservation{{AtMS: start.UnixMilli()}}
	tick := clk.NewTicker(30 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
		case <-tick.C():
		}
		now := clk.Now()
		out = append(out, ledger.ClockObservation{AtMS: now.UnixMilli(), ElapsedMS: now.Sub(start).Milliseconds()})
		if ctx.Err() != nil {
			return out
		}
	}
}

func checkClocks(ctx context.Context, devices []Device, p Platform, clk clock.Clock, limit int64) bool {
	count := min(100, len(devices))
	needed := count
	if count == 0 {
		return true
	}
	stride := len(devices) / count
	for {
		a, b := len(devices), stride
		for b != 0 {
			a, b = b, a%b
		}
		if a == 1 {
			break
		}
		stride++
	}
	tick := clk.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for i := range len(devices) {
		d := devices[i*stride%len(devices)]
		t := d.AcceptedMS()
		if t <= 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return false
		case <-tick.C():
		}
		remote, err := p.ChangeTime(ctx, d.TenantID, d.DeviceID)
		if d.AcceptedMS() != t {
			continue
		}
		if err != nil || remote-t > limit || remote-t < -limit {
			return false
		}
		needed--
		if needed == 0 {
			return true
		}
	}
	return needed == 0
}
