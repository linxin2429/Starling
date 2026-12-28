// Package fleet 编排分片的建连、负载、断开动作与 SDK 生命周期。
package fleet

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/dispatch"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/clock"
)

// Driver 拥有一台设备的所有连接。停止后可以保留队列再次 Run。
type Driver interface {
	Run(ctx context.Context) error
	Submit(ctx context.Context, phase int, m load.Message, sample bool) error
	Reset() error
	Mute() bool
	Pending() bool
	Wait()
}

// Metrics 不接受设备 ID 或任意错误文本作为标签。
type Metrics interface {
	Connect(group, result string)
	Online(group string, delta int)
	Disconnect(group, by string)
	Queue(group string, delta int)
	Uplink(group, kind, result string)
	Resend(cause string, count int)
	Commit(group string, d time.Duration)
	Reply(group string, d time.Duration)
	Lag(d time.Duration)
	Downlink(group, result string)
	Command(kind, result string)
}

// Setup 是一次分片运行的显式依赖。
type Setup struct {
	Clock      clock.Clock
	API        dispatch.Platform
	Factory    func(*Slot) (Driver, error)
	Connection func(ledger.Connection)
	Metrics    Metrics
}

// Params 标识分片及其全局起点。
type Params struct {
	ID, Version, Host string
	Start             time.Time
	Shard             scenario.Shard
}

// Runner 管理全部设备，建连起点前先将 Manifest 持久化。
type Runner struct {
	Manifest ledger.Run
	Stats    *ledger.Stats
	Books    []*ledger.Device
	sc       *scenario.Scenario
	deps     Setup
	slots    []Slot
	balances []load.Balance
	start    time.Time
	schedule *load.Schedule
	online   atomic.Int64
	closing  atomic.Bool
	phase    atomic.Int32
	changeMu sync.Mutex
	changed  []int
	actions  []action
	draining []action
	samples  atomic.Uint64
}

// New 使用与 provision 相同的顺序分配凭据；运行清单只含公开标识。
func New(sc *scenario.Scenario, c *provision.Catalog, p Params) (*Runner, error) {
	phases := sc.Timeline(p.Start)
	r := &Runner{
		sc: sc, start: p.Start,
		schedule: load.NewSchedule(sc, p.Shard), balances: make([]load.Balance, len(sc.Groups)),
	}
	r.Manifest = ledger.Run{
		ID: p.ID, Version: p.Version, Host: p.Host, Shard: p.Shard.String(), Scenario: sc.Name, Digest: sc.Digest,
		StartMS: p.Start.UnixMilli(), EndMS: phases[len(phases)-1].EndMS, Phases: phases,
		ExpectDisconnect: sc.ExpectServerDisconnect, Sampling: r.schedule.Plan,
	}
	if plan := r.Manifest.Sampling; plan != nil {
		for i := range plan.Lanes {
			lane := &plan.Lanes[i]
			product := c.Find(lane.Key)
			if product == nil {
				return nil, errors.New("双属性计划缺少产品凭据")
			}
			lane.TenantID, lane.ProductID = product.TenantID, product.ProductID
		}
	}
	names := make([]string, len(sc.Groups))
	for i := range sc.Groups {
		names[i] = sc.Groups[i].Name
	}
	indices := map[string]int{}
	count := 0
	for range sc.Devices(p.Shard) {
		count++
	}
	if count == 0 {
		return nil, errors.New("分片没有设备")
	}
	r.Manifest.Devices = count
	r.slots = make([]Slot, count)
	r.Books = make([]*ledger.Device, count)
	i := 0
	for d := range sc.Devices(p.Shard) {
		product := c.Find(d.Key)
		if product == nil || len(c.Devices[product.ProductID]) <= d.Ordinal {
			return nil, errors.New("设备凭据不足")
		}
		cred := &c.Devices[product.ProductID][d.Ordinal]
		k, found := indices[product.ProductID]
		if !found {
			k = len(r.Manifest.Products)
			indices[product.ProductID] = k
			r.Manifest.Products = append(r.Manifest.Products, ledger.Product{
				TenantID: product.TenantID, ProductID: product.ProductID,
				ProductKey: product.ProductKey, DebounceMS: product.DebounceMS,
				NeedsExt: product.Profile == "json32" && r.sc.Load.ExtRatio > 0,
			})
		}
		group := &r.Manifest.Products[k]
		group.Devices = append(group.Devices, cred.DeviceID)
		if r.Manifest.Sampling != nil {
			group.Slots = append(group.Slots, r.schedule.Slots[i])
		}
		r.initSlot(i, d, product, cred, group.NeedsExt)
		i++
	}
	r.Stats = ledger.NewStats(&r.Manifest, names)
	r.planActions()
	return r, nil
}

func (r *Runner) initSlot(i int, d scenario.Device, product *provision.Product, cred *provision.Credential, ext bool) {
	book := ledger.NewDevice(cred.DeviceID, product.TenantID, product.ProductID,
		r.Manifest.StartMS, r.Manifest.EndMS, ext)
	r.Books[i] = book
	r.slots[i] = Slot{
		Device: d, Product: product, Credential: cred, Group: &r.sc.Groups[d.Group], Book: book,
		owner: r, index: i, generator: load.NewGenerator(r.sc, d),
	}
}

// Execute 在各个 Run 和完成回调全部结束后才返回。未上线的分片保留无效结论和诊断记录。
func (r *Runner) Execute(ctx context.Context, deps Setup) error {
	r.deps = deps
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	workers, life := errgroup.WithContext(ctx)
	if r.Manifest.Sampling != nil {
		workers.Go(func() error {
			r.Manifest.Clock = dispatch.ObserveClock(life, deps.Clock)
			r.Stats.Check("clock_continuity", r.Manifest.ValidClock())
			return nil
		})
	}
	reports := make([]context.Context, len(r.slots))
	// SDK 为每条排队消息注册取消回调。按设备分散注册与注销，避免全体设备
	// 在同一个父上下文的子项表中竞争，特别是大量离线积压重新发出时。
	parents, release := reportParents(life, len(r.slots))
	defer release()
	err := r.connect(life, workers, reports, parents)
	online := err == nil && r.online.Load() == int64(len(r.slots))
	r.Stats.Check("online", online)
	var down *dispatch.Runner
	if online {
		down = r.startCommands(life, workers)
		q := r.newQueues(life, workers, reports)
		err = r.drive(life, down, q)
		if err != nil {
			cancel()
		}
		q.finish()
	}
	r.closing.Store(true)
	cancel()
	joined := workers.Wait()
	for i := range r.slots {
		s := &r.slots[i]
		if s.driver != nil {
			s.driver.Wait()
		}
		if !s.Book.Valid() {
			r.Stats.Check("records", false)
		}
	}
	if down != nil {
		err = errors.Join(err, down.Wait())
	}
	return errors.Join(err, joined)
}

func (r *Runner) connect(ctx context.Context, workers *errgroup.Group, reports, parents []context.Context) error {
	for i := range r.slots {
		s := &r.slots[i]
		at := r.sc.ConnectAt(r.start, s.Device)
		if err := until(ctx, r.deps.Clock, at); err != nil {
			return err
		}
		driver, err := r.deps.Factory(s)
		if err != nil {
			return fmt.Errorf("创建设备 %s: %w", s.Credential.DeviceID, err)
		}
		s.driver = driver
		reports[i] = parents[i%len(parents)]
		if s.canFinish || s.Group.Lost.StayOfflineRatio > 0 {
			s.canStop = true
			reports[i], s.stopReports = context.WithCancel(reports[i])
		}
		workers.Go(func() error {
			if s.canStop {
				return s.controlled(ctx)
			}
			return s.run(ctx)
		})
	}
	return until(ctx, r.deps.Clock, time.UnixMilli(r.Manifest.Phases[0].StartMS))
}

func (r *Runner) startCommands(ctx context.Context, workers *errgroup.Group) *dispatch.Runner {
	targets := make([]dispatch.Device, len(r.slots))
	for i := range r.slots {
		d := &r.slots[i]
		targets[i] = dispatch.Device{
			DeviceID: d.Credential.DeviceID, TenantID: d.Product.TenantID,
			AcceptedMS: d.accepted.Load,
		}
	}
	workers.Go(func() error {
		check := dispatch.Clocks
		if r.Manifest.Sampling != nil {
			check = dispatch.SampleClocks
		}
		r.Stats.Check("clock", check(ctx, targets, r.deps.API, r.deps.Clock))
		return nil
	})
	return dispatch.New(r.sc, targets, r.deps.API, r.deps.Clock, func(phase int, c ledger.Command) {
		r.Stats.Command(phase, c)
		r.deps.Metrics.Command(c.Kind, c.Result)
	})
}

func until(ctx context.Context, clk clock.Clock, at time.Time) error {
	d := clk.Until(at)
	if d <= 0 {
		return ctx.Err()
	}
	t := clk.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C():
		return nil
	}
}
