// Package latest 实现最新值快速写入与异步回填。只在时序写入已确认且全部库查询成功时写入完整标记。
package latest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// ErrUnavailable 表示设备所在的最新值分片整体不可写。
var ErrUnavailable = errors.New("最新值分片不可写")

// Trigger 记录首次发现缺少回填标记时的事件位置与物模型版本。
type Trigger struct {
	ingest.Device
	Version  int64
	Stream   string
	Sequence uint64
	FillID   uuid.UUID
	FillTime time.Time
}

// Report 是一条待合并的属性上报。
type Report struct {
	Trigger
	Points   []ingest.Point
	MID      uuid.UUID
	Received time.Time
	Backfill bool
}

// Merged 是一条上报的合并结果。Complete 表示该设备已有回填标记。
type Merged struct {
	Complete bool
	FillID   uuid.UUID
	FillTime time.Time
	Err      error
}

// Store 以采样时间为准原子合并属性；只有 MarkBackfilled 写入完整标记。
// Apply 一次提交整批上报，结果与输入一一对应。
type Store interface {
	Apply(ctx context.Context, reports []Report) []Merged
	MarkBackfilled(ctx context.Context, d ingest.Device, points []ingest.Point) error
}

// Samples 同时记录可用于展示的值和本次查询是否实际覆盖目录内的所有物理列。
// 缺少子表或列时，空值仍可按旧契约展示，但不能用于缩短证明等待时间。
type Samples struct {
	Points     []ingest.Point
	AllColumns bool
}

// History 对单个库查询各列自己的采样时刻。
type History interface {
	Load(ctx context.Context, d ingest.Device, db route.Database, dir schema.Directory,
		now time.Time) (Samples, error)
}

// Floor 查询某个分区的已确认流序号。
type Floor interface {
	ConsumerAckFloor(ctx context.Context, stream, durable string) (uint64, error)
}

// Dependencies 是最新值快速路径与异步恢复各自需要的依赖。
type Dependencies struct {
	Clock   clock.Clock
	Store   Store
	History History
	Routes  schema.Router
	Schemas interface {
		Directory(context.Context, uuid.UUID, uuid.UUID, int64) (schema.Directory, error)
	}
	Proof               ProofGuard
	Floor               Floor
	Valkey, TD, Product *circuit.Breaker
	Observe             func(result string)
	Length              func(n int)
}

// Config 控制回填并发、排队设备数与等待时长。
type Config struct {
	Concurrency, Queue int
	Wait               time.Duration
}

type checkpoint struct {
	at       time.Time
	sequence uint64
	err      error
}

// Queue 以设备为粒度去重，正在回填的设备不会重复排队。
type Queue struct {
	cfg    Config
	deps   Dependencies
	jobs   chan Trigger
	mu     sync.Mutex
	active map[ingest.Device]bool
	floors map[string]checkpoint
	reads  singleflight.Group
}

// New 创建有上限的回填队列。
func New(cfg Config, deps Dependencies) *Queue {
	return &Queue{
		cfg: cfg, deps: deps, jobs: make(chan Trigger, cfg.Queue), active: make(map[ingest.Device]bool),
		floors: make(map[string]checkpoint),
	}
}

// Apply 只等待整批最新值写入，逐条返回结果。回填拥塞与时序库故障不会阻塞新属性。
// 熔断按不可写的上报数累计，全部计入后才返回，调用方据此统一决定失败上报的去向。
func (q *Queue) Apply(ctx context.Context, reports []Report) []error {
	merged := q.deps.Store.Apply(ctx, reports)
	errs := make([]error, len(reports))
	for i := range reports {
		r := &reports[i]
		if err := merged[i].Err; err != nil {
			q.writeFailure(r.Device, err)
			errs[i] = fmt.Errorf("合并最新值: %w", err)
			continue
		}
		q.deps.Valkey.Success(circuit.Write)
		if !merged[i].Complete {
			trigger := r.Trigger
			trigger.FillID, trigger.FillTime = merged[i].FillID, merged[i].FillTime
			q.enqueue(trigger)
		}
	}
	return errs
}

func (q *Queue) writeFailure(d ingest.Device, err error) {
	if errors.Is(err, ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) {
		q.deps.Valkey.Failure(circuit.Write, circuit.Target{TenantID: d.TenantID, ID: d.DeviceID})
	}
}

func (q *Queue) enqueue(t Trigger) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.active[t.Device] {
		return
	}
	select {
	case q.jobs <- t:
		q.active[t.Device] = true
		q.deps.Length(len(q.jobs))
	default:
		q.deps.Observe("queue_full")
	}
}

// Run 驱动固定数量的后台工作者。进程退出时未回填的键没有标记，下次事件可重新触发。
func (q *Queue) Run(ctx context.Context) error {
	var group sync.WaitGroup
	for range q.cfg.Concurrency {
		group.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case job := <-q.jobs:
					q.mu.Lock()
					q.deps.Length(len(q.jobs))
					q.mu.Unlock()
					result := q.fill(ctx, job)
					q.mu.Lock()
					delete(q.active, job.Device)
					q.mu.Unlock()
					q.deps.Observe(result)
				}
			}
		})
	}
	group.Wait()
	return nil
}

func (q *Queue) floor(ctx context.Context, stream string) (uint64, error) {
	result, err, _ := q.reads.Do(stream, func() (any, error) {
		q.mu.Lock()
		old, ok := q.floors[stream]
		q.mu.Unlock()
		if ok && q.deps.Clock.Since(old.at) < time.Second {
			return old.sequence, old.err
		}
		seq, err := q.deps.Floor.ConsumerAckFloor(ctx, stream, "data-writer-tdengine")
		// 查询失败同样按秒限频，防止 NATS 故障时每个工作者独立重试。
		q.mu.Lock()
		q.floors[stream] = checkpoint{at: q.deps.Clock.Now(), sequence: seq, err: err}
		q.mu.Unlock()
		return seq, err
	})
	if err != nil {
		return 0, fmt.Errorf("读取写入确认位置: %w", err)
	}
	value, ok := result.(uint64)
	if !ok {
		return 0, errors.New("非法确认序号")
	}
	return value, nil
}

func (q *Queue) wait(ctx context.Context, t Trigger) bool {
	ctx, cancel := context.WithTimeout(ctx, q.cfg.Wait)
	defer cancel()
	for {
		floor, err := q.floor(ctx, t.Stream)
		if err == nil && ctx.Err() == nil && floor >= t.Sequence {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-q.deps.Clock.After(time.Second):
		}
	}
}

func (q *Queue) fill(ctx context.Context, t Trigger) string {
	if q.deps.TD.IsOpen() {
		return "tdengine_open"
	}
	if !q.wait(ctx, t) {
		return "wait_timeout"
	}
	if q.deps.TD.IsOpen() {
		return "tdengine_open"
	}
	if q.deps.Product.IsOpen() {
		return "product_open"
	}
	dbs, err := q.deps.Routes.Databases(ctx, t.TenantID)
	if err != nil || len(dbs) == 0 {
		return "route_error"
	}
	dir, err := q.deps.Schemas.Directory(ctx, t.TenantID, t.ProductID, t.Version)
	if err != nil {
		return "schema_error"
	}
	return q.merge(ctx, t, dbs, dir)
}

func (q *Queue) merge(ctx context.Context, t Trigger, dbs []route.Database, dir schema.Directory) string {
	before := q.guard(ctx, t, dbs, dir)
	merged := make(map[string]ingest.Point, len(dir))
	now := q.deps.Clock.Now()
	for _, db := range dbs {
		if q.deps.TD.IsOpen() {
			return "tdengine_open"
		}
		samples, err := q.deps.History.Load(ctx, t.Device, db, dir, now)
		if err != nil {
			if errors.Is(err, ingest.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) {
				q.deps.TD.Failure(circuit.Read, circuit.Target{})
			}
			return "query_error"
		}
		q.deps.TD.Success(circuit.Read)
		before.Accelerated = before.Accelerated && samples.AllColumns
		for _, p := range samples.Points {
			if old, ok := merged[p.ID]; !ok || !p.Time.Before(old.Time) {
				merged[p.ID] = p
			}
		}
	}
	verified := before.checked(q.guard(ctx, t, dbs, dir))
	if err := q.mark(ctx, t, slices.Collect(maps.Values(merged)), verified); err != nil {
		q.writeFailure(t.Device, err)
		return "valkey_error"
	}
	if t.FillID != uuid.Nil && !verified.Complete {
		return "unproven"
	}
	return "succeeded"
}
