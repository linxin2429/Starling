// Package security 汇总可信租户的 MQTT 认证拒绝与异常短连接。
// 热路径只做有界内存记录，封桶与上报由独立任务负责。
package security

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

const (
	shards      = 64
	perShard    = 256
	queueSize   = 4096
	workerCount = 8
)

// Window 是一次启动中一个租户的不可变计数，重试不能重分配请求号。
type Window struct {
	TenantID, BootID, RequestID uuid.UUID
	Start, End                  time.Time
	AuthFailures, ShortSessions int64
	Complete, Retired           bool
	quiet                       bool
}

// Reporter 将封桶后的计数提交给 device。
type Reporter interface {
	Report(ctx context.Context, w Window) error
}

// Observer 按固定结果记录上报次数。
type Observer interface{ SecurityReport(result string) }

// Collector 属于单个节点的本次启动。每片容量固定，拒绝将内存压力转嫁给认证入口。
type Collector struct {
	clock   clock.Clock
	boot    uuid.UUID
	sink    Reporter
	metrics Observer
	queue   chan Window
	buckets [shards]partition
}

type partition struct {
	mu      sync.Mutex
	tenants map[uuid.UUID]*tenant
}

type tenant struct {
	first, last, acked time.Time
	active, idle       int
	lost               bool
	slots              [2]counts
}

type counts struct {
	end           time.Time
	failed, short int64
}

// New 在一次启动时创建唯一的 boot_id。
func New(clk clock.Clock, sink Reporter, metrics Observer) *Collector {
	c := &Collector{clock: clk, sink: sink, metrics: metrics, boot: idgen.New(), queue: make(chan Window, queueSize)}
	for i := range c.buckets {
		c.buckets[i].tenants = make(map[uuid.UUID]*tenant)
	}
	return c
}

func (c *Collector) partition(id uuid.UUID) *partition {
	return &c.buckets[id[15]%shards]
}

// Reject 只接收在设备与产品归属一致后产生的凭证验证失败。
func (c *Collector) Reject(id uuid.UUID) { c.record(id, c.clock.Now(), 0, true, false) }

// Open 记录一次已通过身份验证并完成登记的会话。
func (c *Collector) Open(id uuid.UUID, at time.Time) { c.record(id, at, 1, false, false) }

// Close 以异常断开时刻归桶，排除主动踢线、正常退出、限流和计划摘流。
func (c *Collector) Close(id uuid.UUID, start, end time.Time, reason biz.Reason) {
	abnormal := reason == biz.ConnectionLost || reason == biz.KeepaliveTimeout || reason == biz.ProtocolError
	short := abnormal && !end.Before(start) && end.Sub(start) <= 30*time.Second
	c.record(id, end, -1, false, short)
}

func (c *Collector) record(id uuid.UUID, at time.Time, delta int, failed, short bool) {
	if id == uuid.Nil {
		return
	}
	end := at.UTC().Truncate(time.Minute).Add(time.Minute)
	p := c.partition(id)
	p.mu.Lock()
	defer p.mu.Unlock()
	lane := p.tenants[id]
	if lane == nil {
		if len(p.tenants) >= perShard {
			c.metrics.SecurityReport("dropped")
			return
		}
		lane = &tenant{first: end}
		p.tenants[id] = lane
	}
	lane.active = max(0, lane.active+delta)
	lane.idle = 0
	if !end.After(lane.last) {
		lane.lost = true
		c.metrics.SecurityReport("dropped")
		return
	}
	slot := &lane.slots[end.Minute()%2]
	if !slot.end.IsZero() && !slot.end.Equal(end) {
		lane.lost = true
		c.metrics.SecurityReport("dropped")
		if slot.end.After(end) {
			return
		}
		*slot = counts{}
	}
	slot.end = end
	if failed && slot.failed < math.MaxInt64 {
		slot.failed++
	}
	if short && slot.short < math.MaxInt64 {
		slot.short++
	}
}

func (c *Collector) seal(end time.Time) {
	for i := range c.buckets {
		p := &c.buckets[i]
		p.mu.Lock()
		for id, lane := range p.tenants {
			if lane.first.After(end) || !end.After(lane.last) {
				continue
			}
			w := lane.window(id, c.boot, end)
			select {
			case c.queue <- w:
			default:
				lane.lost = true
				c.metrics.SecurityReport("dropped")
			}
		}
		p.mu.Unlock()
	}
}

func (t *tenant) window(id, boot uuid.UUID, end time.Time) Window {
	start := end.Add(-time.Minute)
	w := Window{
		TenantID: id, BootID: boot, RequestID: uuid.New(), Start: start, End: end,
		Complete: !t.lost && t.last.Equal(start) && t.acked.Equal(start),
	}
	// 在封桶时一起冻结退场证据，重试期间的新活动不得改写原请求。
	w.quiet = w.Complete && t.quiet()
	w.Retired = w.quiet && t.idle == 4
	t.last, t.lost = end, false
	for i := range t.slots {
		b := &t.slots[i]
		if b.end.Equal(end) {
			w.AuthFailures, w.ShortSessions = b.failed, b.short
		}
		if !b.end.After(end) {
			*b = counts{}
		}
	}
	return w
}

func (t *tenant) quiet() bool {
	return t.active == 0 && !t.lost && t.slots[0].end.IsZero() && t.slots[1].end.IsZero()
}
