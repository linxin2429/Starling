package push

import (
	"errors"
	"fmt"
	"sync"
	"time"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
)

// timeIndex 在观察端用 mid 关联消息中的平台接收时间与客户端收到的每一份副本。
// 两条连接的读取次序不固定。先到客户端的消息暂存，同一个 mid 可以有多个接收者。
type timeIndex struct {
	mu        sync.Mutex
	open      bool
	byID      map[string]*trace
	samples   int64
	missing   int64
	histogram [5001]int64
}

type trace struct {
	first    time.Time
	received time.Time
	waiting  []time.Time
}

func (x *timeIndex) start() {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.byID = make(map[string]*trace)
	x.open = true
}

func (x *timeIndex) entry(mid string, now time.Time) *trace {
	e := x.byID[mid]
	if e == nil {
		e = &trace{first: now}
		x.byID[mid] = e
	}
	return e
}

func (x *timeIndex) source(mid string, at, now time.Time) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.open || mid == "" || at.IsZero() {
		return
	}
	e := x.entry(mid, now)
	e.received = at
	for _, arrival := range e.waiting {
		x.add(arrival.Sub(at))
	}
	e.waiting = nil
}

func (x *timeIndex) arrival(mid string, at time.Time) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.open {
		return
	}
	e := x.entry(mid, at)
	if e.received.IsZero() {
		e.waiting = append(e.waiting, at)
		return
	}
	x.add(at.Sub(e.received))
}

func (x *timeIndex) add(elapsed time.Duration) {
	// 向上取整，避免把略超阈值的样本归入阈值内。最后一个桶包括超过 5 秒的全部样本。
	bucket := (elapsed + time.Millisecond - 1) / time.Millisecond
	x.histogram[min(time.Duration(len(x.histogram)-1), max(0, bucket))]++
	x.samples++
}

func (x *timeIndex) expire(now time.Time) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for mid, e := range x.byID {
		if now.Sub(e.first) > 10*time.Second {
			x.missing += int64(len(e.waiting))
			delete(x.byID, mid)
		}
	}
}

func (x *timeIndex) finish() (int64, time.Duration, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.open = false
	for _, e := range x.byID {
		x.missing += int64(len(e.waiting))
	}
	x.byID = nil
	if x.samples == 0 || x.missing*1000 > x.samples {
		return x.samples, 0, fmt.Errorf("端到端时延样本无效，已匹配 %d，缺少平台时间 %d", x.samples, x.missing)
	}
	threshold := (x.samples*99 + 99) / 100
	for i, n := range &x.histogram {
		threshold -= n
		if threshold <= 0 {
			return x.samples, time.Duration(i) * time.Millisecond, nil
		}
	}
	return 0, 0, errors.New("端到端时延直方图计数不一致")
}

type counts struct {
	permissionAt                  time.Time
	firstReady                    time.Time
	disconnected                  time.Time
	reconnected                   time.Time
	restored                      time.Time
	ended                         time.Time
	suspended, active, loss, slow bool
	maxReconnect                  time.Duration
	interruptions                 int
	updates                       int64
	status                        int64
	commands                      int64
	offline                       int64
	firstOffline                  time.Time
	baselineErrors                int64
	terminal                      string
}

type observation struct {
	mu sync.Mutex
	counts
}

func (o *observation) snapshot() counts {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.counts
}

func (o *observation) ready(at time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.firstReady.IsZero() {
		o.firstReady = at
	}
	if !o.active && !o.disconnected.IsZero() {
		o.maxReconnect = max(o.maxReconnect, at.Sub(o.disconnected))
		o.reconnected = at
		o.disconnected = time.Time{}
	}
	o.active = true
}

func (o *observation) interrupted(at time.Time, slow bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.slow = o.slow || slow
	if o.active {
		o.active = false
		o.disconnected = at
		o.interruptions++
	}
}

func (o *observation) stop(at time.Time, reason string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.ended, o.terminal = at, reason
}

func (o *observation) updated(f *pushv1.ServerFrame, now time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	switch {
	case f.GetProperty() != nil:
		o.updates++
		o.restored = now
	case f.GetCommand() != nil:
		o.commands++
	case f.GetStatus() != nil:
		o.status++
		s := f.GetStatus()
		if s.GetState() == devicev1.DeviceConnectivity_STATE_OFFLINE && s.GetReason() == "node_down" {
			o.offline++
			if o.firstOffline.IsZero() {
				o.firstOffline = now
			}
		}
	case f.GetDataLoss() != nil:
		o.loss = true
	case f.GetSession().GetState() == pushv1.SessionStatus_STATE_REAUTHENTICATION_REQUIRED:
		o.permissionAt = now
	case f.GetSession().GetState() == pushv1.SessionStatus_STATE_SUSPENDED:
		o.suspended = true
	case f.GetError().GetReason() == "PUSH_CONSUMER_TOO_SLOW":
		o.slow = true
	}
}

func (o *observation) baseline(err error) {
	if err == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.baselineErrors++
}
