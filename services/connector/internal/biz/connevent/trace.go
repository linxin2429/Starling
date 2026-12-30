package connevent

import (
	"context"
	"maps"
	"math"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// Traces 丢弃超过名额的追踪，不阻塞设备收发和会话回收。
type Traces struct {
	clock    clock.Clock
	pub      biz.Publisher
	tasks    *biz.Tasks
	metrics  *telemetry.Metrics
	slots    chan struct{}
	window   time.Duration
	mu       sync.Mutex
	attempts map[attemptKey]time.Time
	windows  map[string]map[bucket]*biz.Trace
}

type attemptKey struct {
	device uuid.UUID
	result biz.Result
}
type bucket struct {
	kind   biz.TraceKind
	reason biz.Reason
}

// NewTraces 创建独立的在途预算和按拒绝原因归并的窗口。
func NewTraces(cfg conf.Trace, pub biz.Publisher, clk clock.Clock, tasks *biz.Tasks,
	metrics *telemetry.Metrics,
) *Traces {
	return &Traces{
		clock: clk, pub: pub, tasks: tasks, metrics: metrics, slots: make(chan struct{}, cfg.Inflight),
		window: cfg.Window, attempts: make(map[attemptKey]time.Time), windows: make(map[string]map[bucket]*biz.Trace),
	}
}

// Connection 使用对应信封的 ID 和准确的发生时间。
func (t *Traces) Connection(ctx context.Context, e *biz.Envelope, detail string, code byte) {
	kind := biz.Connected
	if e.Kind == biz.DisconnectEvent {
		kind = biz.Disconnected
		t.flush(ctx, e.Session.ConnectionID())
	}
	t.emit(ctx, &biz.Trace{
		ID: e.ID, Kind: kind, Session: e.Session, Occurred: e.Message.Received,
		Reason: string(e.Reason), Detail: detail, Code: code, Count: 1,
	})
}

// Rejected 同一设备同一失败原因在一个窗口内最多写一条。
func (t *Traces) Rejected(ctx context.Context, s biz.Session, result biz.Result, code byte) {
	if s.DeviceID == uuid.Nil {
		return
	}
	key := attemptKey{s.DeviceID, result}
	now := t.clock.Now()
	t.mu.Lock()
	if until, ok := t.attempts[key]; ok && now.Before(until) {
		t.mu.Unlock()
		return
	}
	t.attempts[key] = now.Add(t.window)
	t.mu.Unlock()
	t.emit(ctx, &biz.Trace{
		ID: idgen.New(), Kind: biz.ConnectRejected, Session: s, Occurred: now,
		Reason: string(result), Code: code, Count: 1,
	})
}

// Reject 合并同一会话的订阅或发布拒绝。只保留第一个被拒绝的主题，不接收载荷。
func (t *Traces) Reject(ctx context.Context, s biz.Session, kind biz.TraceKind, reason biz.Reason,
	detail string,
) {
	key := bucket{kind, reason}
	id := s.ConnectionID()
	now := t.clock.Now()
	t.mu.Lock()
	windows := t.windows[id]
	if windows == nil {
		windows = make(map[bucket]*biz.Trace)
		t.windows[id] = windows
	}
	old := windows[key]
	if old != nil && now.Sub(old.Occurred) < t.window {
		if old.Count < math.MaxInt32 {
			old.Count++
		}
		t.mu.Unlock()
		return
	}
	// 主题可能与载荷共用解码缓冲区，窗口只保留截断后的独立副本。
	windows[key] = &biz.Trace{
		ID: idgen.New(), Kind: kind, Session: s, Occurred: now,
		Reason: string(reason), Detail: strings.Clone(truncate(detail)), Count: 1,
	}
	t.mu.Unlock()
	if old != nil {
		t.emit(ctx, old)
	}
}

func truncate(s string) string {
	if len(s) <= 256 {
		return s
	}
	end := 256
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

func (t *Traces) flush(ctx context.Context, id string) {
	t.mu.Lock()
	windows := t.windows[id]
	delete(t.windows, id)
	t.mu.Unlock()
	for _, trace := range windows {
		t.emit(ctx, trace)
	}
}

// Tick 清理过期的登录拒绝缓存，发布已完成窗口的合并计数。
func (t *Traces) Tick(ctx context.Context) {
	now := t.clock.Now()
	var ready []*biz.Trace
	t.mu.Lock()
	maps.DeleteFunc(t.attempts, func(_ attemptKey, expires time.Time) bool { return !now.Before(expires) })
	for id, windows := range t.windows {
		for k, trace := range windows {
			if now.Sub(trace.Occurred) >= t.window {
				ready = append(ready, trace)
				delete(windows, k)
			}
		}
		if len(windows) == 0 {
			delete(t.windows, id)
		}
	}
	t.mu.Unlock()
	for _, trace := range ready {
		t.emit(ctx, trace)
	}
}

func (t *Traces) emit(ctx context.Context, event *biz.Trace) {
	select {
	case t.slots <- struct{}{}:
	default:
		t.metrics.TraceFailures.Inc()
		return
	}
	if !t.tasks.Go(func() {
		defer func() { <-t.slots }()
		future := t.pub.Trace(context.WithoutCancel(ctx), event)
		select {
		case err := <-future:
			if err != nil {
				t.metrics.TraceFailures.Inc()
			}
		case <-t.tasks.Done():
			t.metrics.TraceFailures.Inc()
		}
	}) {
		<-t.slots
		t.metrics.TraceFailures.Inc()
	}
}
