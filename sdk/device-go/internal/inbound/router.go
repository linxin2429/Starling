package inbound

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/sdk/device-go/dedup"
	"github.com/linxin2429/Starling/sdk/device-go/internal/events"
)

// Outbox 隔离上报与下行应答名额，负责将平台应答交给对应的等待者。
type Outbox interface {
	Reserve() bool
	Release()
	Fits(name string, data []byte) bool
	Respond(topic, method, id string, data []byte) bool
	Reply(method string, r alink.Reply) bool
}

// Config 定义一次 Run 期间保持不变的下行处理配置。
type Config struct {
	ProductKey, DeviceName string
	Queue, Concurrency     int
	Timeout                time.Duration
	Model                  *tsl.Validator
	Store                  dedup.Store
	Out                    Outbox
	Logger                 *slog.Logger
	Hooks                  *events.Hooks
	Handlers               *Handlers
}

// Router 从第一次收到下行开始按需创建工作协程。连接重建不影响已在执行的请求。
type Router struct {
	Config
	stopped                         atomic.Bool
	wg                              sync.WaitGroup
	mu                              sync.Mutex
	admit, serial, parallel, notify lane
}

// lane 的工作者在队列变空后退出，空闲设备没有专用的下行协程。
type lane struct {
	active int
	queue  []func()
}

// Stop 停止开始新的下行处理，等待区中的请求仍会得到 429。
func (r *Router) Stop() { r.stopped.Store(true) }

// Wait 在所有 MQTT 连接都已关闭后等待本轮处理函数及其应答登记结束。
func (r *Router) Wait() { r.wg.Wait() }

// launch 在持有 mu 时登记任务。调用方负责先检查容量。
func (r *Router) launch(l *lane, limit int, fn func()) {
	if l.active >= limit {
		l.queue = append(l.queue, fn)
		return
	}
	l.active++
	r.wg.Go(func() {
		for {
			fn()
			r.mu.Lock()
			if len(l.queue) == 0 {
				l.active--
				r.mu.Unlock()
				return
			}
			fn = l.queue[0]
			l.queue[0] = nil
			l.queue = l.queue[1:]
			r.mu.Unlock()
		}
	})
}

type message struct {
	topic.Info
	name  string
	data  []byte
	reply string
	start time.Time
}

// Receive 由 MQTT 客户端按序调用。不在这里等待用户处理函数、磁盘同步或网络应答。
func (r *Router) Receive(ctx context.Context, name string, data []byte) {
	info, err := topic.Classify(name)
	m := message{Info: info, name: name, data: data, reply: info.ReplyTopic(), start: time.Now()}
	if err != nil {
		if !r.unsupported(&m, err) {
			r.ignored(m, "malformed", "", 0)
			return
		}
	} else if info.ProductKey != r.ProductKey || (info.DeviceName != r.DeviceName && info.Kind != topic.KindBroadcast) {
		r.ignored(m, "malformed", "", 0)
		return
	}
	r.dispatch(ctx, m)
}

func (r *Router) dispatch(ctx context.Context, m message) {
	switch {
	case m.Kind == topic.KindUser || m.Kind == topic.KindBroadcast || (m.Kind == topic.KindUpRaw && m.Reply):
		r.notification(ctx, m)
	case m.Direction != topic.DirectionDown:
		r.ignored(m, "malformed", "", 0)
	case m.Reply:
		r.reply(m)
	case m.reply == "":
		r.ignored(m, "notification", "", 0)
	case m.Kind == topic.KindDownRaw && r.Handlers.Raw.Handle == nil:
		r.ignored(m, "no_handler", "", 0)
	case !r.Out.Reserve():
		r.ignored(m, "no_reply_slot", "", 0)
	default:
		// 登记队列由独立的应答名额约束；串行登记确保相同 ID 的首次结果确定。
		r.mu.Lock()
		r.launch(&r.admit, 1, func() { r.accept(ctx, m) })
		r.mu.Unlock()
	}
}

func (r *Router) unsupported(m *message, err error) bool {
	path, ok := strings.CutPrefix(m.name, "/sys/"+r.ProductKey+"/"+r.DeviceName+"/")
	if !errors.Is(err, topic.ErrUnknown) || !ok || strings.HasSuffix(path, "_reply") ||
		len(m.name)+len("_reply") > topic.MaxTopicBytes {
		return false
	}
	m.Direction = topic.DirectionDown
	m.Method = strings.ReplaceAll(path, "/", ".")
	m.reply = m.name + "_reply"
	return true
}

func (r *Router) reply(m message) {
	rep, err := alink.ParseReply(m.data)
	if err != nil {
		r.ignored(m, "malformed", "", 0)
		return
	}
	if !r.Out.Reply(m.Method, rep) {
		r.ignored(m, "unmatched_reply", rep.ID, int(rep.Code))
	}
}

func (r *Router) notification(ctx context.Context, m message) {
	if r.stopped.Load() {
		r.ignored(m, "stopped", "", 0)
		return
	}
	r.mu.Lock()
	if len(r.notify.queue) >= r.Queue {
		r.mu.Unlock()
		r.ignored(m, "queue_full", "", 0)
		return
	}
	r.launch(&r.notify, 1, func() { r.deliver(ctx, m) })
	r.mu.Unlock()
}

func (r *Router) deliver(ctx context.Context, m message) {
	if r.stopped.Load() {
		r.ignored(m, "stopped", "", 0)
		return
	}
	found := false
	switch m.Kind {
	case topic.KindUser:
		for _, u := range r.Handlers.Users {
			if topic.MatchFilter(u.Filter, m.name) {
				found = true
				u.Handle(ctx, m.name, m.data)
			}
		}
	case topic.KindBroadcast:
		if f := r.Handlers.Broadcast; f != nil {
			found = true
			f(ctx, m.Path, m.data)
		}
	case topic.KindUpRaw:
		if f := r.Handlers.RawReply; f != nil {
			found = true
			f(ctx, m.data)
		}
	default:
	}
	if !found {
		r.ignored(m, "no_handler", "", 0)
	}
}

func (r *Router) ignored(m message, reason, id string, code int) {
	if f := r.Hooks.DownlinkIgnored; f != nil {
		f(events.Ignored{Reason: reason, Topic: m.name, Method: m.Method, ID: id, Code: code})
	}
}
