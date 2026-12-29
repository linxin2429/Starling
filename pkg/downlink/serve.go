package downlink

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/mq"
)

type sourceKey struct{}

// Source 返回已按类别核对的 ce-source 服务名（例如 command）。非下行处理上下文返回空串。
// 该字段仅声明消息来源，发布权限仍由 NATS 控制。
func Source(ctx context.Context) string {
	service, _ := ctx.Value(sourceKey{}).(string)
	return service
}

// Handler 投递一条下行，可被并发调用。实现可通过 Source(ctx) 获取来源，并应在 ctx 取消时退出。
// wantAck 为真时返回处理结果，框架填写 Mid 和 Node。系统应答不发送回执。
type Handler func(ctx context.Context, msg *eventv1.DownlinkMessage, wantAck bool) *eventv1.DeliveryAck

// ServeOptions 设置订阅的并发度、待处理上限和指标。
type ServeOptions struct {
	// Workers 是按设备有序处理的协程数，默认 16，最大 64。
	Workers int
	// BroadcastWorkers 是独立处理广播的协程数，默认 4，最大 16。
	BroadcastWorkers int
	// PendingMsgs 和 PendingBytes 可调低 NATS 的待处理上限，默认 65536 条和 64 MiB。
	PendingMsgs  int
	PendingBytes int
	// Registerer 可选，用于导出超过 NATS 待处理上限的实际丢弃条数。
	Registerer prometheus.Registerer
	// OnRejected 供接入节点统计校验失败、广播队列满等未进入 Handler 的拒绝结果。回调不能阻塞。
	OnRejected func()
}

// Subscription 是节点的下行订阅，管理订阅回调与所有工作协程。
type Subscription struct {
	sub    *mq.Subscription
	cancel context.CancelFunc
	closed chan struct{}
}

func (opts *ServeOptions) prepare() error {
	if opts.Workers == 0 {
		opts.Workers = 16
	}
	if opts.BroadcastWorkers == 0 {
		opts.BroadcastWorkers = 4
	}
	if opts.Workers < 1 || opts.Workers > 64 || opts.BroadcastWorkers < 1 || opts.BroadcastWorkers > 16 {
		return errors.New("downlink: 工作协程数超出范围")
	}
	if opts.PendingMsgs < 0 || opts.PendingMsgs > mq.DefaultPendingMsgs ||
		opts.PendingBytes < 0 || opts.PendingBytes > mq.DefaultPendingBytes {
		return errors.New("downlink: 待处理上限超出范围")
	}
	return nil
}

// Serve 订阅本节点的下行，确认订阅生效后返回。ctx 只约束启动。
// 调用方应先 Drain 再关闭连接。需要立即停止时调用 Unsubscribe 并等待 Closed。
func Serve(ctx context.Context, conn *mq.Conn, node string, h Handler, opts ServeOptions) (*Subscription, error) {
	if !nodePattern.MatchString(node) || h == nil {
		return nil, errors.New("downlink: 节点或处理器无效")
	}
	if err := opts.prepare(); err != nil {
		return nil, err
	}
	workerCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	d := newDispatcher(conn, node, h, opts, workerCtx.Done())
	sub, err := conn.Subscribe(ctx, mq.DownSubject(node), mq.SubscribeOptions{
		PendingMsgs: opts.PendingMsgs, PendingBytes: opts.PendingBytes,
	}, d.enqueue)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("downlink: 订阅: %w", err)
	}
	s := &Subscription{sub: sub, cancel: cancel, closed: make(chan struct{})}
	abort := func(cause error) (*Subscription, error) {
		err := s.Unsubscribe()
		<-sub.Closed()
		return nil, errors.Join(cause, err)
	}
	if err := conn.Flush(ctx); err != nil {
		return abort(err)
	}
	collector := s.dropCounter()
	if reg := opts.Registerer; reg != nil {
		if err := reg.Register(collector); err != nil {
			return abort(fmt.Errorf("downlink: 注册指标: %w", err))
		}
	}

	go func() {
		defer close(s.closed)
		if reg := opts.Registerer; reg != nil {
			defer reg.Unregister(collector)
		}
		s.run(workerCtx, d, opts.BroadcastWorkers, conn.Closed())
	}()
	return s, nil
}

func (s *Subscription) run(ctx context.Context, d *dispatcher, broadcasts int, connClosed <-chan struct{}) {
	var monitor sync.WaitGroup
	monitor.Go(func() {
		select {
		case <-connClosed:
			s.cancel()
		case <-ctx.Done():
		}
	})
	var workers sync.WaitGroup
	for _, queue := range d.ordered {
		workers.Go(func() { d.consume(ctx, queue) })
	}
	for range broadcasts {
		workers.Go(func() { d.consume(ctx, d.broadcasts) })
	}
	// NATS 已保证最后一个回调返回后才报告关闭，此时可以安全地关闭所有发送端。
	<-s.sub.Closed()
	for _, q := range d.ordered {
		close(q)
	}
	close(d.broadcasts)
	workers.Wait()
	s.cancel()
	monitor.Wait()
}

// Drain 停止接收并等待所有已接收的请求处理完毕。超时则强制取消，调用方可再等待 Closed。
func (s *Subscription) Drain(ctx context.Context) error {
	select {
	case <-s.closed:
		return nil
	default:
	}
	if err := s.sub.Drain(); err != nil && !errors.Is(err, nats.ErrBadSubscription) {
		return errors.Join(err, s.Unsubscribe())
	}
	select {
	case <-s.closed:
		return nil
	case <-ctx.Done():
		return errors.Join(ctx.Err(), s.Unsubscribe())
	}
}

// Unsubscribe 取消处理中的请求并立即退订。尚未处理的消息不会重投。
func (s *Subscription) Unsubscribe() error {
	s.cancel()
	err := s.sub.Unsubscribe()
	if errors.Is(err, nats.ErrBadSubscription) || errors.Is(err, nats.ErrConnectionClosed) {
		return nil
	}
	return err
}

// Closed 在最后一个回调和全部工作协程退出后关闭。
func (s *Subscription) Closed() <-chan struct{} { return s.closed }

// Dropped 返回 NATS 因待处理上限丢弃的条数。取消订阅后不可读取。
func (s *Subscription) Dropped() (int, error) { return s.sub.Dropped() }

func (s *Subscription) dropCounter() prometheus.CounterFunc {
	// NATS 会合并慢消费者通知。直接采集订阅的累计丢弃数，不能通过计数通知来估计丢弃量。
	return prometheus.NewCounterFunc(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: "downlink", Name: "dropped_total",
		Help: "下行订阅超过 NATS 待处理上限而丢弃的消息数。",
	}, func() float64 {
		n, err := s.Dropped()
		if err != nil {
			return 0 // 订阅已关闭，收集器即将注销。
		}
		return float64(n)
	})
}
