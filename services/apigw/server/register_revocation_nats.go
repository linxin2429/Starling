package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// natsLink 是 apigw 进程内共享的 NATS 连接组件（设计第 12、14 节）：在 Run 内按 1s 起、上限 30s 退避执行 mq.Connect 与
// VerifyStreams（DOMAIN、DLQ），建立前不阻塞启动与就绪、不让进程退出；建立之后由 nats.go 自动重连。nats.go 放弃
// 重连、连接永久关闭时 Run 返回错误使进程退出，由编排系统重启（进程内不重建连接）。连接在全部组件退出后由 app 的
// 清理函数关闭（drain）。
//
// 使用方（T2 的两个 durable 消费者与代租户审计发布器、T3 的 app.changed 广播）：
//   - 需要连接的后台组件用 Component 包装：等到连接建立后再创建并运行，组件出错时退避后重建（不让进程退出）；
//   - 请求路径用 Conn 非阻塞取得连接，未建立时按依赖不可用处理。
//
// 不校验 AUDIT：代租户审计只需要 audit.apigw.> 的发布权限（T6 删除 $JS.API.STREAM.INFO.AUDIT 授权）。
type natsLink struct {
	cfg     mq.Config
	opts    []mq.Option
	clock   clock.Clock
	logger  *slog.Logger
	streams []jetstream.StreamConfig
	ready   chan struct{}
	conn    atomic.Pointer[mq.Conn]
}

// newNATSLink 创建共享连接组件并登记退出时关闭连接。
func newNATSLink(a *app.App, cfg mq.Config) *natsLink {
	l := &natsLink{
		cfg:     cfg,
		opts:    []mq.Option{mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()), mq.WithClock(a.Clock())},
		clock:   a.Clock(),
		logger:  a.Logger().With("component", "nats"),
		streams: []jetstream.StreamConfig{mq.DomainStream(mq.StreamOptions{}), mq.DLQStream(mq.StreamOptions{})},
		ready:   make(chan struct{}),
	}
	a.OnStop("nats", l.close)
	return l
}

// Name 实现 app.Component。
func (l *natsLink) Name() string { return "nats" }

// Run 实现 app.Component：退避建立连接并校验 stream，成功后通知等待者；阻塞直到 ctx 取消。
func (l *natsLink) Run(ctx context.Context) error {
	var conn *mq.Conn
	if !biz.RetryUntil(ctx, l.clock, biz.DefaultRecoveryBackoff, func(ctx context.Context) error {
		c, err := mq.Connect(ctx, l.cfg, l.opts...)
		if err == nil {
			if err = mq.VerifyStreams(ctx, c.JetStream(), l.streams...); err != nil {
				err = errors.Join(err, c.Close(context.WithoutCancel(ctx)))
			}
		}
		if err != nil {
			l.logger.WarnContext(ctx, "连接 NATS 或校验 stream 失败，稍后重试", log.Err(err))
			return err
		}
		conn = c
		return nil
	}) {
		return nil
	}
	l.conn.Store(conn)
	close(l.ready)
	l.logger.InfoContext(ctx, "NATS 已连接，DOMAIN 与 DLQ 校验通过")
	select {
	case <-ctx.Done():
		return nil
	case <-conn.Closed():
		select {
		case <-ctx.Done(): // 退出过程中连接已被关闭
			return nil
		default:
		}
		// nats.go 已放弃重连（同一服务器连续两次相同授权错误，或用完 max_reconnects）：连接不会再恢复，
		// 让进程退出由编排系统重启；重启后按启动退避重新建连，不会形成崩溃循环。
		return errors.New("NATS 连接已永久关闭，nats.go 不再重连")
	}
}

// Conn 返回已建立的连接；尚未建立时 ok 为 false（实现 data.NATSConn）。
func (l *natsLink) Conn() (*mq.Conn, bool) {
	c := l.conn.Load()
	return c, c != nil
}

// wait 阻塞到连接建立（ok 为 true）或 ctx 取消。
func (l *natsLink) wait(ctx context.Context) (*mq.Conn, bool) {
	select {
	case <-l.ready:
		return l.conn.Load(), true
	case <-ctx.Done():
		return nil, false
	}
}

// close 关闭已建立的连接（app 清理函数，在全部组件退出之后执行）。
func (l *natsLink) close(ctx context.Context) error {
	if c := l.conn.Load(); c != nil {
		return c.Close(ctx)
	}
	return nil
}

// Component 返回依赖 NATS 连接的后台组件：连接建立后调用 build 创建组件并运行；组件返回（出错或意外结束）后按
// 1s 起、上限 30s 退避重建并重新运行，直到 ctx 取消。build 返回错误同样退避重试并记日志。
func (l *natsLink) Component(name string, build func(conn *mq.Conn) (app.Component, error)) app.Component {
	return app.ComponentFunc(name, func(ctx context.Context) error {
		conn, ok := l.wait(ctx)
		if !ok {
			return nil
		}
		biz.RetryUntil(ctx, l.clock, biz.DefaultRecoveryBackoff, func(ctx context.Context) error {
			err := runOnce(ctx, conn, build)
			if ctx.Err() == nil {
				l.logger.ErrorContext(ctx, "依赖 NATS 的组件退出，稍后重建", "component", name, log.Err(err))
			}
			return err
		})
		return nil
	})
}

// runOnce 创建并运行一次组件；组件在 ctx 未取消时返回 nil 也视为异常结束（需要重建）。ctx 取消后返回的 ctx 错误使
// RetryUntil 在等待退避时退出。
func runOnce(ctx context.Context, conn *mq.Conn, build func(conn *mq.Conn) (app.Component, error)) error {
	c, err := build(conn)
	if err != nil {
		return fmt.Errorf("创建组件: %w", err)
	}
	if err := c.Run(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New("组件意外结束")
}
