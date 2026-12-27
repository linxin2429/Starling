// Package nodecontrol 适配接入节点间的请求应答和 DOMAIN 吊销事件。
package nodecontrol

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

const service = "connector"

// Receiver 由本节点的会话管理器实现。踢线标记生效后即可应答，不等待连接关闭。
type Receiver interface {
	HandleControl(ctx context.Context, request biz.Control) (biz.Outcome, int)
	RevokeDevice(ctx context.Context, d biz.Device, reason biz.Reason) error
	RevokeCertificate(ctx context.Context, tenantID, deviceID uuid.UUID, fingerprint, issuerID string) error
}

type publisher interface {
	Request(ctx context.Context, ev mq.Event) (*mq.Message, error)
	Reply(ctx context.Context, req *mq.Message, ev mq.Event) error
}

var (
	nodeID = regexp.MustCompile(`^[a-z0-9_-]{1,64}$`)
	inbox  = regexp.MustCompile(`^_INBOX(\.[A-Za-z0-9_-]+)+$`)
)

// Controller 以节点 ID 定址，发往自身的控制请求也经过相同的字段校验。
type Controller struct {
	node    string
	timeout time.Duration
	conn    *mq.Conn
	pub     publisher
	clk     clock.Clock
	log     *telemetry.Logger
	metrics *telemetry.Metrics

	mu       sync.Mutex
	receiver Receiver
	sub      *mq.Subscription
	stopped  bool
}

var _ biz.Controller = (*Controller)(nil)

// New 在创建会话管理器之前初始化发送端，接收端由 Subscribe 接入。
func New(node string, kickTimeout time.Duration, conn *mq.Conn, clk clock.Clock, log *telemetry.Logger,
	metrics *telemetry.Metrics,
) (*Controller, error) {
	if !nodeID.MatchString(node) || kickTimeout <= 0 || conn == nil || clk == nil || log == nil || metrics == nil {
		return nil, errors.New("节点控制配置或依赖无效")
	}
	return &Controller{
		node: node, timeout: kickTimeout, conn: conn, clk: clk, log: log, metrics: metrics,
		pub: mq.NewPublisher(conn, mq.PublisherOptions{Service: service}),
	}, nil
}

// Subscribe 只订阅本节点的控制主题，等待服务器确认订阅生效。ctx 的生命周期不控制订阅。
func (c *Controller) Subscribe(ctx context.Context, r Receiver) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r == nil || c.sub != nil || c.stopped {
		return errors.New("节点控制已启动、已停止或缺少接收端")
	}
	confirm := c.conn.SubscriptionBarrier()
	sub, err := c.conn.Subscribe(ctx, mq.NodeControlSubject(c.node), mq.SubscribeOptions{},
		func(ctx context.Context, msg *mq.Message) { c.handle(ctx, r, msg) })
	if err != nil {
		return fmt.Errorf("订阅节点控制: %w", err)
	}
	if err := confirm(ctx); err != nil {
		cancelErr := sub.Unsubscribe()
		<-sub.Closed()
		return fmt.Errorf("确认节点控制订阅: %w", errors.Join(err, cancelErr))
	}
	c.receiver, c.sub = r, sub
	return nil
}

func (c *Controller) local() Receiver {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.receiver
}

// Drain 由服务在停止 DOMAIN 消费且所有设备连接关闭后调用。排空已收到的控制请求或在超时后停止接收。
func (c *Controller) Drain(ctx context.Context) error {
	c.mu.Lock()
	sub := c.sub
	c.stopped, c.receiver = true, nil
	c.mu.Unlock()
	if sub == nil {
		return nil
	}
	select {
	case <-sub.Closed():
		return nil
	default:
	}
	if err := sub.Drain(); err != nil && !errors.Is(err, nats.ErrBadSubscription) {
		return fmt.Errorf("排空节点控制: %w", errors.Join(err, sub.Unsubscribe()))
	}
	select {
	case <-sub.Closed():
		return nil
	case <-ctx.Done():
		return fmt.Errorf("排空节点控制: %w", errors.Join(ctx.Err(), sub.Unsubscribe()))
	}
}

// Send 在调用方与 registry.kick_timeout 两者中较短的预算内等待一次结果。
// 明确无响应者时上层复查存活节点，其他传输错误或不可验证的响应均表示执行结果未知。
func (c *Controller) Send(ctx context.Context, node string, request biz.Control) biz.Outcome {
	action := wireAction(request.Action)
	if action == eventv1.NodeControlAction_NODE_CONTROL_ACTION_UNSPECIFIED {
		return biz.Rejected
	}
	result := c.send(ctx, node, request, action)
	c.metrics.Kicks.WithLabelValues(string(request.Action), string(result)).Inc()
	return result
}

func (c *Controller) send(ctx context.Context, node string, req biz.Control,
	action eventv1.NodeControlAction,
) biz.Outcome {
	ctx, done := context.WithTimeout(ctx, c.timeout)
	defer done()
	id := idgen.New()
	p := encode(req, action, id, c.node)
	if !nodeID.MatchString(node) || requestAction(p) == "" {
		return biz.Rejected
	}
	if ctx.Err() != nil {
		return biz.Timeout
	}
	if node == c.node {
		r := c.local()
		if r == nil {
			return biz.Rejected
		}
		result, _ := r.HandleControl(ctx, req)
		return result
	}
	msg, err := c.pub.Request(ctx, mq.Event{
		ID: id, Tenant: req.TenantID, Type: mq.CETypeNodeControlRequested, Time: c.clk.Now(),
		Subject: mq.NodeControlSubject(node), Payload: p,
	})
	if errors.Is(err, nats.ErrNoResponders) {
		return biz.NoResponder
	}
	if err != nil {
		c.log.Failure(ctx, "node_control_request", err)
		return biz.Timeout
	}
	return readResult(msg, p, node)
}

func (c *Controller) handle(ctx context.Context, r Receiver, msg *mq.Message) {
	// 只允许回到 NATS 请求 inbox，避免借控制节点权限写入任意 subject。
	if !inbox.MatchString(msg.Reply) || parseID(msg.ID()) == uuid.Nil {
		return
	}
	ctx, done := context.WithTimeout(ctx, c.timeout)
	defer done()
	result, affected := biz.Rejected, 0
	if req, ok := decode(msg, c.node); ok {
		result, affected = r.HandleControl(ctx, req)
	}
	if affected < 0 || affected > math.MaxInt32 || result != biz.Done {
		affected = 0
	}
	reply := &eventv1.NodeControlResult{
		Id: msg.ID(), Node: c.node, Outcome: wireOutcome(result), Affected: int32(affected),
	}
	if err := c.pub.Reply(ctx, msg, mq.Event{
		Tenant: msg.Tenant(), Type: mq.CETypeNodeControlCompleted, Time: c.clk.Now(), Payload: reply,
	}); err != nil {
		c.log.Failure(ctx, "node_control_reply", err)
	}
}
