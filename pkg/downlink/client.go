// Package downlink 基于 NATS core 实现节点寻址、下行请求与回执（MQ-02、MQ-03）。
// 客户端只尝试一次。超时可能发生在设备收到消息之后，重试须由调用方按指令状态决定。
package downlink

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
)

var (
	// ErrNoResponders 表示发送时没有节点订阅，确定未写出。
	ErrNoResponders = errors.New("downlink: 无响应者")
	// ErrNotConnected 表示发送前 NATS 连接已断开，请求没有发布，确定未写出。
	ErrNotConnected = errors.New("downlink: NATS 未连接")
	// ErrAckTimeout 表示等待回执超时，投递结果未知。
	ErrAckTimeout = errors.New("downlink: 回执超时")
	// ErrInvalidMessage 表示请求在发布前未通过校验。
	ErrInvalidMessage = errors.New("downlink: 请求无效")
	// ErrInvalidAck 表示回执格式或身份校验失败，投递结果未知。
	ErrInvalidAck = errors.New("downlink: 回执无效")
)

// ClientOptions 设置发布服务与请求时限。
type ClientOptions struct {
	// Service 是调用服务名，用于填写 ce-source。未指定或不允许发送该类别时，发布返回 ErrInvalidMessage。
	Service string
	// Timeout 为单节点回执超时，默认 2 秒。调用方提供更短的截止时间时以调用方为准。
	Timeout time.Duration
}

// Client 是并发安全的下行客户端，不持有连接的关闭权。
type Client struct {
	nc      *nats.Conn
	pub     *mq.Publisher
	service string
	clock   clock.Clock
	timeout time.Duration
}

// NewClient 创建下行客户端。
func NewClient(conn *mq.Conn, opts ClientOptions) *Client {
	if opts.Timeout <= 0 {
		opts.Timeout = 2 * time.Second
	}
	return &Client{
		nc:      conn.NATS(),
		pub:     mq.NewPublisher(conn, mq.PublisherOptions{Service: opts.Service}),
		service: opts.Service,
		clock:   conn.Clock(),
		timeout: opts.Timeout,
	}
}

// Send 向节点投递一条设备指令并等待回执。未连接、无响应者和超时分别返回 ErrNotConnected、ErrNoResponders 和 ErrAckTimeout。
func (c *Client) Send(ctx context.Context, node string, msg *eventv1.DownlinkMessage) (*eventv1.DeliveryAck, error) {
	ev, err := c.event(msg, command)
	if err != nil {
		return nil, err
	}
	// NATS 客户端在断线期间缓存发布内容，调用超时后仍会在重连时发出。检查之后才断开的连接仍属于结果未知。
	if !c.nc.IsConnected() {
		return nil, ErrNotConnected
	}
	return c.request(ctx, node, ev, false)
}

// Reply 发布原连接上的 SYSTEM_REPLY，不设置应答 subject。发布成功不保证送达。
func (c *Client) Reply(ctx context.Context, node string, msg *eventv1.DownlinkMessage) error {
	if !nodePattern.MatchString(node) {
		return ErrInvalidMessage
	}
	ev, err := c.event(msg, systemReply)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ev.Subject = mq.DownSubject(node)
	if err := c.pub.PublishCore(ctx, ev); err != nil {
		return fmt.Errorf("downlink: 发布系统应答: %w", err)
	}
	return nil
}

// BroadcastResult 是单个节点的广播结果。Err 非空时 Ack 为空。
type BroadcastResult struct {
	Node string
	Ack  *eventv1.DeliveryAck
	Err  error
}

// Broadcast 向各节点并发发送同一份广播，保留相同的 mid、创建时间和报文。结果与节点列表同序。
func (c *Client) Broadcast(ctx context.Context, nodes []string, msg *eventv1.DownlinkMessage) []BroadcastResult {
	if len(nodes) == 0 {
		return nil
	}
	out := make([]BroadcastResult, len(nodes))
	ev, err := c.event(msg, broadcast)
	if err != nil {
		for i, node := range nodes {
			out[i] = BroadcastResult{Node: node, Err: err}
		}
		return out
	}
	// 限制同时等待回执的请求数。每个结果只有一个写入者，慢节点不会阻塞其他工作协程。
	var wg sync.WaitGroup
	work := make(chan int)
	for range min(64, len(nodes)) {
		wg.Go(func() {
			for i := range work {
				out[i].Node = nodes[i]
				out[i].Ack, out[i].Err = c.request(ctx, nodes[i], ev, true)
			}
		})
	}
	for i := range nodes {
		work <- i
	}
	close(work)
	wg.Wait()
	return out
}

func (c *Client) event(msg *eventv1.DownlinkMessage, kind route) (mq.Event, error) {
	if !allowsService(msg.GetKind(), c.service) || !validRequest(msg, kind) {
		return mq.Event{}, ErrInvalidMessage
	}
	data, err := proto.Marshal(msg)
	if err != nil {
		return mq.Event{}, fmt.Errorf("%w: 序列化: %w", ErrInvalidMessage, err)
	}
	return mq.Event{
		ID: parseID(msg.Mid), Type: mq.CETypeDownlinkRequested,
		Tenant: parseID(msg.TenantId), Time: c.clock.Now(), Data: data,
	}, nil
}

func (c *Client) request(ctx context.Context, node string, ev mq.Event, fanout bool) (*eventv1.DeliveryAck, error) {
	if !nodePattern.MatchString(node) {
		return nil, ErrInvalidMessage
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	ev.Subject = mq.DownSubject(node)
	resp, err := c.pub.Request(ctx, ev)
	switch {
	case errors.Is(err, nats.ErrNoResponders):
		return nil, fmt.Errorf("%w: %w", ErrNoResponders, err)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, nats.ErrTimeout):
		return nil, fmt.Errorf("%w: %w", ErrAckTimeout, err)
	case err != nil:
		return nil, fmt.Errorf("downlink: 等待节点回执: %w", err)
	}

	ack := &eventv1.DeliveryAck{}
	if !validHeaders(resp, mq.CETypeDownlinkAcknowledged, "connector") ||
		resp.Tenant() != ev.Tenant || resp.ID() == ev.ID.String() || resp.Unmarshal(ack) != nil ||
		ack.Node != node || ack.Mid != ev.ID.String() || !validAck(ack, fanout) {
		return nil, ErrInvalidAck
	}
	return ack, nil
}
