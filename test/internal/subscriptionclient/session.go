package subscriptionclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"regexp"
	"time"
	"uuid"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
)

const subprotocol = "iot.rule.subscription.v1"

var (
	ticketPattern  = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)
	requestPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	errFrame       = errors.New("订阅帧格式、操作类型或关联 ID 不符")
)

// Session 使用逐请求、逐响应模式，不自行重试领取或确认操作。调用方串行调用并负责关闭。
type Session struct{ conn *websocket.Conn }

// Closed 只保留关闭状态，避免输出对端任意文本。
type Closed struct{ Code websocket.StatusCode }

func (e *Closed) Error() string { return fmt.Sprintf("订阅连接关闭，状态 %d", e.Code) }

// Open 经可信 WSS 接入点升级，在三秒内提交首帧，调用者只持有服务端已确认的会话。
func (c *Client) Open(ctx context.Context, group, ticket string) (*Session, *rulev1.ServerFrame_Ready, error) {
	if !groupPath.MatchString(group) || !ticketPattern.MatchString(ticket) {
		return nil, nil, errRequest
	}
	conn, resp, err := websocket.Dial(ctx, c.ws+"/ws/v1/"+group, &websocket.DialOptions{
		HTTPClient: c.http, Subprotocols: []string{subprotocol}, CompressionMode: websocket.CompressionDisabled,
	})
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("升级订阅连接: %w", err)
	}
	conn.SetReadLimit(responseLimit)
	s := &Session{conn: conn}
	if conn.Subprotocol() != subprotocol {
		return nil, nil, errors.Join(errFrame, s.Close())
	}
	open, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	frame, err := s.roundTrip(open, &rulev1.ClientFrame{Operation: &rulev1.ClientFrame_Open_{
		Open: &rulev1.ClientFrame_Open{Ticket: ticket},
	}})
	if err != nil {
		return nil, nil, errors.Join(err, s.Close())
	}
	return s, frame.GetReady(), nil
}

// Close 立即释放此连接与底层读写协程。撤权等场景中服务端可能已经关闭连接。
func (s *Session) Close() error {
	err := s.conn.CloseNow()
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

// Call 发送一次非首帧操作。缺省关联 ID 自动产生 UUIDv4，不更改调用者的请求。
func (s *Session) Call(ctx context.Context, in *rulev1.ClientFrame) (*rulev1.ServerFrame, error) {
	if in.GetOperation() == nil || in.GetOpen() != nil {
		return nil, errRequest
	}
	if in.GetRequestId() == "" {
		in = proto.CloneOf(in)
		in.RequestId = uuid.NewV4().String()
	}
	if !requestPattern.MatchString(in.GetRequestId()) {
		return nil, errRequest
	}
	return s.roundTrip(ctx, in)
}

func (s *Session) roundTrip(ctx context.Context, in *rulev1.ClientFrame) (*rulev1.ServerFrame, error) {
	raw, err := protojson.Marshal(in)
	if err != nil || len(raw) > 32<<10 {
		return nil, errRequest
	}
	if err := s.conn.Write(ctx, websocket.MessageText, raw); err != nil {
		return nil, transportError(err)
	}
	kind, reply, err := s.conn.Read(ctx)
	if err != nil {
		return nil, transportError(err)
	}
	if kind != websocket.MessageText {
		return nil, errFrame
	}
	return decode(reply, in)
}

// WaitClosed 仅在授权已被撤回后使用。任何业务帧到达都属于失败。
func (s *Session) WaitClosed(ctx context.Context) error {
	_, _, err := s.conn.Read(ctx)
	if err == nil {
		return errFrame
	}
	return transportError(err)
}

func transportError(err error) error {
	if code := websocket.CloseStatus(err); code != -1 {
		return &Closed{Code: code}
	}
	return fmt.Errorf("订阅传输失败: %w", err)
}

func decode(raw []byte, in *rulev1.ClientFrame) (*rulev1.ServerFrame, error) {
	var f rulev1.ServerFrame
	if len(raw) > responseLimit || protojson.Unmarshal(raw, &f) != nil || in.GetRequestId() != f.GetRequestId() {
		return nil, errFrame
	}
	if failure := f.GetError(); failure != nil {
		if !reasonCode.MatchString(failure.GetReason()) {
			return nil, errFrame
		}
		return nil, &Failure{Code: int(failure.GetCode()), Reason: failure.GetReason()}
	}
	switch {
	case in.GetOpen() != nil && f.GetReady() != nil:
	case in.GetPull() != nil && f.GetMessages() != nil:
	case (in.GetAck() != nil || in.GetNack() != nil || in.GetExtend() != nil) && f.GetResult() != nil:
	default:
		return nil, errFrame
	}
	return &f, nil
}
