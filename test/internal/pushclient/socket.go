// Package pushclient 为端到端和负载测试提供实时订阅的参考客户端。
package pushclient

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/encoding/protojson"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
)

// Socket 是一个经过 HTTP 升级的 WebSocket，调用者负责 Close。只允许一个读协程。
type Socket struct{ conn *websocket.Conn }

// Dial 建立一个连接。endpoint 是 HTTP(S) 基地址，client 为空时使用默认传输。
func Dial(ctx context.Context, endpoint string, client *http.Client) (*Socket, error) {
	target := strings.TrimRight(endpoint, "/") + "/api/v1/realtime/ws"
	c, response, err := websocket.Dial(ctx, target, &websocket.DialOptions{HTTPClient: client})
	if response != nil && response.Body != nil {
		defer response.Body.Close()
	}
	if err != nil {
		if response != nil {
			return nil, responseError(response)
		}
		return nil, fmt.Errorf("push: 建立连接: %w", err)
	}
	c.SetReadLimit(8 << 20)
	return &Socket{c}, nil
}

// Close 立即关闭连接，允许正在阻塞的 Read 返回。
func (s *Socket) Close() error { return s.conn.CloseNow() }

// Authenticate 提交首次认证或换令牌请求。
func (s *Socket) Authenticate(ctx context.Context, id, token string) error {
	return s.send(ctx, &pushv1.ClientFrame{Id: id, Request: &pushv1.ClientFrame_Authenticate{
		Authenticate: &pushv1.AuthenticateRequest{AccessToken: token},
	}})
}

// Subscribe 订阅或替换同名订阅。
func (s *Socket) Subscribe(ctx context.Context, id string, sub *pushv1.Subscription) error {
	return s.send(ctx, &pushv1.ClientFrame{Id: id, Request: &pushv1.ClientFrame_Subscribe{Subscribe: sub}})
}

// Unsubscribe 取消同名订阅。
func (s *Socket) Unsubscribe(ctx context.Context, id, sub string) error {
	return s.send(ctx, &pushv1.ClientFrame{Id: id, Request: &pushv1.ClientFrame_Unsubscribe{
		Unsubscribe: &pushv1.UnsubscribeRequest{SubscriptionId: sub},
	}})
}

func (s *Socket) send(ctx context.Context, frame *pushv1.ClientFrame) error {
	data, err := protojson.Marshal(frame)
	if err != nil {
		return fmt.Errorf("push: 编码请求: %w", err)
	}
	return s.conn.Write(ctx, websocket.MessageText, data)
}

// Read 读取一帧，错误帧也保留原始 reason，未知字段和未来类型忽略。
func (s *Socket) Read(ctx context.Context) (*pushv1.ServerFrame, error) {
	kind, raw, err := s.conn.Read(ctx)
	if err != nil {
		return nil, err
	}
	if kind != websocket.MessageText {
		return nil, errors.New("push: 服务端未使用文本帧")
	}
	return decode(raw)
}

func decode(raw []byte) (*pushv1.ServerFrame, error) {
	f := &pushv1.ServerFrame{}
	opts := protojson.UnmarshalOptions{DiscardUnknown: true}
	if err := opts.Unmarshal(raw, f); err != nil {
		return nil, fmt.Errorf("push: 无效的响应帧: %w", err)
	}
	return f, nil
}

// Failure 表示可用于判定重试、换令牌或停止的业务错误。
type Failure struct {
	Code       int32
	Reason     string
	Closing    bool
	RetryAfter time.Duration
}

// Error 不记录原始响应、访问令牌或用户信息。
func (e *Failure) Error() string { return fmt.Sprintf("push: %d %s", e.Code, e.Reason) }

// FrameError 把错误帧转换为业务错误，其余类型返回 nil。
func FrameError(frame *pushv1.ServerFrame) error {
	v := frame.GetError()
	if v == nil {
		return nil
	}
	ms, _ := strconv.ParseInt(v.GetMetadata()["retry_after_ms"], 10, 32)
	return &Failure{
		Code: v.GetCode(), Reason: v.GetReason(), Closing: v.GetClosing(),
		RetryAfter: time.Duration(ms) * time.Millisecond,
	}
}
