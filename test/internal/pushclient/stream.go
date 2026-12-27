package pushclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
)

// Stream 是通过 POST 建立的 SSE 订阅。调用者负责 Close，传入的上下文应覆盖流的整个生命周期。
type Stream struct {
	body io.ReadCloser
	scan *bufio.Scanner
}

// OpenStream 提交一次性订阅列表并检查 HTTP 状态，认证失败时返回 Failure。
func OpenStream(ctx context.Context, endpoint string, client *http.Client,
	access string, subs ...*pushv1.Subscription,
) (*Stream, error) {
	body, err := protojson.Marshal(&pushv1.StreamRequest{Subscriptions: subs})
	if err != nil {
		return nil, fmt.Errorf("push: 编码 SSE 请求: %w", err)
	}
	url := strings.TrimRight(endpoint, "/") + "/api/v1/realtime/sse"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Authorization", "Bearer "+access)
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		defer resp.Body.Close()
		return nil, responseError(resp)
	}
	scan := bufio.NewScanner(resp.Body)
	scan.Buffer(nil, 8<<20)
	return &Stream{body: resp.Body, scan: scan}, nil
}

// Close 关闭流，解除阻塞中的 Read。
func (s *Stream) Close() error { return s.body.Close() }

// Read 读取一个事件。服务端每个事件只有一行 data，注释行用于重置空闲定时器。
func (s *Stream) Read() (*pushv1.ServerFrame, error) {
	for s.scan.Scan() {
		line := s.scan.Bytes()
		if bytes.HasPrefix(line, []byte(":")) {
			return &pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Heartbeat{Heartbeat: &pushv1.Heartbeat{}}}, nil
		}
		if raw, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			return decode(raw)
		}
	}
	if err := s.scan.Err(); err != nil {
		return nil, err
	}
	return nil, io.EOF
}

func responseError(resp *http.Response) error {
	var body struct{ Reason string }
	if resp.Body != nil {
		if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&body); err != nil {
			body.Reason = "UNEXPECTED_HTTP_RESPONSE"
		}
	}
	seconds, _ := strconv.ParseUint(resp.Header.Get("Retry-After"), 10, 32)
	status := resp.StatusCode
	if status < 100 || status > 599 {
		status = http.StatusBadGateway
	}
	return &Failure{
		Code: int32(status), Reason: body.Reason, Closing: true, RetryAfter: time.Duration(seconds) * time.Second,
	}
}
