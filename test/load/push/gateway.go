package push

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/test/internal/pushclient"
)

// gateway 只访问隔离项目的本机地址，不跟随重定向，也不在错误中记录响应正文。
type gateway struct {
	base      string
	http      *http.Client
	baselines chan struct{}
	setupRate pacing
	loginRate pacing
	readRate  pacing
}

// 经过 Compose 端口的 REST 调用可能共享一个出口 IP。登录按 IAM 每分钟 30 次，
// 设备归属设置按管理员每秒 50 次，基线为刷新、命令等调用留出余量。
func newGateway(base string, client *http.Client, clk clock.Clock) *gateway {
	return &gateway{
		base: base, http: client, baselines: make(chan struct{}, 16),
		setupRate: pacing{clk: clk, delay: 25 * time.Millisecond},
		loginRate: pacing{clk: clk, delay: 2 * time.Second},
		readRate:  pacing{clk: clk, delay: 13 * time.Millisecond},
	}
}

type pacing struct {
	mu    sync.Mutex
	next  time.Time
	clk   clock.Clock
	delay time.Duration
}

func (p *pacing) wait(ctx context.Context) error {
	if p.delay == 0 {
		return ctx.Err()
	}
	p.mu.Lock()
	now := p.clk.Now()
	when := p.next
	if when.Before(now) {
		when = now
	}
	p.next = when.Add(p.delay)
	p.mu.Unlock()
	if when.Equal(now) {
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.clk.After(when.Sub(now)):
		return ctx.Err()
	}
}

type denied struct {
	status int
	reason string
}

func (d denied) Error() string { return fmt.Sprintf("网关 HTTP %d (%s)", d.status, d.reason) }

// 仅重试准备阶段明确被前置限流拒绝的调用。正式测量中的刷新受限会使验收失败。
func (g *gateway) provision(ctx context.Context, token, method, path string, in, out proto.Message) error {
	rate := &g.setupRate
	if token == "" {
		rate = &g.loginRate
	}
	for attempt := 0; ; attempt++ {
		if err := rate.wait(ctx); err != nil {
			return err
		}
		err := g.call(ctx, token, method, path, in, out)
		var d denied
		if attempt == 5 || !errors.As(err, &d) || d.status != http.StatusTooManyRequests || d.reason != "RATE_LIMITED" {
			return err
		}
	}
}

func (g *gateway) request(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	base, err := url.Parse(g.base)
	if err != nil || base.Scheme != "http" || base.Hostname() != "127.0.0.1" || base.User != nil {
		return nil, errors.New("只允许独立压测环境的回环网关")
	}
	resource, err := url.ParseRequestURI("/api/v1/" + path)
	if err != nil || strings.Contains(resource.Path, "..") {
		return nil, errors.New("网关资源路径非法")
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://127.0.0.1", body)
	if err != nil {
		return nil, err
	}
	req.Host, req.URL.Host = base.Host, base.Host
	req.URL.Path, req.URL.RawPath, req.URL.RawQuery = resource.Path, resource.RawPath, resource.RawQuery
	return req, nil
}

func (g *gateway) call(ctx context.Context, token, method, path string, in, out proto.Message) error {
	var body io.Reader = http.NoBody
	if in != nil {
		b, err := protojson.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := g.request(ctx, method, path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := g.http.Do(req) //nolint:gosec // G704：request 限定回环地址，专用客户端禁用代理和重定向。
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		var problem struct{ Reason string }
		if err := json.Unmarshal(b, &problem); err != nil {
			return denied{resp.StatusCode, "invalid_response"}
		}
		return denied{resp.StatusCode, problem.Reason}
	}
	if out == nil {
		return nil
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(b, out); err != nil {
		return errors.New("网关响应不符合契约")
	}
	return nil
}

type login struct {
	g           *gateway
	shared      *pushclient.Login
	mu          sync.RWMutex
	tokens      *iamv1.AuthTokens
	refreshes   atomic.Int64
	forbidden   atomic.Bool
	lateRefresh atomic.Bool
}

func newLogin(g *gateway, tokens *iamv1.AuthTokens) *login {
	l := &login{g: g, tokens: tokens}
	l.shared = pushclient.NewLogin(tokens.GetAccessToken(), l.refresh)
	return l
}

// 较早登录的账号可能在准备期间到期。建连前只轮换将要过期的令牌，
// 建立新的共享登录对象，预备阶段的刷新不计入 30 分钟验收结果。
func prepareLogins(ctx context.Context, limit *pacing, sessions []*login, validUntil time.Time) error {
	for i, session := range sessions {
		if session.current().GetAccessTokenExpireTime().AsTime().After(validUntil) {
			continue
		}
		if err := limit.wait(ctx); err != nil {
			return err
		}
		if _, err := session.refresh(ctx); err != nil {
			return err
		}
		sessions[i] = newLogin(session.g, session.current())
	}
	return nil
}

func (l *login) current() *iamv1.AuthTokens {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.tokens
}

func (l *login) refresh(ctx context.Context) (string, error) {
	if l.forbidden.Load() {
		l.lateRefresh.Store(true)
		return "", errors.New("吊销后尝试刷新")
	}
	resp := new(iamv1.RefreshTokenResponse)
	req := &iamv1.RefreshTokenRequest{RefreshToken: l.current().GetRefreshToken()}
	if err := l.g.call(ctx, "", http.MethodPost, "auth:refreshToken", req, resp); err != nil {
		return "", err
	}
	next := resp.GetTokens()
	if next.GetAccessToken() == "" || next.GetRefreshToken() == "" {
		return "", errors.New("刷新没有取得完整令牌对")
	}
	l.mu.Lock()
	l.tokens = next
	l.mu.Unlock()
	l.refreshes.Add(1)
	return next.GetAccessToken(), nil
}

// baseline 以当前共享凭据读取每台设备的属性。每次调用只允许 100 台，限制并发避免同时重连拖垮 apigw。
func (l *login) baseline(ctx context.Context, sub *pushv1.Subscription,
	types []pushv1.UpdateType,
) ([]*pushv1.ServerFrame, error) {
	if !slices.Contains(types, pushv1.UpdateType_UPDATE_TYPE_PROPERTY) {
		return nil, nil
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case l.g.baselines <- struct{}{}:
	}
	defer func() { <-l.g.baselines }()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var frames []*pushv1.ServerFrame
	for batch := range slices.Chunk(sub.GetDevices(), 100) {
		if err := l.g.readRate.wait(ctx); err != nil {
			return frames, err
		}
		query := url.Values{}
		for _, name := range batch {
			query.Add("names", name+"/latestProperties")
		}
		res := new(datav1.BatchGetLatestPropertiesResponse)
		path := "latestProperties:batchGet?" + query.Encode()
		if err := l.g.call(ctx, l.current().GetAccessToken(), http.MethodGet, path, nil, res); err != nil {
			return frames, err
		}
		for _, row := range res.GetLatestProperties() {
			update := &pushv1.PropertyUpdate{Device: strings.TrimSuffix(row.GetName(), "/latestProperties")}
			for _, s := range row.GetSamples() {
				sample, err := toSample(s)
				if err != nil {
					return frames, err
				}
				update.Samples = append(update.Samples, sample)
			}
			frames = append(frames, &pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Property{Property: update}})
		}
	}
	return frames, nil
}

// 两端使用相同的 protojson 表达，保留 int64 精度和复合值中的 JSON 字符串。
func toSample(v *datav1.PropertySample) (*pushv1.PropertyUpdate_Sample, error) {
	raw, err := protojson.Marshal(v)
	if err != nil {
		return nil, err
	}
	s := new(pushv1.PropertyUpdate_Sample)
	if err := protojson.Unmarshal(raw, s); err != nil {
		return nil, err
	}
	return s, nil
}
