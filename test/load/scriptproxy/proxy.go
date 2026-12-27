// Package scriptproxy 在本机压测环境中代理一个脚本服务副本，只对已指定的租户注入在途连接中断。
package scriptproxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/clock"
)

// Event 记录容器终止、被中断的请求、解码观测或控制器错误。Caller 为来源 IP，供调用方按副本归并。
// 解码事件中 Time 为完成时间，Duration、Code 和 Count 分别记录耗时、gRPC 状态和输入条数。
type Event struct {
	Time                          time.Time
	Caller, TenantID, Kind, Error string
	Duration                      time.Duration
	Code                          codes.Code
	Count                         int
}

// Proxy 仅管理前后端连接。具体的 Compose 环境和用于终止受测副本的回调由压测编排器提供。
type Proxy struct {
	server    *grpc.Server
	upstream  *grpc.ClientConn
	clk       clock.Clock
	terminate func(context.Context) error
	done      chan error
	closeOnce sync.Once
	closeErr  error

	mu          sync.Mutex
	tenant      string
	observe     string
	events      []Event
	connections map[string]net.Conn
	active      *incident
}

// incident 对同一副本的一次退出只计数一次。并发命中的多个请求分别计入各自调用方。
type incident struct {
	done    chan struct{}
	tenant  string
	callers []string
	err     error
}

// Start 为本机或 Compose 私网中的单个副本启动明文 gRPC 代理。成功后由代理接管 listener。
func Start(listener net.Listener, upstream string, terminate func(context.Context) error) (*Proxy, error) {
	endpoint, err := netip.ParseAddrPort(upstream)
	if err != nil || endpoint.Port() == 0 || !endpoint.Addr().IsLoopback() && !endpoint.Addr().IsPrivate() {
		return nil, errors.New("scriptproxy: 上游必须是回环或私网 IP 和端口")
	}
	if listener == nil || terminate == nil {
		return nil, errors.New("scriptproxy: 缺少监听器或容器控制器")
	}
	cc, err := grpc.NewClient("passthrough:///"+upstream, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(17<<20)))
	if err != nil {
		return nil, fmt.Errorf("scriptproxy: 创建上游连接: %w", err)
	}
	p := &Proxy{
		clk: clock.Real(), upstream: cc, terminate: terminate, done: make(chan error, 1),
		connections: make(map[string]net.Conn),
		// 探测间隔的下限与 grpcx 服务端相同，否则代理会以 too_many_pings 断开调用方的空闲连接。
		server: grpc.NewServer(grpc.MaxSendMsgSize(17<<20), grpc.WaitForHandlers(true), grpc.KeepaliveEnforcementPolicy(
			keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true},
		)),
	}
	scriptv1.RegisterInternalServiceServer(p.server, &relay{p: p})
	healthv1.RegisterHealthServer(p.server, &healthRelay{p: p})
	cc.Connect()
	go func() { p.done <- p.server.Serve(&trackedListener{Listener: listener, p: p}) }()
	return p, nil
}

// Arm 向指定租户的已发布脚本请求注入故障。草稿和健康检查始终原样转发。
func (p *Proxy) Arm(tenantID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tenant = tenantID
}

// Disarm 停止新的注入，不打断已经发出的容器控制命令。
func (p *Proxy) Disarm() { p.Arm("") }

// ObserveDecode 记录指定租户发起的逐次 DecodeRaw 调用，传空字符串停止记录新请求。
// 观测与故障注入分别选择租户，以便核对另一租户在注入期间的慢调用次数。
func (p *Proxy) ObserveDecode(tenantID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.observe = tenantID
}

// Events 返回按观测时间排序的事件快照，不携带脚本、报文或服务令牌。
func (p *Proxy) Events() []Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.events)
}

// Close 终止代理并等待所有处理协程退出。
func (p *Proxy) Close() error {
	p.closeOnce.Do(func() {
		p.Disarm()
		p.server.Stop()
		err := <-p.done
		if errors.Is(err, grpc.ErrServerStopped) {
			err = nil
		}
		p.closeErr = errors.Join(err, p.upstream.Close())
	})
	return p.closeErr
}

type trackedListener struct {
	net.Listener
	p *Proxy
}

func (l *trackedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	key := c.RemoteAddr().String()
	l.p.mu.Lock()
	l.p.connections[key] = c
	l.p.mu.Unlock()
	return &trackedConn{Conn: c, forget: func() {
		l.p.mu.Lock()
		defer l.p.mu.Unlock()
		if l.p.connections[key] == c {
			delete(l.p.connections, key)
		}
	}}, nil
}

type trackedConn struct {
	net.Conn
	forget func()
}

func (c *trackedConn) Close() error {
	c.forget()
	return c.Conn.Close()
}

func (p *Proxy) intercept(ctx context.Context, tenant string) error {
	p.mu.Lock()
	if tenant == "" || tenant != p.tenant {
		p.mu.Unlock()
		return nil
	}
	source, _ := peer.FromContext(ctx)
	caller, _, _ := net.SplitHostPort(source.Addr.String())
	first := p.active == nil
	if first {
		p.active = &incident{done: make(chan struct{}), tenant: tenant}
	}
	hit := p.active
	hit.callers = append(hit.callers, caller)
	p.mu.Unlock()
	if first {
		p.interrupt(ctx, hit)
	}
	<-hit.done
	if hit.err != nil {
		return status.Error(codes.Unavailable, "脚本副本不可用")
	}
	// 中断的连接已在 interrupt 关闭，返回值不会被转换成能够到达客户端的 gRPC trailer。
	return status.Error(codes.Canceled, "连接已重置")
}

func (p *Proxy) interrupt(ctx context.Context, hit *incident) {
	// 上一个进程退出到容器重启之间的请求属于连接失败，不能再次计为容器退出。
	ready, err := healthv1.NewHealthClient(p.upstream).Check(ctx, &healthv1.HealthCheckRequest{})
	if err != nil || ready.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		p.complete(hit, false, errors.New("上游未就绪"))
		return
	}
	// 触发注入的请求随时可能超时或取消，不能打断控制命令，否则容器已终止而恢复步骤不会执行。
	control := context.WithoutCancel(ctx)
	watch, stop := context.WithCancel(control)
	result := make(chan error, 1)
	go func() {
		defer stop()
		result <- p.terminate(control)
	}()
	// 进程退出时连接立即断开，早于控制命令返回。此时就重置调用方，与真实的进程退出一致。
	if !p.upstream.WaitForStateChange(watch, connectivity.Ready) {
		p.complete(hit, true, <-result)
		return
	}
	p.complete(hit, true, nil)
	if err := <-result; err != nil {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.events = append(p.events, Event{
			Time: p.clk.Now(), Caller: hit.callers[0], TenantID: hit.tenant, Kind: "error", Error: err.Error(),
		})
	}
}

func (p *Proxy) complete(hit *incident, attempted bool, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	defer close(hit.done)
	hit.err = err
	p.active = nil
	e := Event{Time: p.clk.Now(), Caller: hit.callers[0], TenantID: hit.tenant, Kind: "killed"}
	if err != nil {
		if attempted {
			e.Kind, e.Error = "error", err.Error()
			p.events = append(p.events, e)
		}
		return
	}
	p.events = append(p.events, e)
	// 终止容器后重置连接，复现其余租户共享连接时在途调用同时中断。此处关闭底层连接，
	// 跟踪包装器由 gRPC 回收；直接返回 UNAVAILABLE 会制造 trailer，令调用方误判为整池故障。
	for _, conn := range p.connections {
		if tcp, ok := conn.(*net.TCPConn); ok {
			if err := tcp.SetLinger(0); err != nil && !errors.Is(err, net.ErrClosed) {
				e.Kind, e.Error = "error", err.Error()
				p.events = append(p.events, e)
			}
		}
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			e.Kind, e.Error = "error", err.Error()
			p.events = append(p.events, e)
		}
	}
	for _, caller := range hit.callers {
		p.events = append(p.events, Event{Time: p.clk.Now(), Kind: "interrupted", TenantID: hit.tenant, Caller: caller})
	}
}

// 代理不构造新的服务身份。保留原有令牌、追踪与请求 ID，传输层保留字段由下一个连接生成。
func outgoing(ctx context.Context) context.Context {
	md, _ := metadata.FromIncomingContext(ctx)
	for key := range md {
		if strings.HasPrefix(key, ":") || strings.HasPrefix(key, "grpc-") ||
			key == "content-type" || key == "user-agent" || key == "te" {
			md.Delete(key)
		}
	}
	return metadata.NewOutgoingContext(ctx, md)
}

func forward[T any](ctx context.Context, p *Proxy, tenant, method string, req any) (*T, error) {
	if err := p.intercept(ctx, tenant); err != nil {
		return nil, err
	}
	res := new(T)
	err := p.upstream.Invoke(outgoing(ctx), method, req, res)
	if err != nil {
		p.mu.Lock()
		hit := p.active
		p.mu.Unlock()
		if hit != nil {
			<-hit.done
		}
		return nil, err
	}
	return res, nil
}

type relay struct {
	scriptv1.UnimplementedInternalServiceServer
	p *Proxy
}

func (r *relay) DecodeRaw(ctx context.Context, req *scriptv1.DecodeRawRequest,
) (*scriptv1.DecodeRawResponse, error) {
	tenant := req.GetScript().GetTenantId()
	r.p.mu.Lock()
	observe := tenant != "" && tenant == r.p.observe
	r.p.mu.Unlock()
	started := r.p.clk.Now()
	res, err := forward[scriptv1.DecodeRawResponse](ctx, r.p, tenant,
		scriptv1.InternalService_DecodeRaw_FullMethodName, req)
	if observe {
		source, _ := peer.FromContext(ctx)
		caller, _, _ := net.SplitHostPort(source.Addr.String())
		r.p.mu.Lock()
		end := r.p.clk.Now()
		r.p.events = append(r.p.events, Event{
			Time: end, Caller: caller, TenantID: tenant, Kind: "decode",
			Duration: end.Sub(started), Code: status.Code(err), Count: len(req.GetInputs()),
		})
		r.p.mu.Unlock()
	}
	return res, err
}

func (r *relay) EncodeRaw(ctx context.Context, req *scriptv1.EncodeRawRequest,
) (*scriptv1.EncodeRawResponse, error) {
	return forward[scriptv1.EncodeRawResponse](ctx, r.p, req.GetScript().GetTenantId(),
		scriptv1.InternalService_EncodeRaw_FullMethodName, req)
}

func (r *relay) TransformPayload(ctx context.Context, req *scriptv1.TransformPayloadRequest,
) (*scriptv1.TransformPayloadResponse, error) {
	return forward[scriptv1.TransformPayloadResponse](ctx, r.p, req.GetScript().GetTenantId(),
		scriptv1.InternalService_TransformPayload_FullMethodName, req)
}

func (r *relay) RunDraftScript(ctx context.Context, req *scriptv1.RunDraftScriptRequest,
) (*scriptv1.RunDraftScriptResponse, error) {
	return forward[scriptv1.RunDraftScriptResponse](ctx, r.p, "",
		scriptv1.InternalService_RunDraftScript_FullMethodName, req)
}

type healthRelay struct {
	healthv1.UnimplementedHealthServer
	p *Proxy
}

func (r *healthRelay) Check(ctx context.Context, req *healthv1.HealthCheckRequest,
) (*healthv1.HealthCheckResponse, error) {
	return forward[healthv1.HealthCheckResponse](ctx, r.p, "", healthv1.Health_Check_FullMethodName, req)
}
