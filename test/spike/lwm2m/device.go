package lwm2m

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	"github.com/plgd-dev/go-coap/v3/mux"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// Content 是设备返回的内容：原始负载与解码后的记录。
type Content struct {
	Format  ContentFormat
	Payload []byte
	Records []Record
}

// Value 返回指定路径的值。
func (c Content) Value(p Path) (Value, bool) {
	for i := range c.Records {
		if c.Records[i].Path == p {
			return c.Records[i].Value, true
		}
	}
	return Value{}, false
}

// WriteMode 是写操作的语义。
type WriteMode int

// 写操作语义（LwM2M Core §6.3.3）。
const (
	// WriteReplace 用 PUT 整体替换目标（资源或对象实例）。
	WriteReplace WriteMode = iota
	// WritePartialUpdate 用 POST 部分更新对象实例，只修改负载中出现的资源。
	WritePartialUpdate
)

// Notification 是一次 Observe 通知（首个响应也作为通知交付）。
type Notification struct {
	Sequence uint32
	Content  Content
	// Err 非空表示该通知无法解码，Content 只有原始负载。
	Err error
}

// observeCancelTimeout 是注册失效时向设备异步发送取消观察的超时。
const observeCancelTimeout = 5 * time.Second

// Observation 是一个进行中的 Observe。观察与建立它时的注册和下行连接绑定：注册注销、过期、被同一 endpoint
// 的新注册替换，或下行连接变化 / 重建时，观察随之结束（Done 关闭，之后到达的通知被丢弃），需要重新建立。
type Observation struct {
	srv   *Server
	regID string
	conn  mux.Conn
	obs   mux.Observation // DoObserve 返回后、登记到 Server 之前写入，之后只读

	done       chan struct{}
	endOnce    sync.Once
	cancelOnce sync.Once
	cancelErr  error
}

// Done 返回观察结束时关闭的通道：主动取消，或注册 / 连接失效。
func (o *Observation) Done() <-chan struct{} { return o.done }

func (o *Observation) active() bool {
	select {
	case <-o.done:
		return false
	default:
		return true
	}
}

func (o *Observation) end() { o.endOnce.Do(func() { close(o.done) }) }

// Cancel 发送 Observe=1 主动取消观察（LwM2M Cancel Observation）；重复调用无副作用。
// 观察已因注册失效而结束时，取消请求已由服务端异步发出，这里不再重复发送。
func (o *Observation) Cancel(ctx context.Context) error {
	o.srv.untrackObservation(o)
	o.end()
	return o.cancelRemote(ctx)
}

// cancelRemote 向设备发送一次取消观察，只执行一次。
func (o *Observation) cancelRemote(ctx context.Context) error {
	o.cancelOnce.Do(func() {
		if err := o.obs.Cancel(ctx); err != nil {
			o.cancelErr = errorx.Unavailable(ReasonDeviceUnreachable, "取消观察失败").WithCause(err)
		}
	})
	return o.cancelErr
}

// Read 读取对象、对象实例、资源或资源实例；accept 指定期望的内容格式。
func (s *Server) Read(ctx context.Context, endpoint string, p Path, accept ContentFormat) (Content, error) {
	conn, err := s.conn(endpoint)
	if err != nil {
		return Content{}, err
	}
	req, err := conn.NewGetRequest(ctx, p.String())
	if err != nil {
		return Content{}, transportErr(err)
	}
	defer conn.ReleaseMessage(req)
	req.SetAccept(message.MediaType(accept))
	resp, err := conn.Do(req)
	if err != nil {
		return Content{}, transportErr(err)
	}
	defer conn.ReleaseMessage(resp)
	if err := expect(resp, codes.Content); err != nil {
		return Content{}, err
	}
	return decodeResponse(resp, p, accept)
}

// Discover 发现对象、对象实例或资源及其属性（GET + Accept: link-format）。
func (s *Server) Discover(ctx context.Context, endpoint string, p Path) ([]Link, error) {
	c, err := s.Read(ctx, endpoint, p, FormatLinkFormat)
	if err != nil {
		return nil, err
	}
	return ParseLinkFormat(string(c.Payload))
}

// Write 写入记录。WriteReplace 用 PUT，WritePartialUpdate 用 POST（仅对象实例）。
func (s *Server) Write(ctx context.Context, endpoint string, target Path, format ContentFormat,
	records []Record, mode WriteMode,
) error {
	if mode == WritePartialUpdate && target.Depth() != 2 {
		return errorx.InvalidArgument(ReasonInvalidPath, "部分更新只能作用于对象实例")
	}
	payload, err := Encode(format, target, records)
	if err != nil {
		return err
	}
	conn, err := s.conn(endpoint)
	if err != nil {
		return err
	}
	var resp *pool.Message
	if mode == WritePartialUpdate {
		resp, err = conn.Post(ctx, target.String(), message.MediaType(format), bytes.NewReader(payload))
	} else {
		resp, err = conn.Put(ctx, target.String(), message.MediaType(format), bytes.NewReader(payload))
	}
	if err != nil {
		return transportErr(err)
	}
	defer conn.ReleaseMessage(resp)
	return expect(resp, codes.Changed)
}

// WriteAttributes 设置通知属性（PUT + Uri-Query，例如 "pmin=1"、"pmax=5"）。
func (s *Server) WriteAttributes(ctx context.Context, endpoint string, p Path, attrs ...string) error {
	conn, err := s.conn(endpoint)
	if err != nil {
		return err
	}
	req, err := conn.NewPutRequest(ctx, p.String(), message.TextPlain, nil)
	if err != nil {
		return transportErr(err)
	}
	defer conn.ReleaseMessage(req)
	for _, a := range attrs {
		if err := req.AddQuery(a); err != nil {
			return transportErr(err)
		}
	}
	resp, err := conn.Do(req)
	if err != nil {
		return transportErr(err)
	}
	defer conn.ReleaseMessage(resp)
	return expect(resp, codes.Changed)
}

// Execute 执行资源（POST，参数为空时不带负载）。
func (s *Server) Execute(ctx context.Context, endpoint string, p Path, args string) error {
	if p.Depth() != 3 {
		return errorx.InvalidArgument(ReasonInvalidPath, "执行操作只能作用于资源")
	}
	conn, err := s.conn(endpoint)
	if err != nil {
		return err
	}
	var resp *pool.Message
	if args == "" {
		resp, err = conn.Post(ctx, p.String(), message.TextPlain, nil)
	} else {
		resp, err = conn.Post(ctx, p.String(), message.TextPlain, strings.NewReader(args))
	}
	if err != nil {
		return transportErr(err)
	}
	defer conn.ReleaseMessage(resp)
	return expect(resp, codes.Changed)
}

// Observe 观察路径；每个通知（含首个响应）解码后同步回调 onNotify，回调不能阻塞。
// ctx 只约束建立观察的请求；观察在 Cancel、注册失效（注销、过期、被替换）或下行连接变化时结束，
// 结束后不再回调，调用方可通过 Observation.Done 感知并在设备重新注册后重新建立。
func (s *Server) Observe(ctx context.Context, endpoint string, p Path, accept ContentFormat,
	onNotify func(Notification),
) (*Observation, error) {
	conn, regID, err := s.session(endpoint)
	if err != nil {
		return nil, err
	}
	o := &Observation{srv: s, regID: regID, conn: conn, done: make(chan struct{})}
	req, err := conn.NewObserveRequest(ctx, p.String())
	if err != nil {
		return nil, transportErr(err)
	}
	defer conn.ReleaseMessage(req)
	req.SetAccept(message.MediaType(accept))
	obs, err := conn.DoObserve(req, func(n *pool.Message) {
		if !o.active() {
			// 注册或连接已失效：丢弃旧观察的通知，避免归到失效的注册上。
			return
		}
		seq, _ := n.Observe()
		c, derr := decodeResponse(n, p, accept)
		onNotify(Notification{Sequence: seq, Content: c, Err: derr})
	})
	if err != nil {
		return nil, errorx.Unavailable(ReasonDeviceResponse, "建立观察失败").WithCause(err)
	}
	o.obs = obs
	if !s.trackObservation(o) {
		// 建立观察期间注册已失效或连接已变化：立即结束并异步取消。
		s.endObservations(ctx, regID, map[*Observation]struct{}{o: {}}, "建立观察期间注册或连接失效")
		return nil, unreachable(endpoint)
	}
	return o, nil
}

// conn 返回注册对应的下行连接。
func (s *Server) conn(endpoint string) (mux.Conn, error) {
	c, _, err := s.session(endpoint)
	return c, err
}

// session 返回注册对应的下行连接与注册标识。UDP 连接因不活跃被关闭时按地址重建，原连接上的观察随之失效
// （设备的通知会到达新连接，但新连接上没有对应的 token）；DTLS 会话只能由客户端重新握手建立。
func (s *Server) session(endpoint string) (mux.Conn, string, error) {
	reg, ok := s.registry.ByEndpoint(endpoint)
	if !ok {
		return nil, "", errorx.NotFound(ReasonRegistrationNotFound, "设备未注册").WithMetadata("endpoint", endpoint)
	}
	s.mu.Lock()
	sess := s.sessions[reg.ID]
	s.mu.Unlock()
	if sess == nil {
		return nil, "", unreachable(endpoint)
	}
	select {
	case <-sess.conn.Done():
	default:
		return sess.conn, reg.ID, nil
	}
	ua, isUDP := sess.addr.(*net.UDPAddr)
	if reg.Secure() || !isUDP || s.udpSrv == nil {
		s.invalidateObservations(reg.ID, sess.conn, "下行连接已关闭")
		return nil, "", unreachable(endpoint)
	}
	cc, err := s.udpSrv.NewConn(ua)
	if err != nil {
		return nil, "", unreachable(endpoint).WithCause(err)
	}
	s.mu.Lock()
	if cur := s.sessions[reg.ID]; cur == sess {
		s.sessions[reg.ID] = &session{conn: cc, addr: ua}
	}
	s.mu.Unlock()
	s.invalidateObservations(reg.ID, sess.conn, "UDP 连接因不活跃被回收后重建")
	return cc, reg.ID, nil
}

// invalidateObservations 结束建立在已关闭连接 dead 上的观察（不再向已关闭的连接发送取消）。
func (s *Server) invalidateObservations(regID string, dead mux.Conn, reason string) {
	s.mu.Lock()
	obs := s.takeObservationsLocked(regID, func(o *Observation) bool { return o.conn == dead })
	s.mu.Unlock()
	s.endObservationsLocal(regID, obs, reason)
}

func unreachable(endpoint string) *errorx.Error {
	return errorx.Unavailable(ReasonDeviceUnreachable, "设备连接不可用").WithMetadata("endpoint", endpoint)
}

// decodeResponse 读取响应负载并按 Content-Format 解码；响应缺少 Content-Format 时按请求的 accept 解码。
func decodeResponse(resp *pool.Message, p Path, accept ContentFormat) (Content, error) {
	format := accept
	if cf, err := resp.ContentFormat(); err == nil {
		format = ContentFormat(cf)
	}
	var payload []byte
	if resp.Body() != nil {
		b, err := io.ReadAll(resp.Body())
		if err != nil {
			return Content{Format: format}, errorx.InvalidArgument(ReasonInvalidPayload, "读取响应负载失败").WithCause(err)
		}
		payload = b
	}
	c := Content{Format: format, Payload: payload}
	if format == FormatLinkFormat {
		return c, nil
	}
	recs, err := Decode(format, p, payload)
	if err != nil {
		return c, err
	}
	c.Records = recs
	return c, nil
}

// expect 检查响应码，失败时映射为 errorx 错误，CoAP 响应码放入 metadata。
func expect(resp *pool.Message, want codes.Code) error {
	got := resp.Code()
	if got == want {
		return nil
	}
	return CoAPError(got)
}

// CoAPError 把设备返回的 CoAP 错误响应码映射为 errorx 错误（metadata 中的 coap_code 为原始码）。
func CoAPError(c codes.Code) *errorx.Error {
	code := errorx.CodeUnknown
	switch c {
	case codes.BadRequest, codes.BadOption, codes.RequestEntityIncomplete:
		code = errorx.CodeInvalidArgument
	case codes.Unauthorized, codes.Forbidden:
		code = errorx.CodePermissionDenied
	case codes.NotFound:
		code = errorx.CodeNotFound
	case codes.MethodNotAllowed, codes.PreconditionFailed:
		code = errorx.CodeFailedPrecondition
	case codes.NotAcceptable, codes.UnsupportedMediaType:
		code = errorx.CodeUnimplemented
	case codes.RequestEntityTooLarge:
		code = errorx.CodeResourceExhausted
	case codes.InternalServerError:
		code = errorx.CodeInternal
	case codes.ServiceUnavailable, codes.GatewayTimeout, codes.BadGateway:
		code = errorx.CodeUnavailable
	case codes.NotImplemented:
		code = errorx.CodeUnimplemented
	default:
		// 其他响应码（含非错误码）保持 Unknown，原始码见 metadata。
	}
	return errorx.Newf(code, ReasonDeviceResponse, "设备返回错误响应 %s", c).WithMetadata("coap_code", c.String())
}

// transportErr 把 go-coap 传输错误映射为 errorx：超时为 DeadlineExceeded，其余为 Unavailable。
func transportErr(err error) *errorx.Error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errorx.DeadlineExceeded(ReasonDeviceUnreachable, "设备请求超时").WithCause(err)
	}
	if errors.Is(err, context.Canceled) {
		return errorx.Canceled(ReasonDeviceUnreachable, "设备请求被取消").WithCause(err)
	}
	return errorx.Unavailable(ReasonDeviceUnreachable, "设备请求失败").WithCause(err)
}
