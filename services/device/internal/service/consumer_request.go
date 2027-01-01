package service

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/chunk"
	"github.com/linxin2429/Starling/protocol/topic"
)

// Request 是属主处理器收到的已核对请求。同一批只含一个租户。
type Request struct {
	TenantID, ProductID, DeviceID, MID uuid.UUID
	Received                           time.Time
	Body                               *eventv1.DeviceRequest
	Topic                              topic.Info
}

// RequestResult 只在提交成功后返回。业务拒绝也应答，基础设施错误由处理器另行返回。
type RequestResult struct {
	Code    alink.Code
	Message string
	Data    []byte
	Frame   []byte
}

// RequestHandler 每次调用对应一个事务。只有影子会收到多条请求。
type RequestHandler func(context.Context, []Request) ([]RequestResult, error)

// RequestMetrics 只接收已核对的方法、设备码和固定结果。
type RequestMetrics interface {
	Request(method string, code alink.Code)
	Reply(ctx context.Context, method, result string, elapsed time.Duration)
}

// RequestConsumer 按请求类别分派。未启用的类别遵循原有的 501 应答。
type RequestConsumer struct {
	Clock      clock.Clock
	IDs        idgen.Generator
	Partitions int
	Handlers   map[string]RequestHandler
	Send       func(context.Context, string, *eventv1.DownlinkMessage) error
	Metrics    RequestMetrics
	Limiter    ratelimit.Limiter
	Limits     map[string]ratelimit.Limit
}

type pendingRequest struct {
	Request
	gateway, class string
	until          time.Time
	result         RequestResult
}

func requestClass(i topic.Info, r *eventv1.DeviceRequest) string {
	if i.Reply || i.Direction != topic.DirectionUp || i.ReplyTopic() == "" {
		return ""
	}
	if i.Kind == topic.KindShadowUpdate {
		switch r.Method {
		case "report", "get", "delete":
			return "shadow"
		}
		return ""
	}
	if i.Method != r.Method {
		return ""
	}
	switch i.Kind {
	case topic.KindConfigGet:
		return "config"
	case topic.KindDeviceInfoUpdate, topic.KindDeviceInfoDelete:
		return "tag"
	case topic.KindTopoAdd, topic.KindTopoDelete, topic.KindTopoGet, topic.KindSubRegister:
		return "topo"
	case topic.KindFileUploadRequest:
		return "file"
	case topic.KindFileDownload:
		var file struct {
			ID string `json:"fileId"`
		}
		if json.Unmarshal(r.Params, &file) == nil && strings.HasPrefix(file.ID, "fw-") {
			return ""
		}
		return "file"
	default:
		return ""
	}
}

func validRequestID(value string) (uuid.UUID, bool) {
	id, err := uuid.Parse(value)
	return id, err == nil && id != uuid.Nil && id.String() == value
}

func requestAddress(m *mq.Message) (mq.EventAddress, error) {
	addr, ok := mq.ParseEventSubject(m.Subject)
	if !ok || addr.TenantID != m.Tenant() || m.Type() == "" || len(m.Header[mq.HeaderType]) != 1 ||
		len(m.Header[mq.HeaderSource]) != 1 || m.Source() != mq.SourceOf("processor") {
		return mq.EventAddress{}, mq.Permanent(errors.New("device: 设备请求主题、来源或租户无效"))
	}
	if m.Type() != mq.CETypeRequestReceived {
		return mq.EventAddress{}, mq.ErrSkip
	}
	return addr, nil
}

func (c *RequestConsumer) decode(m *mq.Message) (pendingRequest, error) {
	var p pendingRequest
	addr, err := requestAddress(m)
	if err != nil {
		return p, err
	}
	var ev eventv1.DeviceEvent
	if err := m.Unmarshal(&ev); err != nil {
		return p, mq.Permanent(err)
	}
	if ev.GetType() != eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REQUEST ||
		ev.GetTenantId() != addr.TenantID.String() || ev.GetProductId() != addr.ProductID.String() {
		return p, mq.Permanent(errors.New("device: 请求类型、租户或产品不一致"))
	}
	if ev.GetSimulated() {
		return p, mq.ErrSkip
	}
	if err := p.identify(m, &ev, addr, c.Partitions); err != nil {
		return p, mq.Permanent(err)
	}
	p.Body = ev.GetRequest()
	if err := p.validateBody(addr.Type); err != nil {
		return p, mq.Permanent(err)
	}
	p.until = p.Received.Add(30 * time.Second)
	if p.Topic.Kind == topic.KindFileDownload {
		p.until = p.Received.Add(10 * time.Second)
	}
	return p, nil
}

func (p *pendingRequest) identify(m *mq.Message, ev *eventv1.DeviceEvent, addr mq.EventAddress, partitions int) error {
	p.TenantID, p.ProductID, p.gateway = addr.TenantID, addr.ProductID, ev.GetGatewayId()
	if p.gateway != "" {
		if _, valid := validRequestID(p.gateway); !valid {
			return errors.New("device: 网关身份无效")
		}
	}
	var ok bool
	p.DeviceID, ok = validRequestID(ev.GetDeviceId())
	if !ok || addr.Partition != mq.Partition(p.DeviceID, partitions) {
		return errors.New("device: 请求设备或分区不一致")
	}
	p.MID, ok = validRequestID(ev.GetMid())
	if !ok || len(m.Header[mq.HeaderID]) != 1 || ev.GetMid() != m.ID() ||
		!ev.GetReceiveTime().IsValid() || ev.GetBackfill() || !ev.GetEventTime().IsValid() ||
		!ev.GetReceiveTime().AsTime().Equal(ev.GetEventTime().AsTime()) {
		return errors.New("device: 请求标识或接收时刻无效")
	}
	p.Received = ev.GetReceiveTime().AsTime()
	return nil
}

func (p *pendingRequest) validateBody(token string) error {
	r := p.Body
	if r == nil || protovalidate.Validate(r) != nil || !alink.ValidID(r.DeviceMessageId) ||
		!jsontext.Value(r.Params).IsValid() || r.CertificateFingerprint != "" ||
		(r.WantAck && (r.Node == "" || r.ConnectionId == "")) {
		return errors.New("device: 请求字段非法")
	}
	info, err := topic.Classify(r.Topic)
	if err != nil {
		return errors.New("device: 请求 Topic 非法")
	}
	p.Topic, p.class = info, requestClass(info, r)
	if p.class == "" || mq.RequestEventType(p.class) != token {
		return errors.New("device: 请求路由与 Topic 或方法不一致")
	}
	return nil
}

func (p *pendingRequest) limited() bool {
	switch p.Topic.Kind {
	case topic.KindShadowUpdate:
		return p.Body.Method != "get"
	case topic.KindFileUploadRequest:
		var upload struct {
			Op string `json:"op"`
		}
		return json.Unmarshal(p.Body.Params, &upload) == nil && upload.Op == "init"
	case topic.KindFileDownload, topic.KindConfigGet:
		return false
	default:
		return true
	}
}

// admit 仅对首次、可及时应答的写请求计费。特殊操作在限流之后再次核对，防止等候时跨过截止。
func (c *RequestConsumer) admit(ctx context.Context, p *pendingRequest, first bool) (bool, error) {
	if first && !c.Clock.Now().After(p.until) && p.limited() {
		key := p.class + ":" + idgen.Compact(p.TenantID) + ":{" + idgen.Compact(p.DeviceID) + "}"
		r, err := ratelimit.Allow(ctx, c.Limiter, key, c.Limits[p.class])
		if err != nil {
			return false, fmt.Errorf("device: 设备请求限流: %w", err)
		}
		if !r.Allowed {
			p.result = RequestResult{Code: alink.CodeTooManyRequests, Message: "too many requests"}
			return false, nil
		}
	}
	expires := p.Topic.Kind == topic.KindFileDownload || p.Topic.Kind == topic.KindSubRegister
	if expires && c.Clock.Now().After(p.until) {
		return false, nil
	}
	return true, nil
}

// Handle 处理配置、标签、拓扑和文件，事务之间不共享结果。
func (c *RequestConsumer) Handle(ctx context.Context, d *mq.Delivery) error {
	p, err := c.decode(&d.Message)
	if err != nil {
		return err
	}
	if run, err := c.admit(ctx, &p, d.NumDelivered() == 1); err != nil {
		return err
	} else if run {
		if err := c.apply(ctx, []*pendingRequest{&p}); err != nil {
			return err
		}
	}
	c.reply(ctx, &p)
	return nil
}

func (c *RequestConsumer) apply(ctx context.Context, group []*pendingRequest) error {
	handler := c.Handlers[group[0].class]
	if handler == nil {
		for _, p := range group {
			p.result = RequestResult{Code: alink.CodeUnsupported, Message: "unsupported"}
		}
		return nil
	}
	requests := make([]Request, len(group))
	for i, p := range group {
		requests[i] = p.Request
	}
	results, err := handler(systemContext(ctx, group[0].TenantID), requests)
	if err != nil {
		return err
	}
	if len(results) != len(group) {
		return errors.New("device: 设备请求结果数与请求数不一致")
	}
	for i := range group {
		if results[i].Code == 0 {
			return errors.New("device: 设备请求结果缺少应答码")
		}
		group[i].result = results[i]
	}
	return nil
}

// HandleShadow 按租户提交、按设备顺序应答。同批的限流拒绝也排在该设备先前的请求之后。
func (c *RequestConsumer) HandleShadow(ctx context.Context, ds []*mq.Delivery) []error {
	ps := make([]pendingRequest, len(ds))
	errs := make([]error, len(ds))
	byDevice := make(map[uuid.UUID][]int)
	for i, d := range ds {
		ps[i], errs[i] = c.decode(&d.Message)
		if errs[i] == nil {
			id := ps[i].DeviceID
			byDevice[id] = append(byDevice[id], i)
		}
	}
	run := make([]bool, len(ps))
	eachDevice(byDevice, func(i int) {
		run[i], errs[i] = c.admit(ds[i].Context(ctx), &ps[i], ds[i].NumDelivered() == 1)
	})
	c.applyShadows(ctx, ps, run, errs)
	eachDevice(byDevice, func(i int) {
		if errs[i] == nil {
			c.reply(ds[i].Context(ctx), &ps[i])
		}
	})
	return errs
}

func (c *RequestConsumer) applyShadows(ctx context.Context, ps []pendingRequest, run []bool, errs []error) {
	byTenant := make(map[uuid.UUID][]int)
	for i, ok := range run {
		if ok {
			byTenant[ps[i].TenantID] = append(byTenant[ps[i].TenantID], i)
		}
	}
	for _, indexes := range byTenant {
		group := make([]*pendingRequest, len(indexes))
		for j, i := range indexes {
			group[j] = &ps[i]
		}
		if err := c.apply(ctx, group); err != nil {
			for _, i := range indexes {
				errs[i] = err
			}
		}
	}
}

func eachDevice(groups map[uuid.UUID][]int, fn func(int)) {
	if len(groups) == 1 {
		for _, indexes := range groups {
			for _, i := range indexes {
				fn(i)
			}
		}
		return
	}
	workers := make(chan struct{}, 16)
	var wg sync.WaitGroup
	for _, indexes := range groups {
		workers <- struct{}{}
		wg.Go(func() {
			defer func() { <-workers }()
			for _, i := range indexes {
				fn(i)
			}
		})
	}
	wg.Wait()
}

func (c *RequestConsumer) reply(ctx context.Context, p *pendingRequest) {
	if p.result.Code != 0 {
		c.Metrics.Request(p.Body.Method, p.result.Code)
	}
	if !p.Body.WantAck {
		return
	}
	result := c.publishReply(ctx, p)
	c.Metrics.Reply(ctx, p.Body.Method, result, c.Clock.Since(p.Received))
}

func (c *RequestConsumer) publishReply(ctx context.Context, p *pendingRequest) string {
	if p.result.Code == 0 || c.Clock.Now().After(p.until) {
		return "late"
	}
	payload, err := p.encode()
	if err != nil {
		return "failed"
	}
	now := c.Clock.Now()
	if now.After(p.until) {
		return "late"
	}
	msg := &eventv1.DownlinkMessage{
		Mid: c.IDs.New().String(), TenantId: p.TenantID.String(), DeviceId: p.DeviceID.String(),
		Kind:       eventv1.DownlinkKind_DOWNLINK_KIND_SYSTEM_REPLY,
		ProductKey: p.Topic.ProductKey, DeviceName: p.Topic.DeviceName, GatewayId: p.gateway,
		ConnectionId: p.Body.ConnectionId, Topic: p.Topic.ReplyTopic(), Payload: payload,
		ExpireTime: timestamppb.New(now.Add(10 * time.Second)),
	}
	if err := c.Send(ctx, p.Body.Node, msg); err != nil {
		return "failed"
	}
	return "sent"
}

func (p *pendingRequest) encode() ([]byte, error) {
	r := p.result
	if p.Topic.Kind == topic.KindFileDownload {
		if r.Code == alink.CodeOK {
			return r.Frame, nil
		}
		return chunk.EncodeError(p.Body.DeviceMessageId, r.Code, r.Message)
	}
	reply := alink.Reply{ID: p.Body.DeviceMessageId, Code: r.Code, Msg: r.Message, Data: r.Data}
	if p.Topic.Kind == topic.KindShadowUpdate {
		reply.Method = "reply"
	}
	return alink.EncodeReply(reply)
}
