package sink

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"

	"buf.build/go/protovalidate"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// Consumer 只消费本组的独立工作队列。框架负责接管后确认及永久错误隔离。
type Consumer struct {
	Group    string
	Registry biz.Registry
	Receiver biz.Acceptor
	Metrics  biz.Observer
}

// Spec 固定授权流、显式确认和在途上限。
func (c *Consumer) Spec() mq.ConsumerSpec {
	return mq.ConsumerSpec{
		Service: "rule", Durable: "rule-sink-" + c.Group,
		Streams: []string{mq.StreamSink + "_" + c.Group}, FilterSubjects: []string{mq.SinkFilter()},
		AckWait: 30 * time.Second, HandlerTimeout: 10 * time.Second, MaxDeliver: 5, MaxAckPending: 4096,
		BatchSize: 64, Concurrency: 16, Handler: c.consume,
	}
}

func (c *Consumer) consume(ctx context.Context, d *mq.Delivery) error {
	if d.Type() != mq.CETypeSinkRequested {
		return mq.ErrSkip
	}
	p, err := c.validate(&d.Message, d.Stream(), d.Sequence())
	if err == nil {
		err = c.Receiver.Accept(ctx, p)
	}
	if c.Metrics != nil {
		status := "ok"
		if err != nil {
			status = "error"
		}
		c.Metrics.SinkDispatch(ctx, "takeover", status)
	}
	if errors.Is(err, biz.ErrDenied) || errors.Is(err, biz.ErrCorrupt) || errors.Is(err, biz.ErrNotFound) {
		return mq.Permanent(err)
	}
	return err
}

func (c *Consumer) validate(m *mq.Message, stream string, seq uint64) (biz.Pointer, error) {
	var p biz.Pointer
	frame := nats.Msg{Header: m.Header, Data: m.Data}
	if stream != mq.StreamSink+"_"+c.Group || seq == 0 || seq > math.MaxInt64 || frame.Size() > 4096 || !canonical(m) {
		return p, biz.ErrDenied
	}
	var v eventv1.SinkDelivery
	if m.Unmarshal(&v) != nil || protovalidate.Validate(&v) != nil {
		return p, biz.ErrCorrupt
	}
	r := c.Registry[v.GetTenantId()]
	if r.Group != c.Group || c.Group != v.GetGroup() || r.Revision != v.GetRouteRevision() {
		return p, biz.ErrDenied
	}
	if !matching(m, &v) {
		return p, biz.ErrDenied
	}
	return biz.Pointer{
		Tenant: v.GetTenantId(), Group: v.GetGroup(), Dispatch: v.GetDispatchId(), Action: v.GetActionId(),
		Target: v.GetTargetId(), Route: v.GetRouteRevision(), Revision: v.GetTargetRevision(),
		Replay: int64(m.Replay()), Sequence: int64(seq), Digest: sha256.Sum256(m.Data),
	}, nil
}

func matching(m *mq.Message, v *eventv1.SinkDelivery) bool {
	target, err := idgen.Parse(v.GetTargetId())
	return err == nil && m.Tenant().String() == v.GetTenantId() && m.Subject == mq.SinkSubject(m.Tenant(), target) &&
		m.ID() == v.GetActionId() && m.Type() == mq.CETypeSinkRequested && m.Source() == mq.SourceOf("rule") &&
		m.Header.Get(mq.HeaderTime) == v.GetEventTime().AsTime().UTC().Format(mq.TimeLayout)
}

func canonical(m *mq.Message) bool {
	if m.Header.Get(mq.HeaderSpecVersion) != mq.SpecVersion ||
		m.Header.Get(mq.HeaderContentType) != mq.ContentTypeProto {
		return false
	}
	for _, name := range []string{
		mq.HeaderID, mq.HeaderSource, mq.HeaderTenant, mq.HeaderType, mq.HeaderTime,
		mq.HeaderSpecVersion, mq.HeaderMsgID, mq.HeaderReplay, mq.HeaderContentType,
	} {
		for k, v := range m.Header {
			if strings.EqualFold(k, name) && (k != name || len(v) != 1) {
				return false
			}
		}
		if name != mq.HeaderReplay && m.Header.Get(name) == "" {
			return false
		}
	}
	expected := m.ID()
	if _, ok := m.Header[mq.HeaderReplay]; ok {
		seq := strconv.Itoa(m.Replay())
		if m.Replay() <= 0 || m.Header.Get(mq.HeaderReplay) != seq {
			return false
		}
		expected += "-r" + seq
	}
	return m.Header.Get(mq.HeaderMsgID) == expected
}
