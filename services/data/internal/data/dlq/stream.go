// Package dlq 提供死信流、审计、任务持久化与执行者的适配器。
package dlq

import (
	"context"
	"errors"
	"maps"
	"math"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

type stream struct {
	conn *mq.Conn
	pub  *mq.Publisher
}

// NewStream 只允许按死信流序号访问和按原 subject 重放。
func NewStream(conn *mq.Conn, pub *mq.Publisher) dlq.Stream {
	return &stream{conn: conn, pub: pub}
}

func filter(c dlq.Consumer) string {
	if c == "" {
		return "dlq.>"
	}
	return mq.DLQSubject(c.Parts())
}

func (s *stream) Stats(ctx context.Context, c dlq.Consumer) (dlq.Stats, error) {
	stats, err := s.conn.DLQStats(ctx, filter(c))
	if err != nil {
		return dlq.Stats{}, err
	}
	out := dlq.Stats{LastSequence: stats.LastSeq, Counts: make(map[dlq.Consumer]int64, len(stats.Subjects))}
	for subject, n := range stats.Subjects {
		consumer, ok := parseSubject(subject)
		if ok && n <= math.MaxInt64 {
			out.Counts[consumer] = int64(n)
		}
	}
	return out, nil
}

func parseSubject(subject string) (dlq.Consumer, bool) {
	value, ok := strings.CutPrefix(subject, "dlq.")
	if !ok {
		return "", false
	}
	return dlq.ParseConsumer("dlqConsumers/" + value)
}

func (s *stream) Get(ctx context.Context, seq uint64) (*dlq.Message, error) {
	return read(s.conn.DLQGet(ctx, seq))
}

func (s *stream) Next(ctx context.Context, c dlq.Consumer, from uint64) (*dlq.Message, error) {
	return read(s.conn.DLQNext(ctx, from, filter(c)))
}

func (s *stream) Delete(ctx context.Context, seq uint64) error {
	err := s.conn.DLQDelete(ctx, seq)
	if errors.Is(err, mq.ErrDLQMessageNotFound) {
		return biz.ErrDLQMessageNotFound
	}
	return err
}

func read(m *mq.DLQMessage, err error) (*dlq.Message, error) {
	if errors.Is(err, mq.ErrDLQMessageNotFound) {
		return nil, biz.ErrDLQMessageNotFound
	}
	if err != nil {
		return nil, err
	}
	consumer, _ := parseSubject(m.Subject)
	h := m.Header
	msg := &dlq.Message{
		Metadata: dlq.Metadata{
			Sequence: m.Sequence, Consumer: consumer, CreateTime: m.Time,
			MID: field(m.ID()), EventType: field(m.Type()), EventTime: m.Message.Time(),
			Subject: field(h.Get(mq.HeaderDLQSubject)), Reason: field(h.Get(mq.HeaderDLQReason)),
			Size: int32(min(len(m.Data), math.MaxInt32)),
		},
		Headers: h, Body: m.Data,
	}
	rawTenant := h.Get(mq.HeaderTenant)
	if tenant, err := uuid.Parse(rawTenant); err == nil && tenant != uuid.Nil &&
		tenant.String() == rawTenant && len(h[mq.HeaderTenant]) == 1 {
		msg.Tenant = tenant.String()
	} else if _, present := h[mq.HeaderTenant]; present {
		// 平台事件可以不带租户头。非法或重复的租户头仍可供审计，禁止按平台事件重放。
		msg.InvalidHeaders = true
	}
	if stream, seq := h.Get(mq.HeaderDLQStream), h.Get(mq.HeaderDLQSequence); stream != "" && seq != "" {
		msg.Origin = field(stream + "/" + seq)
	}
	if count, err := strconv.ParseInt(h.Get(mq.HeaderDLQDelivered), 10, 64); err == nil && count > 0 {
		msg.DeliveryCount = count
	}
	parseHeaders(msg, h)
	msg.Replayable = msg.CheckReplay() == nil
	return msg, nil
}

func parseHeaders(msg *dlq.Message, h nats.Header) {
	// 用于匹配来源和发布的字段必须为单值，拒绝重复头导致审计值和消费者读取的值不一致。
	for _, k := range []string{mq.HeaderID, mq.HeaderType, mq.HeaderSource, mq.HeaderDLQSubject, mq.HeaderDLQConsumer} {
		if len(h[k]) != 1 || field(h.Get(k)) != h.Get(k) {
			msg.InvalidHeaders = true
		}
	}
	if !dlq.ValidHeaders(msg.MID, msg.EventType, h.Get(mq.HeaderSource), msg.Consumer, h.Get(mq.HeaderDLQConsumer)) {
		msg.InvalidHeaders = true
	}
	if values, present := h[mq.HeaderReplay]; present {
		n, parseErr := strconv.ParseUint(h.Get(mq.HeaderReplay), 10, 31)
		if parseErr != nil || len(values) != 1 {
			msg.InvalidHeaders = true
		} else {
			msg.ReplayCount = int32(n)
		}
	}
}

// 不可重放的损坏消息仍可列出和丢弃。限制每个展示字段，防止恶意头使整页无法编码。
func field(raw string) string {
	return strings.ToValidUTF8(raw[:min(len(raw), 1024)], "�")
}

// replayMsg 保留原始正文和事件身份，去除死信头和 JetStream 发布控制头。
func replayMsg(m *dlq.Message, n int32) *nats.Msg {
	h := nats.Header(maps.Clone(m.Headers))
	for k := range h {
		if strings.HasPrefix(k, "Iot-Dlq-") || strings.HasPrefix(k, "Nats-") {
			delete(h, k)
		}
	}
	count := strconv.FormatInt(int64(n), 10)
	h.Set(mq.HeaderReplay, count)
	h.Set(mq.HeaderMsgID, m.MID+"-r"+count)
	if h.Get(mq.HeaderSpecVersion) == "" {
		h.Set(mq.HeaderSpecVersion, mq.SpecVersion)
	}
	if h.Get(mq.HeaderTime) == "" {
		h.Set(mq.HeaderTime, m.CreateTime.UTC().Format(mq.TimeLayout))
	}
	if h.Get(mq.HeaderContentType) == "" {
		h.Set(mq.HeaderContentType, mq.ContentTypeProto)
	}
	return &nats.Msg{Subject: m.Subject, Header: h, Data: m.Body}
}

func (s *stream) Publish(ctx context.Context, m *dlq.Message, n int32) (bool, error) {
	ack, err := s.pub.PublishMsg(ctx, replayMsg(m, n))
	if errors.Is(err, nats.ErrTimeout) {
		return false, biz.ErrTimeout.WithCause(err)
	}
	return ack.Duplicate, err
}
