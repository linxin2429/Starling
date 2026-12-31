package dlq

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

// ReplayOptions 从写入侧复用消息校验，在读取和实际发送时分别查询主库激活代。
// AllowLegacy 只用于尚未切换 P3 的本地旧环境；存在激活代时始终按当前代校验。
type ReplayOptions struct {
	Partitions     int
	ScriptPools    []string
	Activation     func(context.Context) (uuid.UUID, time.Time, error)
	ValidateDevice func(*mq.Message, uuid.UUID, time.Time) bool
	// ValidateRecord 校验遥测日志中的一条记录，subject 为死信登记的原始地址。
	ValidateRecord func(partition int, r *eventv1.TelemetryRecord, subject string, epoch uuid.UUID, from time.Time) bool
	// BuildRetry 构造写回原读者的重试消息。
	BuildRetry func(ctx context.Context, epoch uuid.UUID, at telemetry.Record, replay int,
		items []*eventv1.TelemetryRetryItem) (*nats.Msg, error)
	AllowLegacy bool
	Fence       interface {
		CheckEvent(context.Context, uuid.UUID, string, int64, *mq.Message) error
		CheckPosition(ctx context.Context, epoch uuid.UUID, stream string, seq int64) error
		CheckReplay(context.Context, coverage.ReplayOrigin) (coverage.ReplaySlot, error)
		ReserveReplay(context.Context, coverage.ReplaySlot) (uuid.UUID, error)
		WithdrawReplay(context.Context, uuid.UUID) error
	}
}

type proof struct {
	epoch  uuid.UUID
	stream string
	source nats.Header
	slot   coverage.ReplaySlot
	// record 不为空时，重放写入原读者的重试流。
	record *logRecord
}

// 未通过校验的死信仍允许定位、审计和丢弃。暂时无法读主库时不将消息归为永久拒绝。
func (s *stream) inspect(ctx context.Context, m *dlq.Message, err error) (*dlq.Message, error) {
	if err != nil {
		return nil, err
	}
	p, err := s.rules.verify(ctx, m)
	switch {
	case err == nil:
		m.Verified, m.OriginEpoch, m.Direct = true, p.epoch, p.record != nil
	case errors.Is(err, biz.ErrUnavailable):
		m.VerificationErr = err
	case m.CheckReplay() == nil:
		m.InvalidHeaders = true
	}
	m.Replayable = m.CheckReplay() == nil
	m.Private = s.rules.private(ctx, m)
	return m, nil
}

func (o ReplayOptions) private(ctx context.Context, m *dlq.Message) bool {
	mode := m.Consumer.ReplayMode()
	if mode != dlq.ReplayDevice && mode != dlq.ReplayUplink {
		return false
	}
	if !o.AllowLegacy || m.OriginEpoch != uuid.Nil {
		return true
	}
	if m.Verified || o.Activation == nil {
		return false
	}
	// 头部损坏可能在校验代次前就被拒绝，只有已确认未激活时才允许旧版预览。
	epoch, from, err := o.Activation(ctx)
	return err != nil || epoch != uuid.Nil || !from.IsZero()
}

func (s *stream) prepare(ctx context.Context, m *dlq.Message, n int32) (*preparedReplay, error) {
	if err := m.CheckReplay(); err != nil {
		return nil, err
	}
	if !m.Verified || n != m.ReplayCount+1 {
		return nil, biz.ErrDLQMessageNotReplayable
	}
	p, err := s.rules.verify(ctx, m)
	if err != nil {
		return nil, err
	}
	if p.epoch != m.OriginEpoch {
		return nil, biz.ErrDLQMessageNotReplayable
	}
	if p.record != nil {
		return s.rules.prepareRecord(ctx, p, n)
	}
	pub := replayMsg(m, n)
	maps.Copy(pub.Header, p.source)
	if p.stream != "" {
		pub.Header.Set(jetstream.ExpectedStreamHeader, p.stream)
	}
	w, err := replayWitness(p, m, pub)
	if err != nil {
		return nil, err
	}
	return &preparedReplay{Msg: pub, slot: p.slot, witness: w}, nil
}

func (o ReplayOptions) verify(ctx context.Context, m *dlq.Message) (proof, error) {
	// 先查真实消费者及路由。只有通过后才查激活代与解码；此临时副本不进入用例层。
	candidate := *m
	candidate.Verified = true
	if err := candidate.CheckReplay(); err != nil {
		return proof{}, err
	}
	if !uniqueHeaders(m.Headers) {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	switch m.Consumer.ReplayMode() {
	case dlq.ReplayForbidden:
		// 路由检查已拒绝。保留缺省拒绝，不能随新增模式自动获得发布权。
	case dlq.ReplayLegacy:
		return proof{}, nil
	case dlq.ReplayTimer:
		p := proof{stream: m.Consumer.OriginStream(0)}
		if !original(m, p.stream) || !timer(m) {
			return proof{}, biz.ErrDLQMessageNotReplayable
		}
		return p, nil
	case dlq.ReplayDevice, dlq.ReplayUplink:
		return o.dataPlane(ctx, m)
	}
	return proof{}, biz.ErrDLQMessageNotReplayable
}

// 原位置只能由平台实际隔离的消息确定。SCRIPT_RETRY 已存在的五个引用头继续由 processor
// 对照已选计划复验；data-api 无权读取计划正文，更不能替处理者重新生成转存决定。
func (o ReplayOptions) dataPlane(ctx context.Context, m *dlq.Message) (proof, error) {
	var epoch uuid.UUID
	var from time.Time
	if o.Activation != nil {
		var err error
		epoch, from, err = o.Activation(ctx)
		if err != nil {
			return proof{}, biz.ErrUnavailable.WithCause(err)
		}
	}
	if epoch == uuid.Nil && from.IsZero() && o.AllowLegacy &&
		!m.Consumer.Restricted() && !ingest.HasSourceHeaders(m.Headers) {
		if m.Archive() {
			return proof{}, biz.ErrDLQMessageNotReplayable
		}
		return proof{}, nil
	}
	if epoch == uuid.Nil || from.IsZero() || m.CreateTime.Before(from) || o.Partitions < 1 {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	if m.Consumer.ReplayMode() == dlq.ReplayUplink {
		return o.uplink(ctx, m, epoch, from)
	}
	return o.device(ctx, m, epoch, from)
}

// NATS 头区分大小写。即使重复值相同，也不能让服务与存档核实不同的身份。
func uniqueHeaders(h nats.Header) bool {
	for k, v := range h {
		if !validHeader(k, v) {
			return false
		}
		switch k {
		case mq.HeaderID, mq.HeaderType, mq.HeaderSource, mq.HeaderTime, mq.HeaderSpecVersion,
			mq.HeaderTenant, mq.HeaderContentType, mq.HeaderMsgID, mq.HeaderReplay,
			mq.HeaderDLQConsumer, mq.HeaderDLQSubject, mq.HeaderDLQStream, mq.HeaderDLQSequence,
			mq.HeaderDLQTime, mq.HeaderDLQReason, mq.HeaderDLQDelivered, mq.HeaderDLQIndex,
			telemetry.HeaderRecord, jetstream.ExpectedStreamHeader:
			if len(v) != 1 {
				return false
			}
		default:
			lower := strings.ToLower(k)
			if strings.HasPrefix(lower, "ce-") || strings.HasPrefix(lower, "iot-dlq-") ||
				strings.EqualFold(k, mq.HeaderReplay) || strings.EqualFold(k, mq.HeaderMsgID) ||
				strings.EqualFold(k, jetstream.ExpectedStreamHeader) || strings.EqualFold(k, telemetry.HeaderRecord) {
				return false
			}
		}
	}
	return true
}

func validHeader(key string, values []string) bool {
	if key == "" || len(values) == 0 {
		return false
	}
	for _, r := range key {
		if r < 33 || r > 126 || r == ':' {
			return false
		}
	}
	for _, v := range values {
		if strings.ContainsAny(v, "\r\n\x00") {
			return false
		}
	}
	return true
}

func canonicalTime(s string) bool {
	t, err := time.Parse(mq.TimeLayout, s)
	return err == nil && !t.IsZero() && t.UTC().Format(mq.TimeLayout) == s
}

func canonicalID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id.String() == s && id.Version() == 7 && id.Variant() == uuid.RFC4122
}

func original(m *dlq.Message, stream string) bool {
	h := nats.Header(m.Headers)
	_, durable := m.Consumer.Parts()
	seq := h.Get(mq.HeaderDLQSequence)
	n, err := strconv.ParseInt(seq, 10, 64)
	if err != nil || n < 1 || strconv.FormatInt(n, 10) != seq || m.DeliveryCount <= 0 || m.Sequence == 0 ||
		!canonicalID(m.Tenant) || !canonicalTime(h.Get(mq.HeaderTime)) || !canonicalTime(h.Get(mq.HeaderDLQTime)) {
		return false
	}
	if expected := h.Get(jetstream.ExpectedStreamHeader); expected != "" && expected != mq.StreamDLQ {
		return false
	}
	replay := ""
	if m.ReplayCount > 0 {
		replay = strconv.Itoa(int(m.ReplayCount))
	}
	id, ok := isolationID(h, stream, seq, durable, replay)
	if !ok {
		return false
	}
	expected := map[string]string{
		mq.HeaderSpecVersion: mq.SpecVersion, mq.HeaderContentType: mq.ContentTypeProto,
		mq.HeaderID: m.MID, mq.HeaderType: m.EventType, mq.HeaderTenant: m.Tenant,
		mq.HeaderReplay: replay, mq.HeaderDLQDelivered: strconv.FormatInt(m.DeliveryCount, 10),
		mq.HeaderDLQSubject: m.Subject, mq.HeaderDLQConsumer: durable, mq.HeaderDLQStream: stream,
		mq.HeaderMsgID: id,
	}
	for k, value := range expected {
		if h.Get(k) != value {
			return false
		}
	}
	return m.Origin == stream+"/"+seq
}

// isolationID 还原死信编号。遥测日志一帧可以有多条死信，编号另含下标与重放次数。
func isolationID(h nats.Header, stream, seq, durable, replay string) (string, bool) {
	index, present := h[mq.HeaderDLQIndex]
	if _, _, log := mq.ParseTelemetryStream(stream); !log {
		return "dlq-" + stream + "-" + seq + "-" + durable, !present
	}
	if !present {
		return "", false
	}
	if n, err := strconv.ParseUint(index[0], 10, 31); err != nil || strconv.FormatUint(n, 10) != index[0] {
		return "", false
	}
	id := "dlq-" + stream + "-" + seq + "-" + index[0] + "-" + durable
	if replay != "" {
		id += "-r" + replay
	}
	return id, true
}

func timer(m *dlq.Message) bool {
	h := nats.Header(m.Headers)
	if m.EventType != mq.CETypeTimerFired || h.Get(mq.HeaderSource) != mq.SourceOf("scheduler") ||
		ingest.HasSourceHeaders(h) {
		return false
	}
	t := new(eventv1.TimerFired)
	if proto.Unmarshal(m.Body, t) != nil || protovalidate.Validate(t) != nil || m.MID != t.GetFireId() ||
		m.Tenant != t.GetTenantId() || m.Subject != mq.TimerSubject(t.GetOwner(), t.GetKind()) ||
		!canonicalID(t.GetKey()) || t.GetVersion() <= 0 || t.GetScheduleTime().CheckValid() != nil ||
		t.GetFireTime().CheckValid() != nil || t.GetFireTime().AsTime().Format(mq.TimeLayout) != h.Get(mq.HeaderTime) {
		return false
	}
	return validOccurrence(t)
}

func validOccurrence(t *eventv1.TimerFired) bool {
	// scheduler 将一次性到期和登记时刻固化到 UTC 微秒。风暴桶只有首次登记这一代。
	if t.GetScheduleTime().GetNanos()%1000 != 0 || t.GetFireTime().GetNanos()%1000 != 0 ||
		(t.GetKind() == "storm" && t.GetVersion() != 1) {
		return false
	}
	if t.GetKind() == "cron" {
		return t.GetCronRevision() > 0 && t.GetOccurrenceId() == t.GetFireId() &&
			t.GetOccurrenceSeq() == t.GetVersion() &&
			t.GetFireTime().GetNanos() == 0 && t.GetFireTime().GetSeconds()%60 == 0
	}
	return t.GetCronRevision() == 0 && t.GetOccurrenceId() == "" && t.GetOccurrenceSeq() == 0
}

func (o ReplayOptions) device(ctx context.Context, m *dlq.Message, epoch uuid.UUID, from time.Time) (proof, error) {
	addr, ok := mq.ParseEventSubject(m.Subject)
	if !ok || addr.Partition >= o.Partitions || addr.TenantID.String() != m.Tenant ||
		ingest.HasSourceHeaders(m.Headers) {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	if _, _, log := mq.ParseTelemetryStream(nats.Header(m.Headers).Get(mq.HeaderDLQStream)); log {
		return o.logged(ctx, m, epoch, from, addr.Partition)
	}
	p := proof{epoch: epoch, stream: m.Consumer.OriginStream(addr.Partition)}
	if !original(m, p.stream) {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	// 死信使用隔离去重键；原信封的传输键只在校验副本中重建，不写回原头或正文。
	h := nats.Header(maps.Clone(m.Headers))
	id := m.MID
	if m.ReplayCount > 0 {
		id += "-r" + h.Get(mq.HeaderReplay)
	}
	h.Set(mq.HeaderMsgID, id)
	raw := &mq.Message{Subject: m.Subject, Header: h, Data: m.Body}
	if o.Fence != nil && o.ValidateDevice != nil && o.ValidateDevice(raw, epoch, from) {
		seq, _ := strconv.ParseInt(h.Get(mq.HeaderDLQSequence), 10, 64)
		return p, o.Fence.CheckEvent(ctx, epoch, p.stream, seq, raw)
	}
	return proof{}, biz.ErrDLQMessageNotReplayable
}

func (o ReplayOptions) uplink(ctx context.Context, m *dlq.Message, epoch uuid.UUID, from time.Time) (proof, error) {
	h := nats.Header(m.Headers)
	e := new(eventv1.UplinkEnvelope)
	if m.EventType != mq.CETypeUplinkReceived ||
		proto.Unmarshal(m.Body, e) != nil || protovalidate.Validate(e) != nil ||
		m.Tenant != e.GetTenantId() || m.MID != e.GetMid() ||
		!canonicalID(e.GetDeviceId()) || !canonicalID(e.GetProductId()) ||
		e.GetReceiveTime().CheckValid() != nil || e.GetReceiveTime().AsTime().Before(from) ||
		h.Get(mq.HeaderTime) != e.GetReceiveTime().AsTime().Format(mq.TimeLayout) {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	device, _ := uuid.Parse(e.GetDeviceId())
	partition := mq.Partition(device, o.Partitions)
	p := proof{epoch: epoch, stream: m.Consumer.OriginStream(partition)}
	if !original(m, p.stream) || !o.uplinkSource(m, e, partition, p.stream) {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	if q, ok, err := o.isolated(ctx, p, m, partition); ok {
		return q, err
	}
	return o.protect(ctx, p, m, partition, e.GetKind() == eventv1.UplinkKind_UPLINK_KIND_PUBLISH)
}

func (p proof) coordinates(m *dlq.Message, partition int) (proof, error) {
	h := nats.Header(m.Headers)
	epoch := p.epoch
	if p.stream == mq.StreamScriptRetry {
		ref, err := ingest.ParseRetrySource(h)
		if err != nil || ref.Epoch != epoch.String() || ref.Partition != partition {
			return proof{}, biz.ErrDLQMessageNotReplayable
		}
		return p, nil
	}
	seq, _ := strconv.ParseInt(h.Get(mq.HeaderDLQSequence), 10, 64)
	if m.ReplayCount > 0 {
		ref, err := ingest.ParseReplaySource(h)
		if err != nil || ref.Epoch != epoch.String() || ref.Partition != partition || ref.Sequence >= seq {
			return proof{}, biz.ErrDLQMessageNotReplayable
		}
		return p, nil
	}
	if ingest.HasSourceHeaders(h) {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	ref := ingest.RetrySource{Epoch: epoch.String(), Partition: partition, Sequence: seq}
	var err error
	p.source, err = ref.ReplayHeader()
	if err != nil {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	return p, nil
}

func (o ReplayOptions) uplinkSource(m *dlq.Message, e *eventv1.UplinkEnvelope, partition int, stream string) bool {
	if !validSession(e) {
		return false
	}
	_, _, log := mq.ParseTelemetryStream(stream)
	if log && (e.GetSimulated() || e.GetKind() != eventv1.UplinkKind_UPLINK_KIND_PUBLISH) {
		return false
	}
	source := mq.SourceOf("connector")
	target := mq.UplinkSubject(partition)
	if e.GetSimulated() {
		if e.GetNode() != "" || e.GetConnectionId() != "" || e.GetEpoch() != 0 {
			return false
		}
		source = mq.SourceOf("device")
		target = mq.UplinkSimSubject(partition)
	}
	if (e.GetSimulated() || stream == mq.StreamScriptRetry) && e.GetKind() != eventv1.UplinkKind_UPLINK_KIND_PUBLISH {
		return false
	}
	if stream == mq.StreamScriptRetry {
		_, durable := m.Consumer.Parts()
		pool := strings.TrimPrefix(durable, "processor-script-")
		if !slices.Contains(o.ScriptPools, pool) {
			return false
		}
		target = mq.ScriptRetrySubject(pool, e.GetSimulated())
	}
	return m.Subject == target && nats.Header(m.Headers).Get(mq.HeaderSource) == source
}

func validSession(e *eventv1.UplinkEnvelope) bool {
	switch e.GetKind() {
	case eventv1.UplinkKind_UPLINK_KIND_CONNECT, eventv1.UplinkKind_UPLINK_KIND_DISCONNECT,
		eventv1.UplinkKind_UPLINK_KIND_SUB_LOGIN, eventv1.UplinkKind_UPLINK_KIND_SUB_LOGOUT:
		return e.GetEpoch() > 0
	default:
		return true
	}
}

func (o ReplayOptions) protect(ctx context.Context, p proof, m *dlq.Message, partition int, plan bool) (proof, error) {
	if o.Fence == nil {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	verified, err := p.coordinates(m, partition)
	if err != nil {
		return proof{}, err
	}
	h := nats.Header(m.Headers)
	isolated, _ := strconv.ParseInt(h.Get(mq.HeaderDLQSequence), 10, 64)
	seq := isolated
	if p.stream == mq.StreamScriptRetry || m.ReplayCount > 0 {
		seq, _ = strconv.ParseInt(h.Get(ingest.HeaderSourceSequence), 10, 64)
	}
	origin := coverage.ReplayOrigin{
		Epoch: p.epoch, Partition: partition, Sequence: seq, Isolated: isolated, Stream: p.stream, RequirePlan: plan,
	}
	verified.slot, err = o.Fence.CheckReplay(ctx, origin)
	if err == nil && (verified.slot.Origin != origin || verified.slot.Target <= isolated) {
		return proof{}, biz.ErrDLQMessageNotReplayable
	}
	return verified, err
}
