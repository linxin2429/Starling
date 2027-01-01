package dlq

import (
	"context"
	"errors"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// Metadata 是死信列表与审计所需的字段，不包含正文。
type Metadata struct {
	Sequence                                        uint64
	Consumer                                        Consumer
	MID, EventType, Tenant, Subject, Origin, Reason string
	DeliveryCount                                   int64
	CreateTime, EventTime                           time.Time
	ReplayCount                                     int32
	Size                                            int32
	Replayable                                      bool
}

// Name 为死信资源名。
func (m Metadata) Name() string {
	return "dlqMessages/" + strconv.FormatUint(m.Sequence, 10)
}

// Message 持有未经改写的原始头与正文。发布、查看都不更改 DLQ 中的消息。
type Message struct {
	Metadata
	Headers        map[string][]string
	Body           []byte
	InvalidHeaders bool
	// Private 标记已激活或无法核实代次的设备消息，只返回白名单摘要。
	Private bool
	// Verified 标记传输适配器已核对本次读取的来源、格式及原始消息，不从 RPC 接收。
	Verified bool
	// OriginEpoch 在发布前与主库再次比较，避免审批和发送之间发生代际切换。
	OriginEpoch uuid.UUID
	// VerificationErr 保留临时故障，列表仍可查看，后台批次不把故障计为永久拒绝。
	VerificationErr error
	// Direct 表示重放只交给原消费者，不发布到原 subject，其他消费者不会收到。
	Direct bool
}

var (
	eventPattern   = regexp.MustCompile(`^iot(\.[a-z0-9_]+){3,}\.v[1-9]\d*$`)
	sourcePattern  = regexp.MustCompile(`^/iot/[a-z][a-z0-9_-]{0,31}$`)
	subjectPattern = regexp.MustCompile(`^[a-z0-9_-]+(\.[a-z0-9_-]+)*$`)
)

// CheckReplay 在每一次发布前重新核对原始消息。一次重放的次数必须能用 int32 表示。
func (m *Message) CheckReplay() error {
	if m.VerificationErr != nil {
		return m.VerificationErr
	}
	r := m.Consumer.registered()
	if len(r.filters) == 0 {
		return denied("consumer_unregistered")
	}
	if m.InvalidHeaders || m.ReplayCount < 0 || m.ReplayCount == math.MaxInt32 ||
		!subjectPattern.MatchString(m.Subject) {
		return denied("headers_invalid")
	}
	if r.mode == ReplayForbidden || !allowed(m.Subject) || strings.HasSuffix(m.Subject, ".orphan_check") {
		return denied("subject_denied")
	}
	if !matches(m.Subject, r.filters...) {
		return denied("subject_mismatch")
	}
	if !m.allowedInput(r.mode) {
		return denied("input_not_verified")
	}
	return nil
}

// Archive 识别不参与来源证明的设备归档。重放仍须按原始流和完整的消息校验。
func (m *Message) Archive() bool {
	return m.Consumer == "data.data-writer-tdengine" &&
		matches(m.Subject, "iot.evt.*.log.>", "iot.evt.*.job.>", "iot.evt.*.ota.>")
}

func (m *Message) allowedInput(mode ReplayMode) bool {
	switch {
	case m.Consumer == "data.data-writer-tdengine":
		return matches(m.Subject, "iot.evt.*.prop.>", "iot.evt.*.event.>", "iot.evt.*.status.>") ||
			m.Verified && m.Archive()
	case m.Consumer == "rule.rule-eval":
		return m.Verified && matches(m.Subject, "iot.evt.*.prop.>", "iot.evt.*.event.>", "iot.evt.*.status.>",
			"iot.evt.*.reply.>", "iot.evt.*.delivery.>", "iot.evt.*.raw.>", "iot.evt.*.cmd.>")
	case m.Consumer == "device.device-request", m.Consumer == "device.device-shadow":
		return m.Verified
	case mode == ReplayTimer:
		return m.Verified && matches(m.Subject, "timer.rule.wait", "timer.rule.delay", "timer.rule.cron",
			"timer.alarm.escalation", "timer.alarm.storm", "timer.data.cron")
	default:
		return true
	}
}

// ValidHeaders 检查 MQ-26 的标识字段以及来源 durable。仅接受标准格式的 UUIDv7。
func ValidHeaders(mid, eventType, source string, consumer Consumer, durable string) bool {
	id, err := uuid.Parse(mid)
	_, registered := consumer.Parts()
	return err == nil && id.Version() == 7 && id.Variant() == uuid.RFC4122 && id.String() == mid &&
		eventPattern.MatchString(eventType) && sourcePattern.MatchString(source) && durable == registered
}

// Stats 是同一时刻的 DLQ 流尾与各来源的计数。
type Stats struct {
	LastSequence uint64
	Counts       map[Consumer]int64
}

// Stream 提供死信流访问。找不到一条消息时返回 ErrDLQMessageNotFound。
type Stream interface {
	Stats(ctx context.Context, c Consumer) (Stats, error)
	Get(ctx context.Context, seq uint64) (*Message, error)
	Next(ctx context.Context, c Consumer, from uint64) (*Message, error)
	Publish(ctx context.Context, m *Message, n int32) (duplicate bool, err error)
	Delete(ctx context.Context, seq uint64) error
}

// Audit 是单条死信的操作记录。失败时只带错误原因码，避免泄漏底层错误。
type Audit struct {
	Message                            Metadata
	Creator                            *principal.Principal
	Action, DiscardReason, ErrorReason string
	ReplayCount                        int32
}

// Auditor 提交独立的审计事务，只有提交后才能执行查看、重放和丢弃。
type Auditor interface {
	Record(ctx context.Context, record Audit) error
}

// Metrics 实现按操作与消费者的低基数计数。
type Metrics interface {
	Operation(ctx context.Context, operation, result string)
	Published(ctx context.Context, consumer string)
}

// Usecase 对单条操作与批量重放复用同样的校验和发布规则。
type Usecase struct {
	platform string
	stream   Stream
	audit    Auditor
	metrics  Metrics
	tasks    Tasks
	stepSize int
}

// New 构造死信用例，platform 为平台租户的固定 ID。
func New(platform string, stream Stream, audit Auditor, metrics Metrics, tasks Tasks, stepSize int) *Usecase {
	return &Usecase{
		platform: platform, stream: stream, audit: audit, metrics: metrics, tasks: tasks, stepSize: stepSize,
	}
}

// Operator 只放行平台租户的用户，不允许带代租户身份。方法权限码另由 gRPC 鉴权器负责。
func (u *Usecase) Operator(ctx context.Context) (*principal.Principal, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeUser || p.ID == "" || p.TenantID != u.platform || p.HomeTenantID != "" {
		return nil, biz.ErrPermissionDenied
	}
	return p, nil
}

// Summary 是单个来源的死信数。
type Summary struct {
	Consumer Consumer
	Count    int64
}

// Consumers 按消费者名升序返回所有非空的来源。
func (u *Usecase) Consumers(ctx context.Context) ([]Summary, error) {
	if _, err := u.Operator(ctx); err != nil {
		return nil, err
	}
	stats, err := u.stream.Stats(ctx, "")
	if err != nil {
		return nil, unavailable(err)
	}
	rows := make([]Summary, 0, len(stats.Counts))
	for _, c := range slices.Sorted(maps.Keys(stats.Counts)) {
		if stats.Counts[c] > 0 {
			rows = append(rows, Summary{c, stats.Counts[c]})
		}
	}
	return rows, nil
}

// Messages 读取 after 之后的至多 limit 条元数据，下一页的游标是本页最后一条的序号。
func (u *Usecase) Messages(ctx context.Context, c Consumer, after uint64, limit int32) ([]Metadata, bool, error) {
	if _, err := u.Operator(ctx); err != nil {
		return nil, false, err
	}
	if limit <= 0 || limit > 50 {
		return nil, false, errorx.InvalidField("page_size", "每页读取 1～50 条死信")
	}
	rows := make([]Metadata, 0, limit)
	for after < math.MaxUint64 {
		m, err := u.stream.Next(ctx, c, after+1)
		if errors.Is(err, biz.ErrDLQMessageNotFound) {
			break
		}
		if err != nil {
			return nil, false, unavailable(err)
		}
		if len(rows) == int(limit) {
			return rows, true, nil
		}
		rows = append(rows, m.Metadata)
		after = m.Sequence
	}
	return rows, false, nil
}

// View 在审计提交之后返回正文。
func (u *Usecase) View(ctx context.Context, seq uint64) (msg *Message, err error) {
	defer func() { u.observe(ctx, "view", false, err) }()
	m, err := u.get(ctx, seq)
	if err != nil {
		return nil, err
	}
	if err = u.audit.Record(ctx, Audit{Message: m.Metadata, Action: "viewed"}); err != nil {
		return nil, unavailable(err)
	}
	return m, nil
}

// Replay 先审计，再等待发布确认，最后删除；确认后删除失败由指标提示，重试同一条仍安全。
func (u *Usecase) Replay(ctx context.Context, seq uint64) (n int32, duplicate bool, err error) {
	defer func() { u.observe(ctx, "replay", duplicate, err) }()
	m, err := u.get(ctx, seq)
	if err != nil {
		return 0, false, err
	}
	if err := m.CheckReplay(); err != nil {
		return 0, false, u.failed(ctx, Audit{Message: m.Metadata}, "replay_failed", err)
	}
	n = m.ReplayCount + 1
	record := Audit{Message: m.Metadata, Action: "replay_requested", ReplayCount: n}
	if err = u.audit.Record(ctx, record); err != nil {
		return 0, false, unavailable(err)
	}
	duplicate, err = u.publish(ctx, m, n)
	if err != nil {
		return 0, false, u.failed(ctx, record, "replay_failed", err)
	}
	if deleteErr := u.stream.Delete(ctx, seq); deleteErr != nil && !errors.Is(deleteErr, biz.ErrDLQMessageNotFound) {
		u.metrics.Operation(ctx, "delete", "failed")
	}
	return n, duplicate, nil
}

// Discard 在审计丢弃理由之后永久删除单条死信。
func (u *Usecase) Discard(ctx context.Context, seq uint64, reason string) (err error) {
	defer func() { u.observe(ctx, "discard", false, err) }()
	if strings.TrimSpace(reason) == "" || !utf8.ValidString(reason) || utf8.RuneCountInString(reason) > 256 {
		return errorx.InvalidField("reason", "请填写 1～256 个字符的丢弃理由")
	}
	m, err := u.get(ctx, seq)
	if err != nil {
		return err
	}
	record := Audit{Message: m.Metadata, Action: "discard_requested", DiscardReason: reason}
	if err = u.audit.Record(ctx, record); err != nil {
		return unavailable(err)
	}
	if err = u.stream.Delete(ctx, seq); err != nil {
		return u.failed(ctx, record, "discard_failed", err)
	}
	return nil
}

func (u *Usecase) get(ctx context.Context, seq uint64) (*Message, error) {
	if _, err := u.Operator(ctx); err != nil {
		return nil, err
	}
	m, err := u.stream.Get(ctx, seq)
	if errors.Is(err, biz.ErrDLQMessageNotFound) {
		return nil, biz.ErrDLQMessageNotFound.WithMetadata("dlq_message", Metadata{Sequence: seq}.Name())
	}
	if err != nil {
		return nil, unavailable(err)
	}
	return m, nil
}

func (u *Usecase) publish(ctx context.Context, m *Message, n int32) (bool, error) {
	recipients := Recipients(m.Subject)
	if m.Direct {
		_, durable := m.Consumer.Parts()
		recipients = []string{durable}
	}
	for _, recipient := range recipients {
		u.metrics.Published(ctx, recipient)
	}
	return u.stream.Publish(ctx, m, n)
}

func (u *Usecase) failed(ctx context.Context, record Audit, action string, cause error) error {
	record.Action = action
	record.ErrorReason = errorx.ReasonUnavailable
	switch {
	case errors.Is(cause, context.DeadlineExceeded), errors.Is(cause, context.Canceled),
		errors.Is(cause, biz.ErrTimeout):
		record.ErrorReason = errorx.ReasonTimeout
	case errors.Is(cause, biz.ErrDLQMessageNotFound):
		record.ErrorReason = biz.ErrDLQMessageNotFound.Reason()
	case errors.Is(cause, biz.ErrDLQMessageNotReplayable):
		record.ErrorReason = biz.ErrDLQMessageNotReplayable.Reason()
	}
	// 调用者可能已超时或断线。保留审计主体与追踪信息，给失败记录独立的提交期限。
	auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := u.audit.Record(auditCtx, record); err != nil {
		return biz.ErrUnavailable.WithCause(errors.Join(cause, err))
	}
	if errors.Is(cause, biz.ErrDLQMessageNotFound) {
		return biz.ErrDLQMessageNotFound.WithMetadata("dlq_message", record.Message.Name())
	}
	if errors.Is(cause, biz.ErrDLQMessageNotReplayable) {
		return cause
	}
	return unavailable(cause)
}

func unavailable(err error) error {
	if errors.Is(err, biz.ErrDLQMessageNotFound) {
		return biz.ErrDLQMessageNotFound
	}
	return biz.ErrUnavailable.WithCause(err)
}

func (u *Usecase) observe(ctx context.Context, op string, duplicate bool, err error) {
	result := "succeeded"
	if err != nil {
		result = "failed"
	} else if duplicate {
		result = "duplicate"
	}
	u.metrics.Operation(ctx, op, result)
}
