// Package biz 实现设备指令、离线队列、投递回执与定时器的领域规则。
// 指令行是状态的唯一裁决者，所有状态变化都通过同一租户事务提交。
package biz

import (
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Kind 表示设备下行报文类型。
type Kind string

// 指令类型与数据库的文本值一致。
const (
	Set    Kind = "property_set"
	Fetch  Kind = "property_get"
	Invoke Kind = "service_invoke"
	Raw    Kind = "raw"
	Custom Kind = "custom"
)

// Mode 表示是否在请求内等待设备应答。
type Mode string

// 调用模式。
const (
	Sync  Mode = "sync"
	Async Mode = "async"
)

// State 是指令状态。终态之后只允许补记尚未记录的回执。
type State string

// 指令的九种状态。
const (
	Created   State = "created"
	Queued    State = "queued"
	Sent      State = "sent"
	Delivered State = "delivered"
	Succeeded State = "succeeded"
	Failed    State = "failed"
	Timeout   State = "timeout"
	Expired   State = "expired"
	Canceled  State = "canceled"
)

// Final 报告状态是否不可逆。
func (s State) Final() bool {
	switch s {
	case Succeeded, Failed, Timeout, Expired, Canceled:
		return true
	default:
		return false
	}
}

// Ref 是指令定位条件。设备事件必须同时指定设备 ID。
type Ref struct {
	TenantID, ID, DeviceID uuid.UUID
}

// Command 是一条指令的快照。时间零值表示相应事件尚未发生。
// Payload、PropertyIDs 在创建后只读，终态释放 Payload。
type Command struct {
	TraceParent string
	Ref
	ProductID                  uuid.UUID
	ProductKey, DeviceName     string
	Type                       Kind
	Mode                       Mode
	State                      State
	Revision, TerminalRevision int64
	Rule                       *RuleAction
	Method, Topic              string
	QoS                        int32
	NumericID                  int64
	ParamsJSON                 string
	PropertyIDs                []string
	Payload                    []byte

	ReplyCode                                  int32
	ReplyMessage, OutputJSON, ErrorReason      string
	Attempts, RetryStep                        int64
	Creator                                    string
	CreatedAt, UpdatedAt, Deadline             time.Time
	DispatchUntil, UnconfirmedAt               time.Time
	SentAt, DeliveredAt, RepliedAt, FinishedAt time.Time
}

// Name 返回北向资源名。
func (c *Command) Name() string { return "commands/" + c.ID.String() }

// MessageID 返回不可变的设备报文 ID。自定义报文由业务方提供去重标识。
func (c *Command) MessageID() string {
	switch {
	case c.Type == Custom:
		return ""
	case c.NumericID != 0:
		return strconv.FormatInt(c.NumericID, 10)
	default:
		return c.ID.String()
	}
}

// ExpireTime 返回异步指令过期时间。同步调用没有此字段。
func (c *Command) ExpireTime() time.Time {
	if c.Mode == Async {
		return c.Deadline
	}
	return time.Time{}
}

func (c *Command) dispatchable() bool { return c.State == Created || c.State == Queued }

// mayRepeat 报告写出结果未知后能否再次下发。服务调用（含透传产品）可能有不可重复的副作用。
func (c *Command) mayRepeat() bool { return !strings.HasPrefix(c.Method, serviceMethod) }

// awaiting 报告指令可能已经写出且不能再次下发，只等待回证或期满终结（ADR-0085）。
func (c *Command) awaiting() bool { return !c.UnconfirmedAt.IsZero() && !c.mayRepeat() }

// settleAt 是写出结果未知的指令仍无回证时的终结时刻。
func (c *Command) settleAt() time.Time { return c.UnconfirmedAt.Add(dedup) }

// unsettled 报告指令已到 settleAt，只差终结。
func (c *Command) unsettled(now time.Time) bool {
	return !c.UnconfirmedAt.IsZero() && !now.Before(c.settleAt())
}

// Change 在仓储持有的行锁内执行。可能跨过多个状态，Events 保留每个版本的不可变快照。
// 仅更新租约或计数时不发事件。仓储在相同事务中写入意图与审计，提交后才推送事件。
type Change struct {
	Command
	Dirty          bool
	Events         []Command
	Intents        []Intent
	RequestFailure string
	AuditCancel    bool
}

func (m *Change) emit(now time.Time) {
	m.Dirty = true
	m.Revision++
	m.UpdatedAt = now
	m.Events = append(m.Events, m.Command)
}

func (m *Change) finish(state State, reason string, now time.Time) {
	m.State, m.ErrorReason, m.FinishedAt = state, reason, now
	m.TerminalRevision = m.Revision + 1
	m.endRuleDispatch()
	m.DispatchUntil, m.Payload = time.Time{}, nil
	if m.Mode == Async {
		intent := m.DeadlineIntent()
		intent.Cancel, intent.FireAt = true, time.Time{}
		m.Intents = append(m.Intents, intent)
	}
	m.emit(now)
}

// Expire 处理 rrpc、expire 和终结扫描。定时器须与实际模式、截止时间吻合。
func (m *Change) Expire(mode Mode, now time.Time) {
	if m.Mode != mode || m.State.Final() || now.Before(m.Deadline) {
		return
	}
	if mode == Sync {
		m.finish(Timeout, "", now)
	} else {
		m.finish(Expired, "", now)
	}
}

// Cancel 只允许取消未被占用的排队指令。相同请求不重复审计。
func (m *Change) Cancel(now time.Time) error {
	switch {
	case m.State == Canceled:
		return nil
	case m.State != Queued || m.ruleBlocked():
		return ErrNotCancelable.WithMetadata("command", m.Name(), "state", string(m.State))
	case m.DispatchUntil.After(now):
		return ErrConflict.WithMetadata("command", m.Name())
	default:
		m.AuditCancel = true
		m.finish(Canceled, "", now)
		return nil
	}
}

// Evict 只淘汰尚未被并发补发占用的指令。
func (m *Change) Evict(now time.Time) {
	if m.State == Queued && !m.DispatchUntil.After(now) && !m.ruleBlocked() {
		m.finish(Failed, ErrQueueEvicted.Reason(), now)
	}
}

// Written 记录接入节点已写出。送达、应答或超时先到时，只补写时间。
func (m *Change) Written(now time.Time, withoutReceipt bool) {
	if !m.SentAt.IsZero() {
		return
	}
	m.confirmRule()
	m.SentAt, m.UnconfirmedAt, m.DispatchUntil = now, time.Time{}, time.Time{}
	m.Payload = nil
	if !m.dispatchable() {
		m.emit(now)
		return
	}
	m.State = Sent
	m.emit(now)
	if m.Type == Custom && (m.QoS == 0 || withoutReceipt) {
		m.finish(Succeeded, "", now)
	}
}

// Receipt 记录设备确认收到下行。自定义报文不要求业务应答。
func (m *Change) Receipt(at, now time.Time) {
	if !m.DeliveredAt.IsZero() {
		return
	}
	m.confirmRule()
	m.DeliveredAt, m.UnconfirmedAt, m.DispatchUntil = at, time.Time{}, time.Time{}
	m.Payload = nil
	if m.State.Final() || m.State == Delivered {
		m.emit(now)
		return
	}
	m.State = Delivered
	m.emit(now)
	if m.Type == Custom {
		m.finish(Succeeded, "", now)
	}
}

// Reply 是业务应答。Output 在这里仍是未归一的设备字节。
type Reply struct {
	Code    int32
	Message string
	Output  []byte
	At      time.Time
}

// Answer 以先提交的终态为准。终结后到达的首次应答只补记内容，不改变终态、原因和完成时间。
func (m *Change) Answer(r Reply, now time.Time) {
	if m.Type == Custom || !m.RepliedAt.IsZero() {
		return
	}
	m.confirmRule()
	m.ReplyCode, m.ReplyMessage = normalizeReply(r.Code, r.Message)
	m.RepliedAt, m.UnconfirmedAt = r.At, time.Time{}
	m.OutputJSON = RecordJSON(r.Output)
	switch {
	case m.State.Final():
		m.emit(now)
	case m.ReplyCode == 200:
		m.finish(Succeeded, "", now)
	default:
		m.finish(Failed, "", now)
	}
}
