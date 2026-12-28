package biz

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// Feedback 是来自设备的送达事件或业务应答。Reply 为空时按送达处理。
type Feedback struct {
	Device    Key
	MessageID string
	At        time.Time
	Reply     *Reply
}

// Receive 在同一个租户且设备匹配的指令上补记回执。只有首次同步应答提交后才通知等待方。
func (u *UseCase) Receive(ctx context.Context, event Feedback, notify func(context.Context, uuid.UUID) error) error {
	mid, n := ParseMessageID(event.MessageID)
	if n != 0 {
		id, err := u.Store.FindNumeric(ctx, event.Device, n, u.Clock.Now().Add(-8*24*time.Hour))
		if err != nil {
			return err
		}
		mid = id
	}
	if mid == uuid.Nil {
		u.Metrics.Unmatched()
		return nil
	}
	ref := Ref{TenantID: event.Device.TenantID, DeviceID: event.Device.ID, ID: mid}
	var queued, signal bool
	current, err := u.Store.Change(ctx, ref, func(m *Change) error {
		queued, signal = m.feedback(event, u.Clock.Now())
		return nil
	})
	if errors.Is(err, ErrCommandNotFound) {
		u.Metrics.Unmatched()
		return nil
	}
	if err != nil {
		return err
	}
	if queued {
		u.dequeue(ctx, current)
	}
	if signal {
		if err = notify(ctx, mid); err != nil {
			u.Metrics.Degraded(ctx, "rpc_reply", err)
		}
		intent := current.DeadlineIntent()
		intent.Cancel, intent.FireAt = true, time.Time{}
		if _, err = u.apply(ctx, intent); err != nil {
			u.Metrics.Degraded(ctx, "cancel_rrpc", err)
		}
	}
	return nil
}

func (m *Change) feedback(event Feedback, now time.Time) (queued, signal bool) {
	// 尚无任何可能的写出，不能凭设备主动上报的命令 ID 伪造成功。
	if m.Rule != nil && m.Rule.State == RuleReady {
		return false, false
	}
	prev := m.State
	if event.Reply == nil {
		m.Receipt(event.At, now)
	} else {
		m.Answer(*event.Reply, now)
		signal = m.Dirty && m.Mode == Sync && !prev.Final()
	}
	return m.Dirty && prev == Queued, signal
}

// TimerResult 统一登记、取消的幂等结果。
type TimerResult int

// 已生效、被更新的版本覆盖、超出配额。
const (
	TimerDone TimerResult = iota
	TimerSuperseded
	TimerQuota
)

func (u *UseCase) apply(ctx context.Context, intent Intent) (TimerResult, error) {
	results, err := u.Scheduler.Apply(ctx, []Intent{intent})
	if err != nil {
		return TimerDone, err
	}
	if len(results) != 1 || results[0] == TimerQuota {
		return TimerQuota, ErrUnavailable
	}
	return results[0], nil
}

func (u *UseCase) expire(ctx context.Context, ref Ref, mode Mode) (Command, error) {
	var dequeue bool
	c, err := u.Store.Change(ctx, ref, func(m *Change) error {
		queued := m.State == Queued
		m.Expire(mode, u.Clock.Now())
		dequeue = queued && m.Dirty
		return nil
	})
	if err == nil && dequeue {
		u.dequeue(ctx, c)
	}
	return c, err
}

// Expire 是终结扫描与定时器共用的到期处理。清理掉的历史记录直接略过。
func (u *UseCase) Expire(ctx context.Context, ref Ref, mode Mode) error {
	_, err := u.expire(ctx, ref, mode)
	if errors.Is(err, ErrCommandNotFound) {
		return nil
	}
	return err
}

// ErrBadTimer 表示定时器键或版本不符合本服务的约定，应隔离处理。
var ErrBadTimer = errors.New("command: 定时器标识无效")

// Fire 消费已知种类。未知种类返回 false 供调用方计数。
func (u *UseCase) Fire(ctx context.Context, timer Intent) (bool, error) {
	switch timer.Kind {
	case TimerExpire, TimerRPC, TimerRetry, TimerResend:
	default:
		return false, nil
	}
	first, second, hasMid := strings.Cut(timer.Key, ".")
	id, err := idgen.Parse(first)
	if err != nil || id == uuid.Nil || (hasMid && timer.Kind != TimerResend) {
		return true, ErrBadTimer
	}
	ref := Ref{TenantID: timer.TenantID, ID: id}
	switch timer.Kind {
	case TimerResend:
		return true, u.fireResend(ctx, timer, id, second)
	case TimerRetry:
		if timer.Version <= 0 {
			return true, ErrBadTimer
		}
		return true, u.recoverDispatch(ctx, ref, RetryTrigger, timer.Version, Queued)
	default:
		if timer.Version != 0 {
			return true, ErrBadTimer
		}
		mode := Async
		if timer.Kind == TimerRPC {
			mode = Sync
		}
		return true, u.Expire(ctx, ref, mode)
	}
}

func (u *UseCase) fireResend(ctx context.Context, timer Intent, id uuid.UUID, second string) error {
	start := uuid.Nil
	var err error
	if strings.Contains(timer.Key, ".") {
		start, err = idgen.Parse(second)
		if err != nil || start == uuid.Nil {
			return ErrBadTimer
		}
	}
	if timer.Version <= 0 {
		return ErrBadTimer
	}
	return u.resend(ctx, Key{TenantID: timer.TenantID, ID: id}, start, timer.Version)
}
