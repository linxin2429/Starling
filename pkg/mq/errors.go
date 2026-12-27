package mq

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// ErrSkip 由 handler 返回，表示消息无需处理（例如不认识的 ce-type，MQ-51）：Ack 并计为 skipped。
var ErrSkip = errors.New("mq: 跳过消息")

// holdError 标记熔断期间的依赖故障，消息留待恢复后本地重试。
type holdError struct{ err error }

func (e *holdError) Error() string { return "hold: " + e.err.Error() }
func (e *holdError) Unwrap() error { return e.err }

// Hold 标记依赖整体故障。先调用 Pause 再返回 Hold，消费者保留并续期该投递直至 Resume。
// 未暂停时按普通错误处理。err 为 nil 时返回 nil。
func Hold(err error) error {
	if err == nil {
		return nil
	}
	return &holdError{err: err}
}

// permanentError 标记不可重试的错误。
type permanentError struct{ err error }

func (e *permanentError) Error() string { return "permanent: " + e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent 把 err 标记为永久错误（解码失败、校验失败、缺少必需字段等）：不再重试，转入 DLQ 后 Term（MQ-49）。
// err 为 nil 时返回 nil。
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent 判断 err 是否被标记为永久错误。
func IsPermanent(err error) bool {
	var pe *permanentError
	return errors.As(err, &pe)
}

// retryError 指定重投延迟的暂时性错误。
type retryError struct {
	err   error
	delay time.Duration
}

func (e *retryError) Error() string { return fmt.Sprintf("retry after %s: %v", e.delay, e.err) }
func (e *retryError) Unwrap() error { return e.err }

// Retry 把 err 标记为需要在 delay 之后重投的暂时性错误（NakWithDelay）；delay 小于等于 0 时立即重投。
// 已达 MaxDeliver 时仍转入 DLQ。err 为 nil 时返回 nil。
func Retry(err error, delay time.Duration) error {
	if err == nil {
		return nil
	}
	return &retryError{err: err, delay: max(delay, 0)}
}

// RetryDelay 返回 Retry 指定的延迟；err 不是 Retry 错误时 ok 为 false。
func RetryDelay(err error) (time.Duration, bool) {
	var re *retryError
	if errors.As(err, &re) {
		return re.delay, true
	}
	return 0, false
}

// Backoff 是按投递次数计算的指数退避（带抖动）：第 n 次投递失败后等待 min(Base·2^(n-1), Max) 的 50%～100%。
type Backoff struct {
	// Base 为首次重投的基础延迟。
	Base time.Duration
	// Max 为延迟上限（MQ-49 要求不超过 5 分钟）。
	Max time.Duration
	// jitter 返回 [0, n) 的随机数，测试可替换。
	jitter func(n int64) int64
}

// DefaultBackoff 返回默认退避：基础 1s，上限 5 分钟。
func DefaultBackoff() Backoff { return Backoff{Base: time.Second, Max: 5 * time.Minute} }

// Delay 返回第 delivered 次投递失败后的重投延迟。
func (b Backoff) Delay(delivered uint64) time.Duration {
	base, maxDelay := b.Base, b.Max
	if base <= 0 {
		base = time.Second
	}
	if maxDelay <= 0 || maxDelay > 5*time.Minute {
		maxDelay = 5 * time.Minute
	}
	d := base
	for i := uint64(1); i < delivered && d < maxDelay; i++ {
		d *= 2
	}
	d = min(d, maxDelay)
	half := int64(d / 2)
	jitter := b.jitter
	if jitter == nil {
		jitter = rand.Int64N // 退避抖动不涉及安全，无需密码学随机数
	}
	if half <= 0 {
		return d
	}
	return time.Duration(half + jitter(half+1))
}

// dlqReason 返回写入 Iot-Dlq-Reason 头的原因：分类 + errorx reason（不含错误消息，MQ-58）。
func dlqReason(class string, err error) string {
	var xe *errorx.Error
	if errors.As(err, &xe) && xe.Reason() != "" {
		return class + ":" + xe.Reason()
	}
	return class
}
