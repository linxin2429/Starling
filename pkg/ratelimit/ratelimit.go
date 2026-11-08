// Package ratelimit 提供统一接口的限流器：
//
//   - Valkey：基于 Valkey（go-redis v9 UniversalClient）的分布式 GCRA 限流，多实例共享配额；
//   - Local：进程内按 key 限流（x/time/rate 令牌桶），用 LRU 限制 key 数量；
//   - Fallback：分布式限流出错时退回本地限流，避免 Valkey 故障导致入口不可用；
//   - Instrument：为任意限流器加上指标。
//
// 用法：
//
//	res, err := limiter.AllowN(ctx, "tenant:"+tid, ratelimit.PerSecond(100), 1)
//	if err != nil { ... }
//	if err := res.Err(); err != nil { return err } // RATE_LIMITED，带 retry_after_ms
//
// key 由调用方组织（如 "ip:1.2.3.4"、"tenant:{tid}"、"app:{ak}"），必须包含租户等隔离维度（SEC-55）。
package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// Limit 描述限流规则：每 Period 允许 Rate 次，最多累积 Burst 次突发。
type Limit struct {
	// Rate 为每个周期允许的次数。
	Rate int
	// Burst 为允许的突发量（令牌桶容量），通常与 Rate 相同。
	Burst int
	// Period 为周期。
	Period time.Duration
}

// PerSecond 返回每秒 rate 次、突发 rate 次的规则。
func PerSecond(rate int) Limit { return Limit{Rate: rate, Burst: rate, Period: time.Second} }

// PerMinute 返回每分钟 rate 次、突发 rate 次的规则。
func PerMinute(rate int) Limit { return Limit{Rate: rate, Burst: rate, Period: time.Minute} }

// PerHour 返回每小时 rate 次、突发 rate 次的规则。
func PerHour(rate int) Limit { return Limit{Rate: rate, Burst: rate, Period: time.Hour} }

// String 返回规则的可读形式，如 100/1s (burst 200)。
func (l Limit) String() string {
	return fmt.Sprintf("%d/%s (burst %d)", l.Rate, l.Period, l.Burst)
}

// Validate 校验规则：Rate、Burst、Period 都必须为正。
func (l Limit) Validate() error {
	if l.Rate <= 0 || l.Burst <= 0 || l.Period <= 0 {
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "限流规则非法").
			WithMetadata("limit", l.String())
	}
	return nil
}

// perSecond 返回每秒产生的令牌数。
func (l Limit) perSecond() float64 { return float64(l.Rate) / l.Period.Seconds() }

// Result 是一次限流判定的结果。
type Result struct {
	// Limit 为本次使用的规则。
	Limit Limit
	// Allowed 表示本次请求是否放行。
	Allowed bool
	// Remaining 为判定后剩余可立即使用的次数。
	Remaining int
	// RetryAfter 为被拒绝时距可以放行的时长；放行时为 0。
	RetryAfter time.Duration
	// ResetAfter 为距配额完全恢复（剩余次数回到 Burst）的时长。
	ResetAfter time.Duration
}

// ErrRateLimited 是触发限流时的错误（RESOURCE_EXHAUSTED / RATE_LIMITED）。
var ErrRateLimited = errorx.ResourceExhausted(errorx.ReasonRateLimited, "请求过于频繁，请稍后重试")

// ErrCostExceedsBurst 表示单次请求的数量超过突发上限，永远无法放行。
var ErrCostExceedsBurst = errorx.InvalidArgument(errorx.ReasonInvalidArgument, "单次请求数量超过限流突发上限")

// Err 在被限流时返回带 retry_after_ms 元数据的 ErrRateLimited，放行时返回 nil。
func (r Result) Err() error {
	if r.Allowed {
		return nil
	}
	ms := int64(math.Ceil(float64(r.RetryAfter) / float64(time.Millisecond)))
	return ErrRateLimited.WithMetadata("retry_after_ms", strconv.FormatInt(ms, 10))
}

// Limiter 是统一的限流接口。
type Limiter interface {
	// AllowN 判定 key 在规则 limit 下能否消耗 n 次配额；n 为 0 时只查询状态、不消耗。
	// 规则非法或 n 超过 Burst 时返回 INVALID_ARGUMENT 错误；后端故障时返回其他错误。
	AllowN(ctx context.Context, key string, limit Limit, n int) (Result, error)
}

// Allow 是 AllowN(ctx, key, limit, 1) 的简写。
func Allow(ctx context.Context, l Limiter, key string, limit Limit) (Result, error) {
	return l.AllowN(ctx, key, limit, 1)
}

// validate 校验公共参数。
func validate(limit Limit, n int) error {
	if err := limit.Validate(); err != nil {
		return err
	}
	if n < 0 {
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "请求数量不能为负数")
	}
	if n > limit.Burst {
		return ErrCostExceedsBurst.WithMetadata("n", strconv.Itoa(n), "burst", strconv.Itoa(limit.Burst))
	}
	return nil
}

// isArgumentError 判断是否为调用方参数错误（不应触发降级）。
func isArgumentError(err error) bool {
	var ex *errorx.Error
	return errors.As(err, &ex) && ex.Code() == errorx.CodeInvalidArgument
}

// Fallback 返回组合限流器：primary 成功时直接使用其结果；primary 因后端故障出错时调用 onError（可为 nil，
// 通常用于记录日志与指标）并改用 secondary。参数错误不降级，直接返回。
func Fallback(primary, secondary Limiter, onError func(ctx context.Context, err error)) Limiter {
	return &fallback{primary: primary, secondary: secondary, onError: onError}
}

type fallback struct {
	primary, secondary Limiter
	onError            func(context.Context, error)
}

func (f *fallback) AllowN(ctx context.Context, key string, limit Limit, n int) (Result, error) {
	res, err := f.primary.AllowN(ctx, key, limit, n)
	if err == nil || isArgumentError(err) {
		return res, err
	}
	if f.onError != nil {
		f.onError(ctx, err)
	}
	return f.secondary.AllowN(ctx, key, limit, n)
}
