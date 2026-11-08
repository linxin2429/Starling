package ratelimit

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultKeyPrefix 是 Valkey 限流 key 的默认前缀（Valkey ACL 按服务划分 key 前缀时可改为服务专属前缀）。
const DefaultKeyPrefix = "iot:rl:"

// gcraScript 在 Valkey 上原子执行 GCRA（通用信元速率算法）。
//
// 只保存一个值：TAT（理论到达时间，秒）。每次请求把 TAT 推后 cost 个发射间隔，
// 推后的 TAT 与当前时间的差不超过「突发量 × 发射间隔」即放行。
// 时间取服务端 TIME，避免多实例时钟偏差；以 2017-01-01 为纪元缩小数值，减少浮点误差。
//
// KEYS[1] 限流 key；ARGV：burst、rate、period（秒，可为小数）、cost。
// 返回 {allowed(0/1), remaining, retry_after(秒，字符串), reset_after(秒，字符串)}。
var gcraScript = redis.NewScript(`
local key = KEYS[1]
local burst = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local period = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])

local interval = period / rate
local burst_offset = interval * burst

local t = redis.call("TIME")
local now = (tonumber(t[1]) - 1483228800) + tonumber(t[2]) / 1000000

local tat = tonumber(redis.call("GET", key))
if not tat or tat < now then
  tat = now
end

local new_tat = tat + interval * cost
local diff = now - (new_tat - burst_offset)
if diff < 0 then
  local remaining = math.floor((now - (tat - burst_offset)) / interval + 1e-9)
  return {0, remaining, tostring(-diff), tostring(tat - now)}
end

local reset_after = new_tat - now
if cost > 0 and reset_after > 0 then
  redis.call("SET", key, string.format("%.6f", new_tat), "PX", math.ceil(reset_after * 1000))
end
return {1, math.floor(diff / interval + 1e-9), "0", tostring(reset_after)}
`)

// ValkeyOption 定制 Valkey。
type ValkeyOption func(*Valkey)

// WithKeyPrefix 设置 key 前缀，默认 DefaultKeyPrefix。
func WithKeyPrefix(prefix string) ValkeyOption { return func(v *Valkey) { v.prefix = prefix } }

// Valkey 是基于 Valkey 的分布式 GCRA 限流器，可并发使用；单节点、Sentinel 与 Cluster 通用（每次只访问一个 key）。
type Valkey struct {
	client redis.UniversalClient
	prefix string
}

// NewValkey 创建分布式限流器。client 的生命周期由调用方管理。
func NewValkey(client redis.UniversalClient, opts ...ValkeyOption) *Valkey {
	v := &Valkey{client: client, prefix: DefaultKeyPrefix}
	for _, o := range opts {
		o(v)
	}
	return v
}

// AllowN 实现 Limiter。
func (v *Valkey) AllowN(ctx context.Context, key string, limit Limit, n int) (Result, error) {
	if err := validate(limit, n); err != nil {
		return Result{}, err
	}
	period := strconv.FormatFloat(limit.Period.Seconds(), 'f', -1, 64)
	out, err := gcraScript.Run(ctx, v.client, []string{v.prefix + key}, limit.Burst, limit.Rate, period, n).Slice()
	if err != nil {
		return Result{}, fmt.Errorf("ratelimit: 执行限流脚本: %w", err)
	}
	return parseResult(limit, out)
}

// parseResult 解析脚本返回值。
func parseResult(limit Limit, out []any) (Result, error) {
	if len(out) != 4 {
		return Result{}, fmt.Errorf("ratelimit: 限流脚本返回 %d 个值，期望 4 个", len(out))
	}
	allowed, ok1 := out[0].(int64)
	remaining, ok2 := out[1].(int64)
	retry, ok3 := out[2].(string)
	reset, ok4 := out[3].(string)
	if !ok1 || !ok2 || !ok3 || !ok4 {
		return Result{}, fmt.Errorf("ratelimit: 限流脚本返回值类型异常: %v", out)
	}
	retryAfter, err := seconds(retry)
	if err != nil {
		return Result{}, err
	}
	resetAfter, err := seconds(reset)
	if err != nil {
		return Result{}, err
	}
	return Result{
		Limit:      limit,
		Allowed:    allowed == 1,
		Remaining:  max(int(remaining), 0),
		RetryAfter: retryAfter,
		ResetAfter: resetAfter,
	}, nil
}

// seconds 把以秒为单位的小数字符串转为时长（向上取整到微秒，避免客户端过早重试）。
func seconds(s string) (time.Duration, error) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, fmt.Errorf("ratelimit: 解析时长 %q: %w", s, err)
	}
	if f <= 0 {
		return 0, nil
	}
	return time.Duration(math.Ceil(f*1e6)) * time.Microsecond, nil
}
