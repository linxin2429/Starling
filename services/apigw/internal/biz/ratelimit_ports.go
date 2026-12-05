package biz

import (
	"context"
	"time"
)

// 本文件定义分层限流的端口（设计第 8.6、15 节，T4）：各层的分布式限流由 data 层以 pkg/ratelimit 实现。
//go:generate mockgen -source=ratelimit_ports.go -destination=mock/mock_ratelimit.go -package=mock

// Limit 是一条限流规则：每 Period 允许 Rate 次，最多累积 Burst 次突发（与 ratelimit.Limit 一一对应，biz 不依赖 pkg/ratelimit）。
type Limit struct {
	Rate   int
	Burst  int
	Period time.Duration
}

// RateLimiter 是各限流层的分布式限流（设计第 8.6 节：Valkey GCRA，故障时降级进程内）。
type RateLimiter interface {
	// Allow 在 layer 层为 key 消耗一次配额：超限返回 RATE_LIMITED（带 retry_after_ms，对外 429 + Retry-After）；
	// Valkey 故障时降级到进程内限流，不返回存储错误。key 已含维度前缀（如 tenant:<tenant32>）。
	Allow(ctx context.Context, layer RateLimitLayer, key string, limit Limit) error
}
