package biz

import (
	"context"
	"time"
)

// 本文件定义幂等的端口（设计第 5.5、6.3、8.6、15 节，T4）：幂等记录（Valkey 单键 Lua）与两级字节预算由 data 层实现。
//go:generate mockgen -source=idempotency_ports.go -destination=mock/mock_idempotency.go -package=mock

// IdempotencyStore 是幂等记录（键 iot:apigw:idem:<tenant32>:<hash32>，设计第 7.1 节）。每次调用由实现限定耗时；Valkey
// 失败或超时返回包装了 ErrStateUnavailable 的错误。Complete、MarkUnknown、Release 都校验 owner：返回 false 表示记录已不属于
// 本次占位（租期到期后被其他请求重新占位或已消失），未作修改。
type IdempotencyStore interface {
	// Acquire 在记录不存在时占位（state = p，owner、digest，租期 lease）并返回 acquired = true；记录已存在时不修改，
	// 返回现有记录。
	Acquire(ctx context.Context, key IdempotencyKey, owner, digest string, lease time.Duration,
	) (rec IdempotencyRecord, acquired bool, err error)
	// Complete 写入「已完成」（TTL ttl）：resp 非 nil 时保存响应（可回放），为 nil 时只记已完成（不可回放）。
	Complete(ctx context.Context, key IdempotencyKey, owner string, resp *StoredResponse, ttl time.Duration,
	) (bool, error)
	// MarkUnknown 写入「结果未知」（TTL ttl），保留占位时的摘要。
	MarkUnknown(ctx context.Context, key IdempotencyKey, owner string, ttl time.Duration) (bool, error)
	// Release 删除占位。
	Release(ctx context.Context, key IdempotencyKey, owner string) (bool, error)
}

// IdempotencyBudget 是幂等记录的两级字节预算（设计第 8.6 节：iot:rl:apigw:idem:<tenant32> 与 iot:rl:apigw:idem:all，
// 计量单位 KiB，GCRA，不降级）。Valkey 失败或超时返回包装了 ErrStateUnavailable 的错误。
type IdempotencyBudget interface {
	// Check 不消耗配额地查询租户与全局预算：任一级剩余不足 1 KiB 时 ok 为 false，retryAfter 为恢复 1 KiB 的等待时长。
	Check(ctx context.Context, tenant string) (retryAfter time.Duration, ok bool, err error)
	// Charge 依次扣减租户与全局预算各 kib KiB：任一级不足时返回 false（之前已扣减的层级不回滚，GCRA 不支持回滚）。
	Charge(ctx context.Context, tenant string, kib int) (bool, error)
}

// IdempotencyMetrics 记录幂等处理结果（data.Metrics 实现）。
type IdempotencyMetrics interface {
	IdempotencyRequest(result string)
}
