package data

import (
	"context"
	_ "embed" // Lua 脚本以 go:embed 内嵌
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// 幂等记录与预算的键（设计第 7.1、8.6 节）。
const (
	idempotencyKeyPrefix = "iot:apigw:idem:"
	// IdempotencyBudgetGlobalKey 是全局预算的限流键（前缀 iot:rl:apigw: 之后）。
	IdempotencyBudgetGlobalKey = "idem:all"
	idempotencyBudgetPrefix    = "idem:"
)

// 幂等脚本的模式。
const (
	idemModeAcquire  = "acquire"
	idemModeComplete = "complete"
	idemModeUnknown  = "unknown"
	idemModeRelease  = "release"
	idemAcquired     = "acquired"
)

var (
	//go:embed lua/idempotency.lua
	luaIdempotency    string
	scriptIdempotency = redis.NewScript(luaIdempotency)
)

// IdempotencyRecordKey 返回幂等记录的键 iot:apigw:idem:<tenant32>:<hash32>。
func IdempotencyRecordKey(k biz.IdempotencyKey) string {
	return idempotencyKeyPrefix + k.Tenant + ":" + k.Hash
}

// IdempotencyBudgetTenantKey 返回租户预算的限流键 idem:<tenant32>（前缀 iot:rl:apigw: 之后）。
func IdempotencyBudgetTenantKey(tenant string) string { return idempotencyBudgetPrefix + tenant }

// IdempotencyStore 以 Valkey 单键 Lua 实现 biz.IdempotencyStore。每次调用由 stateValkeyCallTimeout（200ms）限定，失败计
// iot_apigw_state_store_errors_total 并包装为 biz.ErrStateUnavailable。请求路径的写入不等待 WAITAOF（R-5）。可并发使用。
type IdempotencyStore struct {
	rdb     redis.UniversalClient
	metrics *Metrics
}

var _ biz.IdempotencyStore = (*IdempotencyStore)(nil)

// NewIdempotencyStore 创建幂等记录存储。
func NewIdempotencyStore(rdb redis.UniversalClient, metrics *Metrics) (*IdempotencyStore, error) {
	if rdb == nil || metrics == nil {
		return nil, errors.New("apigw: 幂等记录需要 Valkey 客户端与指标")
	}
	return &IdempotencyStore{rdb: rdb, metrics: metrics}, nil
}

func (s *IdempotencyStore) unavailable(what string, err error) error {
	s.metrics.StateStoreError(OpWrite)
	return fmt.Errorf("%w: %s: %w", biz.ErrStateUnavailable, what, err)
}

// Acquire 实现 biz.IdempotencyStore。
func (s *IdempotencyStore) Acquire(ctx context.Context, key biz.IdempotencyKey, owner, digest string,
	lease time.Duration,
) (biz.IdempotencyRecord, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, stateValkeyCallTimeout)
	defer cancel()
	out, err := scriptIdempotency.Run(ctx, s.rdb, []string{IdempotencyRecordKey(key)},
		idemModeAcquire, owner, digest, max(lease.Milliseconds(), 1)).Slice()
	if err != nil {
		return biz.IdempotencyRecord{}, false, s.unavailable("幂等占位", err)
	}
	if len(out) == 1 && out[0] == idemAcquired {
		return biz.IdempotencyRecord{}, true, nil
	}
	rec, err := parseRecord(out)
	if err != nil {
		return biz.IdempotencyRecord{}, false, s.unavailable("解析幂等记录", err)
	}
	return rec, false, nil
}

// parseRecord 解析 acquire 返回的已有记录 {state, digest, replayable, status, ctype, body}。
func parseRecord(out []any) (biz.IdempotencyRecord, error) {
	if len(out) != 6 {
		return biz.IdempotencyRecord{}, fmt.Errorf("幂等脚本返回 %d 个值，期望 6 个", len(out))
	}
	f := make([]string, len(out))
	for i, v := range out {
		s, ok := v.(string)
		if !ok {
			return biz.IdempotencyRecord{}, fmt.Errorf("幂等脚本返回值类型异常: %T", v)
		}
		f[i] = s
	}
	rec := biz.IdempotencyRecord{State: biz.IdempotencyState(f[0]), Digest: f[1], Replayable: f[2] == "1"}
	switch rec.State {
	case biz.IdempotencyPending, biz.IdempotencyUnsure:
	case biz.IdempotencyDone:
		if rec.Replayable {
			status, err := strconv.Atoi(f[3])
			if err != nil {
				return biz.IdempotencyRecord{}, fmt.Errorf("幂等记录状态码 %q 非法", f[3])
			}
			rec.Response = biz.StoredResponse{Status: status, ContentType: f[4], Body: []byte(f[5])}
		}
	default:
		return biz.IdempotencyRecord{}, fmt.Errorf("幂等记录状态 %q 非法", f[0])
	}
	return rec, nil
}

// Complete 实现 biz.IdempotencyStore。
func (s *IdempotencyStore) Complete(ctx context.Context, key biz.IdempotencyKey, owner string,
	resp *biz.StoredResponse, ttl time.Duration,
) (bool, error) {
	args := []any{idemModeComplete, owner, ttl.Milliseconds(), "0"}
	if resp != nil {
		args = []any{idemModeComplete, owner, ttl.Milliseconds(), "1", resp.Status, resp.ContentType, resp.Body}
	}
	return s.update(ctx, key, "写入已完成记录", args...)
}

// MarkUnknown 实现 biz.IdempotencyStore。
func (s *IdempotencyStore) MarkUnknown(ctx context.Context, key biz.IdempotencyKey, owner string,
	ttl time.Duration,
) (bool, error) {
	return s.update(ctx, key, "写入结果未知记录", idemModeUnknown, owner, ttl.Milliseconds())
}

// Release 实现 biz.IdempotencyStore。
func (s *IdempotencyStore) Release(ctx context.Context, key biz.IdempotencyKey, owner string) (bool, error) {
	return s.update(ctx, key, "释放幂等占位", idemModeRelease, owner)
}

func (s *IdempotencyStore) update(ctx context.Context, key biz.IdempotencyKey, what string, args ...any) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, stateValkeyCallTimeout)
	defer cancel()
	n, err := scriptIdempotency.Run(ctx, s.rdb, []string{IdempotencyRecordKey(key)}, args...).Int()
	if err != nil {
		return false, s.unavailable(what, err)
	}
	return n == 1, nil
}

// IdempotencyBudgetConfig 是幂等记录的两级字节预算（idempotency.tenant_budget / global_budget / ttl）。
type IdempotencyBudgetConfig struct {
	// TenantBytes、GlobalBytes 为一个 TTL 内的字节预算（按 KiB 计量，向下取整）。
	TenantBytes int64
	GlobalBytes int64
	// TTL 为预算周期（idempotency.ttl）。
	TTL time.Duration
}

// IdempotencyBudget 实现 biz.IdempotencyBudget（设计第 8.6 节）：iot:rl:apigw:idem:<tenant32> 与 iot:rl:apigw:idem:all
// 两个 GCRA（Limit{Rate = Burst = 预算 KiB, Period = idempotency.ttl}，一个 TTL 内常驻量不超过 2 × 预算），直接使用
// ratelimit.Valkey，不降级：查询或扣减失败按幂等存储不可用处理。每次调用由 stateValkeyCallTimeout 限定。可并发使用。
type IdempotencyBudget struct {
	limiter *ratelimit.Valkey
	tenant  ratelimit.Limit
	global  ratelimit.Limit
	metrics *Metrics
}

var _ biz.IdempotencyBudget = (*IdempotencyBudget)(nil)

// NewIdempotencyBudget 创建两级预算。
func NewIdempotencyBudget(rdb redis.UniversalClient, metrics *Metrics, cfg IdempotencyBudgetConfig,
) (*IdempotencyBudget, error) {
	if rdb == nil || metrics == nil {
		return nil, errors.New("apigw: 幂等预算需要 Valkey 客户端与指标")
	}
	tenant := budgetLimit(cfg.TenantBytes, cfg.TTL)
	global := budgetLimit(cfg.GlobalBytes, cfg.TTL)
	if err := errors.Join(tenant.Validate(), global.Validate()); err != nil {
		return nil, fmt.Errorf("apigw: 幂等预算参数非法（至少 1 KiB，周期为正）: %w", err)
	}
	return &IdempotencyBudget{
		limiter: ratelimit.NewValkey(rdb, ratelimit.WithKeyPrefix(RateLimitKeyPrefix)),
		tenant:  tenant, global: global, metrics: metrics,
	}, nil
}

func budgetLimit(bytes int64, ttl time.Duration) ratelimit.Limit {
	n := int(bytes / 1024)
	return ratelimit.Limit{Rate: n, Burst: n, Period: ttl}
}

// budgetLevel 是一级预算的键与规则。
type budgetLevel struct {
	key   string
	limit ratelimit.Limit
}

// levels 返回租户与全局两级，租户在前。
func (b *IdempotencyBudget) levels(tenant string) [2]budgetLevel {
	return [2]budgetLevel{{IdempotencyBudgetTenantKey(tenant), b.tenant}, {IdempotencyBudgetGlobalKey, b.global}}
}

// Check 实现 biz.IdempotencyBudget：以 n = 0 查询（不消耗）。GCRA 对 n = 0 总是放行，因此以剩余量判断：任一级不足 1 KiB
// 即视为耗尽，等待时长 = ResetAfter − (Burst − 1) × 发射间隔（剩余量恢复到 1 所需的时间）。
func (b *IdempotencyBudget) Check(ctx context.Context, tenant string) (time.Duration, bool, error) {
	for _, lv := range b.levels(tenant) {
		res, err := b.allowN(ctx, lv.key, lv.limit, 0)
		if err != nil {
			b.metrics.StateStoreError(OpRead)
			return 0, false, fmt.Errorf("%w: 查询幂等预算: %w", biz.ErrStateUnavailable, err)
		}
		if res.Remaining < 1 {
			interval := lv.limit.Period / time.Duration(lv.limit.Rate)
			return max(res.ResetAfter-time.Duration(lv.limit.Burst-1)*interval, time.Millisecond), false, nil
		}
	}
	return 0, true, nil
}

// Charge 实现 biz.IdempotencyBudget：依次扣减租户与全局预算；kib 超过某一级的突发上限时按不足处理。
func (b *IdempotencyBudget) Charge(ctx context.Context, tenant string, kib int) (bool, error) {
	for _, lv := range b.levels(tenant) {
		if kib > lv.limit.Burst {
			return false, nil
		}
		res, err := b.allowN(ctx, lv.key, lv.limit, kib)
		if err != nil {
			b.metrics.StateStoreError(OpWrite)
			return false, fmt.Errorf("%w: 扣减幂等预算: %w", biz.ErrStateUnavailable, err)
		}
		if !res.Allowed {
			return false, nil
		}
	}
	return true, nil
}

func (b *IdempotencyBudget) allowN(ctx context.Context, key string, limit ratelimit.Limit, n int,
) (ratelimit.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, stateValkeyCallTimeout)
	defer cancel()
	return b.limiter.AllowN(ctx, key, limit, n)
}
