package data

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// SEC-55 登记的跨租户控制表。每个字段都包含租户和产品，只有 processor 读写。
const overrideTable = "iot:proc:scriptctl"

const lookupOverride = `
local current = redis.call('HGET', KEYS[1], ARGV[1])
if current == '' then
  return redis.error_reply('ERR empty script control entry')
end
return {current or '', tostring(redis.call('HLEN', KEYS[1]))}
`

// 一次扫描不超过 1000 条。以 Valkey 时间分配递增序号，先检查数据完整性，再回收已过期的重置记录。
// 脚本版本为 int64，存取和比较始终用字符串，避免 Lua 数值精度丢失。
const scanOverrides = `
local t = redis.call('TIME')
local ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local sequence = ms
local expires = ms - tonumber(ARGV[1])
local rows = redis.call('HGETALL', KEYS[1])
local expired = {}
local zero = string.rep('0', 32)
local function valid_id(value)
  return value and #value == 32 and value ~= zero
end
for i = 1, #rows, 2 do
  local tenant, product = string.match(rows[i], '^([0-9a-f]+):([0-9a-f]+)$')
  local seq, action, ver, who, at = string.match(rows[i+1],
    '^([1-9]%d*):(%a+):([1-9]%d*):([0-9a-f]+):([1-9]%d*)$')
  if not valid_id(tenant) or not valid_id(product) or not valid_id(who)
    or (action ~= 'open' and action ~= 'reset')
    or tonumber(seq) >= 9007199254740991 or tonumber(at) > 253402300799999
    or #ver > 19 or (#ver == 19 and ver > '9223372036854775807') then
    return redis.error_reply('ERR invalid script control entry')
  end
  sequence = math.max(sequence, tonumber(seq) + 1)
  if action == 'reset' and tonumber(at) <= expires then
    expired[#expired+1] = rows[i]
  end
end
for _, key in ipairs(expired) do
  redis.call('HDEL', KEYS[1], key)
end
`

// 参数为重置保留时长以及成对的字段名和原值。核实期间变动过的记录一律保留。
const pruneOverrides = scanOverrides + `
for i = 2, #ARGV, 2 do
  if redis.call('HGET', KEYS[1], ARGV[i]) == ARGV[i+1] then
    redis.call('HDEL', KEYS[1], ARGV[i])
  end
end
return redis.call('HLEN', KEYS[1])
`

// 参数为重置保留时长、表上限、字段、动作、脚本版本、操作者。空串表示并发写入已用尽容量。
const writeOverride = scanOverrides + `
local current = redis.call('HGET', KEYS[1], ARGV[3])
if not current and redis.call('HLEN', KEYS[1]) >= tonumber(ARGV[2]) then
  return ''
end
if current and ARGV[4] == 'open' and string.match(current, '^%d+:open:(%d+):') == ARGV[5] then
  return current
end
local value = string.format('%.0f:%s:%s:%s:%.0f', sequence, ARGV[4], ARGV[5], ARGV[6], ms)
redis.call('HSET', KEYS[1], ARGV[3], value)
return value
`

// OverrideStore 以 Valkey 原子脚本读写控制表。
type OverrideStore struct{ client redis.UniversalClient }

// NewOverrideStore 接收启用上下文截止时间且已禁用自动重试的独立客户端，避免不确定写入被再次执行。
func NewOverrideStore(client redis.UniversalClient) *OverrideStore {
	return &OverrideStore{client: client}
}

// Lookup 一次读取目标记录和总条数，缺失时返回对应产品的空记录。
func (s *OverrideStore) Lookup(ctx context.Context, key biz.OverrideKey) (biz.Override, int, error) {
	values, err := s.client.Eval(ctx, lookupOverride, []string{overrideTable}, overrideField(key)).StringSlice()
	if err != nil {
		return biz.Override{}, 0, fmt.Errorf("processor: 查询干预记录: %w", err)
	}
	if len(values) != 2 {
		return biz.Override{}, 0, errControlEntry
	}
	count, err := strconv.Atoi(values[1])
	if err != nil || count < 0 {
		return biz.Override{}, 0, errControlEntry
	}
	if values[0] == "" {
		return biz.Override{OverrideKey: key}, count, nil
	}
	row, err := parseOverride(key, values[0])
	return row, count, err
}

// List 返回全表一致快照。遇到坏记录时不返回部分结果，避免跳过尚未应用的序号。
func (s *OverrideStore) List(ctx context.Context) ([]biz.Override, error) {
	rows, err := s.client.HGetAll(ctx, overrideTable).Result()
	if err != nil {
		return nil, fmt.Errorf("processor: 同步干预记录: %w", err)
	}
	out := make([]biz.Override, 0, len(rows))
	for field, value := range rows {
		key, err := parseOverrideField(field)
		if err != nil {
			return nil, err
		}
		row, err := parseOverride(key, value)
		if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, nil
}

// Prune 回收过期的重置记录，按原值条件删除经核实已失效的打开记录。
func (s *OverrideStore) Prune(ctx context.Context, stale []biz.Override) (int, error) {
	args := make([]any, 1, 1+len(stale)*2)
	args[0] = biz.ResetRetention.Milliseconds()
	for _, row := range stale {
		if row.Action != biz.OverrideOpen {
			return 0, errControlEntry
		}
		args = append(args, overrideField(row.OverrideKey), overrideValue(row))
	}
	n, err := s.client.Eval(ctx, pruneOverrides, []string{overrideTable}, args...).Int()
	if err != nil {
		return 0, fmt.Errorf("processor: 清理干预记录: %w", err)
	}
	return n, nil
}

// controlActor 是 EVAL 的最后一个参数。go-redis 取得连接后才编码命令，此参数尚未编码时，
// 服务端不可能收到完整的写入。这样可区分等待连接时的超时和已经提交后丢失应答的超时。
type controlActor struct {
	id      uuid.UUID
	encoded atomic.Bool
}

func (a *controlActor) MarshalBinary() ([]byte, error) {
	a.encoded.Store(true)
	return []byte(idgen.Compact(a.id)), nil
}

// Write 复核容量、分配序号并写入一条干预。超时或连接中断时避免把可能已经生效的操作报告为未执行。
func (s *OverrideStore) Write(ctx context.Context, change biz.Override) (biz.Override, error) {
	if err := ctx.Err(); err != nil {
		return biz.Override{}, biz.ErrOverrideUnavailable.WithCause(err)
	}
	if change.TenantID == uuid.Nil || change.ProductID == uuid.Nil || change.UserID == uuid.Nil ||
		change.ScriptVersion <= 0 ||
		(change.Action != biz.OverrideOpen && change.Action != biz.OverrideReset) {
		return biz.Override{}, biz.ErrOverrideUnavailable.WithCause(errControlEntry)
	}
	actor := &controlActor{id: change.UserID}
	raw, err := s.client.Eval(ctx, writeOverride, []string{overrideTable},
		biz.ResetRetention.Milliseconds(), biz.MaxOverrides,
		overrideField(change.OverrideKey), string(change.Action), change.ScriptVersion, actor).Text()
	if err != nil {
		if !actor.encoded.Load() {
			return biz.Override{}, biz.ErrOverrideUnavailable.WithCause(err)
		}
		return biz.Override{}, classifyControlWrite(err)
	}
	if raw == "" {
		return biz.Override{}, biz.ErrOverrideQuota
	}
	row, err := parseOverride(change.OverrideKey, raw)
	if err != nil {
		return biz.Override{}, biz.ErrOverrideUnknown.WithCause(err)
	}
	return row, nil
}

func classifyControlWrite(err error) error {
	_, rejected := errors.AsType[redis.Error](err)
	op, network := errors.AsType[*net.OpError](err)
	if rejected || errors.Is(err, redis.ErrClosed) || errors.Is(err, redis.ErrPoolTimeout) ||
		errors.Is(err, redis.ErrPoolExhausted) || (network && op.Op == "dial") {
		return biz.ErrOverrideUnavailable.WithCause(err)
	}
	return biz.ErrOverrideUnknown.WithCause(err)
}

var errControlEntry = errors.New("processor: 干预记录格式无效")

func overrideField(key biz.OverrideKey) string {
	return idgen.Compact(key.TenantID) + ":" + idgen.Compact(key.ProductID)
}

func parseOverrideField(field string) (biz.OverrideKey, error) {
	t, p, ok := strings.Cut(field, ":")
	tenant, et := idgen.FromCompact(t)
	product, ep := idgen.FromCompact(p)
	key := biz.OverrideKey{TenantID: tenant, ProductID: product}
	if !ok || et != nil || ep != nil || tenant == uuid.Nil || product == uuid.Nil || overrideField(key) != field {
		return biz.OverrideKey{}, errControlEntry
	}
	return key, nil
}

func overrideValue(o biz.Override) string {
	return fmt.Sprintf("%d:%s:%d:%s:%d", o.Sequence, o.Action, o.ScriptVersion,
		idgen.Compact(o.UserID), o.UpdateTime.UnixMilli())
}

func parseOverride(key biz.OverrideKey, raw string) (biz.Override, error) {
	parts := strings.SplitN(raw, ":", 5)
	if len(parts) != 5 {
		return biz.Override{}, errControlEntry
	}
	action := biz.OverrideAction(parts[1])
	if action != biz.OverrideOpen && action != biz.OverrideReset {
		return biz.Override{}, errControlEntry
	}
	seq, e1 := strconv.ParseInt(parts[0], 10, 64)
	version, e2 := strconv.ParseInt(parts[2], 10, 64)
	user, e3 := idgen.FromCompact(parts[3])
	at, e4 := strconv.ParseInt(parts[4], 10, 64)
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil || version <= 0 || user == uuid.Nil {
		return biz.Override{}, errControlEntry
	}
	// 限定在 Lua 整数无损范围和 protobuf 时间戳有效范围。
	if seq <= 0 || seq > 1<<53-1 || at <= 0 || at > 253402300799999 {
		return biz.Override{}, errControlEntry
	}
	row := biz.Override{
		OverrideKey: key, Sequence: seq, Action: action, ScriptVersion: version,
		UserID: user, UpdateTime: time.UnixMilli(at).UTC(),
	}
	if overrideValue(row) != raw {
		return biz.Override{}, errControlEntry
	}
	return row, nil
}
