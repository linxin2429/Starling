// Package latest 维护设备属性最新值。只有 data-writer 写入，data-api 和规则服务只读。
package latest

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

const (
	keyPrefix = "iot:dp:"
	marker    = "@backfilled"
	ttl       = 30 * 24 * time.Hour
)

// ErrUnavailable 表示连接异常或设备所在分片暂不可写，供调用方累计熔断。
var ErrUnavailable = errorx.Unavailable("LATEST_UNAVAILABLE", "最新值存储暂不可写")

// Key 返回按租户隔离的设备最新值键。设备 ID 同时是 Cluster 的 hash tag。
func Key(tenantID, deviceID uuid.UUID) string {
	return keyPrefix + suffix(tenantID, deviceID)
}

func suffix(tenantID, deviceID uuid.UUID) string {
	return idgen.Compact(tenantID) + ":{" + idgen.Compact(deviceID) + "}"
}

func validateIDs(tenantID, deviceID uuid.UUID) error {
	if tenantID == uuid.Nil || deviceID == uuid.Nil {
		return errorx.InvalidArgument("LATEST_INVALID_ID", "租户与设备 ID 不能为空")
	}
	return nil
}

// Writer 仅供 data-writer 使用。连接由调用方持有并关闭。
type Writer struct {
	clock  *proofClock
	client *cache.Client
	merge  *redis.Script
	epoch  string
}

// NewWriter 构造最新值写入器。
func NewWriter(c *cache.Client) *Writer {
	return &Writer{client: c, merge: redis.NewScript(mergeScript)}
}

// Update 是一台设备待合并的一次上报。
type Update struct {
	TenantID, DeviceID uuid.UUID
	ProductID, MID     uuid.UUID
	ReceiveTime        time.Time
	ModelVersion       int64
	Backfill           bool
	Points             []*eventv1.PropertyPoint
}

// Result 是一次上报的合并结果。Complete 表示该设备的键已经回填。
type Result struct {
	Complete bool
	FillID   uuid.UUID
	FillTime time.Time
	Err      error
}

// command 是一次合并脚本调用，index 为它在整批中的位置。
type command struct {
	index int
	keys  []string
	args  []any
}

// Apply 用一次流水线提交整批上报：按采样时间合并属性（相等时覆盖），续期 30 天。
// 结果与输入一一对应，单条失败不影响其他上报。同一设备的多条上报按输入顺序执行。
func (w *Writer) Apply(ctx context.Context, updates []Update) []Result {
	if w.epoch != "" {
		return w.applyWithProof(ctx, updates)
	}
	results := make([]Result, len(updates))
	commands := make([]command, 0, len(updates))
	for i := range updates {
		u := updates[i]
		args, err := arguments(u, false)
		if err != nil {
			results[i].Err = err
			continue
		}
		commands = append(commands, command{index: i, keys: []string{Key(u.TenantID, u.DeviceID)}, args: args})
	}
	missing := w.submit(ctx, commands, w.merge.EvalSha, results)
	w.submit(ctx, missing, w.merge.Eval, results)
	return results
}

// submit 写入每条命令的结果，并返回因分片没有脚本缓存而未执行的命令。
func (w *Writer) submit(
	ctx context.Context, commands []command,
	run func(context.Context, redis.Scripter, []string, ...any) *redis.Cmd, results []Result,
) []command {
	if len(commands) == 0 {
		return nil
	}
	pipe := w.client.Pipeline()
	replies := make([]*redis.Cmd, len(commands))
	for i, c := range commands {
		replies[i] = run(ctx, pipe, c.keys, c.args...)
	}
	// Exec 只返回首个失败，各命令自己的结果已经包含它。
	_, _ = pipe.Exec(ctx)
	var missing []command
	for i, reply := range replies {
		if redis.HasErrorPrefix(reply.Err(), "NOSCRIPT") {
			missing = append(missing, commands[i])
		}
		results[commands[i].index] = w.mergeResult(reply)
	}
	return missing
}

// MarkBackfilled 合并全部未过期时序库的最新值后写回填标记。points 为空表示已经确认没有历史数据。
// 调用方须等到触发回填的上报已写入 TDengine，且所有应查的库均已成功读取后才调用。
func (w *Writer) MarkBackfilled(
	ctx context.Context, tenantID, deviceID uuid.UUID, points []*eventv1.PropertyPoint,
) error {
	if w.epoch != "" {
		return errorx.InvalidArgument("LATEST_MISSING_FILL", "回填凭证不能为空")
	}
	args, err := arguments(Update{TenantID: tenantID, DeviceID: deviceID, Points: points}, true)
	if err != nil {
		return err
	}
	return writeError(w.merge.Run(ctx, w.client, []string{Key(tenantID, deviceID)}, args...).Err())
}

// mergeScript 的参数为完成回填标志、有效期秒数、上报中最早与最晚的采样毫秒数、若干对不重复的属性名与值。
// 取值以十进制毫秒数和冒号开头，后续 protobuf 原样透传。合法 Timestamp 的毫秒数均在 Lua 精确整数范围内。
// @newest 是键中全部属性的最大采样时间，上报整体不早于它时直接写回，否则逐个属性比较。
// 在同一段 Lua 中完成比较、更新、设置标记与续期，防止较晚提交的回填覆盖更新的上报。
const mergeScript = `
local key, count = KEYS[1], #ARGV
local state = redis.call("HMGET", key, "@newest", "@backfilled")
local marker = state[2]
local function millis(value)
  local timestamp = string.match(value, "^(-?%d+):")
  return tonumber(timestamp)
end
if count > 4 then
  local newest = tonumber(state[1] or "")
  if not newest then
    for _, value in ipairs(redis.call("HVALS", key)) do
      newest = math.max(newest or -math.huge, millis(value) or -math.huge)
    end
  end
  if not newest or tonumber(ARGV[3]) >= newest then
    redis.call("HSET", key, "@newest", ARGV[4], unpack(ARGV, 5))
  else
    local fields = {}
    for i = 5, count, 2 do fields[#fields+1] = ARGV[i] end
    local current = redis.call("HMGET", key, unpack(fields))
    local changed = {"@newest", string.format("%.0f", math.max(newest, tonumber(ARGV[4])))}
    for i = 5, count, 2 do
      local old = current[(i-3)/2]
      local previous = old and millis(old)
      if not previous or millis(ARGV[i+1]) >= previous then
        changed[#changed+1] = ARGV[i]
        changed[#changed+1] = ARGV[i+1]
      end
    end
    redis.call("HSET", key, unpack(changed))
  end
end
if ARGV[1] == "1" then
  local now = redis.call("TIME")
  marker = string.format("%.0f", now[1] * 1000 + math.floor(now[2] / 1000))
  redis.call("HSET", key, "@backfilled", marker)
end
redis.call("EXPIRE", key, ARGV[2])
if marker and string.match(marker, "^%d+$") then return 1 end
return 0
`

// arguments 按 mergeScript 的约定编码一次上报。重复出现的属性保留采样时间较大者，相等时取后出现的。
func arguments(u Update, complete bool) ([]any, error) {
	if err := validateIDs(u.TenantID, u.DeviceID); err != nil {
		return nil, err
	}
	const header = 4
	args := make([]any, header, header+2*len(u.Points))
	type sample struct {
		at       int64
		position int
	}
	kept := make(map[string]sample, len(u.Points))
	for _, p := range u.Points {
		if p.GetPropertyId() == "" || strings.Contains(p.GetPropertyId(), "@") ||
			!p.GetSampleTime().IsValid() || p.GetValue().GetValue() == nil {
			return nil, errorx.InvalidArgument("LATEST_INVALID_POINT", "属性标识、采样时间或取值无效")
		}
		at := p.SampleTime.AsTime().UnixMilli()
		value, err := proto.MarshalOptions{}.MarshalAppend(append(strconv.AppendInt(nil, at, 10), ':'), p.Value)
		if err != nil {
			return nil, errorx.InvalidArgument("LATEST_INVALID_POINT", "属性取值编码失败").WithCause(err)
		}
		s, repeated := kept[p.PropertyId]
		switch {
		case !repeated:
			kept[p.PropertyId] = sample{at: at, position: len(args) + 1}
			args = append(args, p.PropertyId, value)
		case at >= s.at:
			kept[p.PropertyId] = sample{at: at, position: s.position}
			args[s.position] = value
		}
	}
	first, last := int64(math.MaxInt64), int64(math.MinInt64)
	for _, s := range kept {
		first, last = min(first, s.at), max(last, s.at)
	}
	args[0], args[1], args[2], args[3] = complete, int64(ttl/time.Second), first, last
	return args, nil
}

// Probe 在设备所在分片执行真实写入。探测键单独过期，不会续期或改变设备数据。
func (w *Writer) Probe(ctx context.Context, tenantID, deviceID uuid.UUID) error {
	if w.clock != nil && w.clock.blocked.Load() {
		return ErrUnavailable
	}
	if err := validateIDs(tenantID, deviceID); err != nil {
		return err
	}
	key := keyPrefix + "probe:" + suffix(tenantID, deviceID)
	return writeError(w.client.Set(ctx, key, "1", 10*time.Second).Err())
}

func writeError(err error) error {
	if err == nil || errors.Is(err, context.Canceled) {
		return err
	}
	// 命令和参数均由本包固定。无服务端应答时按连接、连接池或超时故障处理。
	if reply, ok := errors.AsType[redis.Error](err); ok {
		message := strings.TrimPrefix(reply.Error(), "ERR ")
		code, _, _ := strings.Cut(message, " ")
		switch code {
		case "OOM", "READONLY", "LOADING", "MISCONF", "MASTERDOWN", "CLUSTERDOWN", "NOREPLICAS",
			"NOAUTH", "WRONGPASS", "NOPERM":
		default:
			// 脚本内的命令授权失败由 Valkey 包成 ERR，其余应答（如 WRONGTYPE）仅影响单个键。
			if !strings.Contains(message, "ACL failure in script") {
				return err
			}
		}
	}
	return ErrUnavailable.WithCause(err)
}
