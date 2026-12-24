// Package latest 维护设备属性最新值。只有 data-writer 写入，data-api 和规则服务只读。
package latest

import (
	"context"
	"errors"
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
	client *cache.Client
	merge  *redis.Script
}

// NewWriter 构造最新值写入器。
func NewWriter(c *cache.Client) *Writer {
	return &Writer{client: c, merge: redis.NewScript(mergeScript)}
}

// Apply 按采样时间合并属性（相等时覆盖），续期 30 天并返回该键是否已经回填。
func (w *Writer) Apply(
	ctx context.Context, tenantID, deviceID uuid.UUID, points []*eventv1.PropertyPoint,
) (bool, error) {
	return w.write(ctx, tenantID, deviceID, points, false)
}

// MarkBackfilled 合并全部未过期时序库的最新值后写回填标记。points 为空表示已经确认没有历史数据。
// 调用方须等到触发回填的上报已写入 TDengine，且所有应查的库均已成功读取后才调用。
func (w *Writer) MarkBackfilled(
	ctx context.Context, tenantID, deviceID uuid.UUID, points []*eventv1.PropertyPoint,
) error {
	_, err := w.write(ctx, tenantID, deviceID, points, true)
	return err
}

// mergeScript 的参数为完成回填标志、有效期秒数、若干对属性名与值。
// 用第一个冒号前的十进制毫秒数比较，后续 protobuf 原样透传。合法 Timestamp 的毫秒数均在 Lua 精确整数范围内。
// 在同一段 Lua 中完成比较、更新、设置标记与续期，防止较晚提交的回填覆盖更新的上报。
const mergeScript = `
local key = KEYS[1]
local function millis(value)
  local timestamp = string.match(value, "^(-?%d+):")
  return tonumber(timestamp)
end
for i = 3, #ARGV, 2 do
  local field, value = ARGV[i], ARGV[i+1]
  local old = redis.call("HGET", key, field)
  local previous = old and millis(old)
  if not previous or millis(value) >= previous then
    redis.call("HSET", key, field, value)
  end
end
if ARGV[1] == "1" then
  local now = redis.call("TIME")
  local ms = now[1] * 1000 + math.floor(now[2] / 1000)
  redis.call("HSET", key, "@backfilled", string.format("%.0f", ms))
end
redis.call("EXPIRE", key, ARGV[2])
local marker = redis.call("HGET", key, "@backfilled")
if marker and string.match(marker, "^%d+$") then return 1 end
return 0
`

func (w *Writer) write(
	ctx context.Context, tenantID, deviceID uuid.UUID, points []*eventv1.PropertyPoint, complete bool,
) (bool, error) {
	if err := validateIDs(tenantID, deviceID); err != nil {
		return false, err
	}
	args := make([]any, 0, 2+2*len(points))
	args = append(args, complete, int64(ttl/time.Second))
	for _, p := range points {
		if p.GetPropertyId() == "" || strings.Contains(p.GetPropertyId(), "@") ||
			!p.GetSampleTime().IsValid() || p.GetValue().GetValue() == nil {
			return false, errorx.InvalidArgument("LATEST_INVALID_POINT", "属性标识、采样时间或取值无效")
		}
		buf := strconv.AppendInt(nil, p.SampleTime.AsTime().UnixMilli(), 10)
		value, err := proto.MarshalOptions{}.MarshalAppend(append(buf, ':'), p.Value)
		if err != nil {
			return false, errorx.InvalidArgument("LATEST_INVALID_POINT", "属性取值编码失败").WithCause(err)
		}
		args = append(args, p.PropertyId, value)
	}
	result, err := w.merge.Run(ctx, w.client, []string{Key(tenantID, deviceID)}, args...).Int()
	return result == 1, writeError(err)
}

// Probe 在设备所在分片执行真实写入。探测键单独过期，不会续期或改变设备数据。
func (w *Writer) Probe(ctx context.Context, tenantID, deviceID uuid.UUID) error {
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
