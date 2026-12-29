package session

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
)

// ErrNotFound 表示设备没有登记会话。Valkey 故障、损坏的会话均不属于此类。
var ErrNotFound = errors.New("session: 未登记会话")

// DeviceKey 标识一个已校验的设备路由键。
type DeviceKey struct {
	ProductKey string
	DeviceName string
}

// Lookup 是一次批量查询中的单条结果。仅 Err 为 nil 时 Found 才能表明会话是否存在。
type Lookup struct {
	Session Session
	Found   bool
	Err     error
}

// Reader 只使用 Valkey 读命令，客户端生命周期由调用者管理。
type Reader struct {
	client *cache.Client
	clock  clock.Clock
}

// NewReader 创建使用系统时钟的会话读取器。
func NewReader(c *cache.Client) *Reader {
	return NewReaderWithClock(c, clock.Real())
}

// NewReaderWithClock 创建使用指定时钟判断节点租约的会话读取器。
func NewReaderWithClock(c *cache.Client, clk clock.Clock) *Reader {
	return &Reader{client: c, clock: clk}
}

// Lookup 单次读取设备会话，缺失时返回 ErrNotFound。调用方须以 Session.Matches 复核归属。
func (r *Reader) Lookup(ctx context.Context, productKey, deviceName string) (Session, error) {
	fields, err := r.client.HGetAll(ctx, Key(productKey, deviceName)).Result()
	if err != nil {
		return Session{}, fmt.Errorf("session: 读取会话: %w", cache.MapError(err))
	}
	if len(fields) == 0 {
		return Session{}, ErrNotFound
	}
	return (DeviceKey{ProductKey: productKey, DeviceName: deviceName}).Decode(fields)
}

// LookupMany 以非事务 pipeline 批量读取，结果与请求同序。缺失的会话返回 Found=false。
// pipeline 失败时不返回结果。若只有部分条目损坏，同时返回批次错误和逐项 Err，
// 以便回收者跳过损坏条目、保留其索引并继续处理其他条目。
func (r *Reader) LookupMany(ctx context.Context, keys []DeviceKey) ([]Lookup, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	pipe := r.client.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(keys))
	for i, key := range keys {
		cmds[i] = pipe.HGetAll(ctx, Key(key.ProductKey, key.DeviceName))
	}
	if _, err := pipe.Exec(ctx); err != nil && !redis.HasErrorPrefix(err, "WRONGTYPE") {
		return nil, fmt.Errorf("session: 批量读取会话: %w", cache.MapError(err))
	}

	results := make([]Lookup, len(cmds))
	var first error
	for i, cmd := range cmds {
		fields, err := cmd.Result()
		switch {
		case err != nil && redis.HasErrorPrefix(err, "WRONGTYPE"):
			// 只有这个键受损，不能因为它阻断同批其他设备的会话回收。
			err = fmt.Errorf("%w: %w", ErrInvalidSession, cache.MapError(err))
		case err != nil:
			return nil, fmt.Errorf("session: 批量读取会话: %w", cache.MapError(err))
		case len(fields) == 0:
			continue
		default:
			results[i].Session, err = keys[i].Decode(fields)
		}
		results[i].Found, results[i].Err = err == nil, err
		if err != nil && first == nil {
			first = fmt.Errorf("session: 条目 %d: %w", i, err)
		}
	}
	return results, first
}

// Nodes 返回索引中租约尚未过期的节点。节点续约与会话变更可能发生在读取之后。
func (r *Reader) Nodes(ctx context.Context) ([]string, error) {
	nodes, err := r.client.ZRangeByScore(ctx, NodeIndexKey(), &redis.ZRangeBy{
		Min: "(" + strconv.FormatInt(r.clock.Now().UnixMilli(), 10), Max: "+inf",
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("session: 读取节点索引: %w", cache.MapError(err))
	}
	for _, node := range nodes {
		if !nodePattern.MatchString(node) {
			return nil, fmt.Errorf("session: 节点索引包含非法节点名")
		}
	}
	return nodes, nil
}
