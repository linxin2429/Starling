package data

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

const (
	membersKey = "iot:sch:members"
	indexTTL   = time.Minute
	memberTTL  = 6 * time.Second
)

// NearIndex 保存两秒内的唤醒提示和短期副本名单。两个集合都允许丢失。
type NearIndex struct {
	client   *cache.Client
	clock    clock.Clock
	instance string
}

// NewNearIndex 使用 scheduler 专属的 Valkey 客户端，所有操作限时且不重试。
func NewNearIndex(c *cache.Client, clk clock.Clock, instance string) *NearIndex {
	return &NearIndex{client: c, clock: clk, instance: instance}
}

func shardKey(shard int) string { return fmt.Sprintf("iot:sch:{%02d}:due", shard) }

func millis(t time.Time) string { return strconv.FormatInt(t.UnixMilli(), 10) }

// Add 对每个分片合并 ZADD，通过同一次流水线写入并续期。
func (v *NearIndex) Add(ctx context.Context, es []biz.NearEntry) error {
	groups := make(map[int][]redis.Z)
	for _, e := range es {
		member := idgen.Compact(e.TenantID) + ":" + idgen.Compact(e.ID)
		groups[e.Shard] = append(groups[e.Shard], redis.Z{Score: float64(e.DueAt.UnixMilli()), Member: member})
	}
	ctx, cancel := context.WithTimeout(ctx, conf.CacheTimeout)
	defer cancel()
	pipe := v.client.Pipeline()
	for shard, members := range groups {
		key := shardKey(shard)
		pipe.ZAdd(ctx, key, members...)
		pipe.Expire(ctx, key, indexTTL)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("scheduler: 写近端提示: %w", err)
	}
	return nil
}

// Due 每个分片只探测是否有到期提示，不依赖缓存中的成员重建定时器。
func (v *NearIndex) Due(ctx context.Context, shards []int, now time.Time) ([]int, error) {
	ctx, cancel := context.WithTimeout(ctx, conf.CacheTimeout)
	defer cancel()
	pipe := v.client.Pipeline()
	cmds := make([]*redis.StringSliceCmd, len(shards))
	bounds := &redis.ZRangeBy{Min: "-inf", Max: millis(now), Count: 1}
	for i, shard := range shards {
		cmds[i] = pipe.ZRangeByScore(ctx, shardKey(shard), bounds)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("scheduler: 探测近端提示: %w", err)
	}
	var due []int
	for i, shard := range shards {
		if len(cmds[i].Val()) > 0 {
			due = append(due, shard)
		}
	}
	return due, nil
}

// Trim 清除成功扫描的截止时间之前的提示，保留同一毫秒内刚登记的新定时器。
func (v *NearIndex) Trim(ctx context.Context, shard int, cutoff time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, conf.CacheTimeout)
	defer cancel()
	if err := v.client.ZRemRangeByScore(ctx, shardKey(shard), "-inf", "("+millis(cutoff)).Err(); err != nil {
		return fmt.Errorf("scheduler: 清理近端提示: %w", err)
	}
	return nil
}

// Refresh 只在本副本有投递能力时续期，过滤可能残留的到期记录。
func (v *NearIndex) Refresh(ctx context.Context, available bool) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, conf.CacheTimeout)
	defer cancel()
	now := v.clock.Now()
	pipe := v.client.Pipeline()
	if available {
		pipe.ZAdd(ctx, membersKey, redis.Z{Score: float64(now.Add(memberTTL).UnixMilli()), Member: v.instance})
	} else {
		pipe.ZRem(ctx, membersKey, v.instance)
	}
	pipe.ZRemRangeByScore(ctx, membersKey, "-inf", millis(now))
	pipe.Expire(ctx, membersKey, indexTTL)
	members := pipe.ZRangeByScore(ctx, membersKey, &redis.ZRangeBy{Min: "(" + millis(now), Max: "+inf"})
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("scheduler: 更新副本名单: %w", err)
	}
	return members.Val(), nil
}
