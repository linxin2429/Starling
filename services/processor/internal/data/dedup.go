package data

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// Window 实现租户、设备与接收时间分桶的设备重发窗口。
type Window struct {
	client  redis.UniversalClient
	clock   clock.Clock
	circuit *Circuit
}

// NewWindow 与会话只读端口共用进程级的 Valkey 熔断器。
func NewWindow(c redis.UniversalClient, clk clock.Clock, breaker *Circuit) *Window {
	return &Window{client: c, clock: clk, circuit: breaker}
}

func prefix(k biz.DedupKey) string {
	return "iot:proc:dd:" + idgen.Compact(k.TenantID) + ":{" + idgen.Compact(k.DeviceID) + "}:"
}

type lookupCommand struct {
	index int
	cmd   *redis.StringCmd
}

// Lookup 按接收时刻查询前后最多五个分桶。即使 pipeline 第一条错误为 redis.Nil 也要检查各条结果。
func (w *Window) Lookup(ctx context.Context, keys []biz.DedupKey) (hits []biz.DedupHit, err error) {
	done, err := w.circuit.allow()
	if err != nil {
		return nil, err
	}
	defer func() { done(err) }()
	hits = make([]biz.DedupHit, len(keys))
	pipe := w.client.Pipeline()
	bucket := w.clock.Now().Unix() / 300
	queries := make([]lookupCommand, 0, len(keys)*3)
	for i, k := range keys {
		base := prefix(k)
		for b := k.Bucket - 2; b <= min(bucket, k.Bucket+2); b++ {
			cmd := pipe.HGet(ctx, base+strconv.FormatInt(b, 10), string(k.Digest[:]))
			queries = append(queries, lookupCommand{i, cmd})
		}
	}
	if _, execErr := pipe.Exec(ctx); execErr != nil && !cache.IsNil(execErr) {
		return nil, cache.MapError(execErr)
	}
	for _, q := range queries {
		value, readErr := q.cmd.Result()
		if cache.IsNil(readErr) {
			continue
		}
		if readErr != nil {
			return nil, cache.MapError(readErr)
		}
		if !hits[q.index].Found {
			hit, parseErr := parseRecord(value, keys[q.index])
			if parseErr != nil {
				return nil, parseErr
			}
			hits[q.index] = hit
		}
	}
	return hits, nil
}

func parseRecord(value string, key biz.DedupKey) (biz.DedupHit, error) {
	n := len(value) - 2
	if n < 3 || n > 4 {
		return biz.DedupHit{}, errors.New("processor: 去重记录长度不合法")
	}
	code, err := strconv.ParseUint(value[:n], 10, 16)
	if err != nil {
		return biz.DedupHit{}, errors.New("processor: 去重记录设备码不合法")
	}
	return biz.DedupHit{Found: true, Own: value[n:] == string(key.Source[:]), Code: alink.Code(code)}, nil
}

// Record 只写入首次结论，命中已有键也延长十五分钟的有效期。
func (w *Window) Record(ctx context.Context, entries []biz.DedupEntry) error {
	done, err := w.circuit.allow()
	if err != nil {
		return err
	}
	pipe := w.client.Pipeline()
	for _, row := range entries {
		k := row.Key
		name := prefix(k) + strconv.FormatInt(k.Bucket, 10)
		value := strconv.Itoa(int(row.Code)) + string(k.Source[:])
		pipe.HSetNX(ctx, name, string(k.Digest[:]), value)
		pipe.Expire(ctx, name, 15*time.Minute)
	}
	_, err = pipe.Exec(ctx)
	done(err)
	if err != nil {
		return cache.MapError(err)
	}
	return nil
}
