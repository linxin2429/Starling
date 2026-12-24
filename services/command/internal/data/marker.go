package data

import (
	"context"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

const markerBatch = 512

func markerKey(slot int) string { return "iot:cq:gen:{" + cache.SlotTag(slot) + "}" }

const checkQueue = `
if redis.call("EXISTS", KEYS[1]) == 1 then return 1 end
local marker = redis.call("GET", KEYS[2]) or ""
if string.sub(marker, 1, 6) == "ready:" then return 0 end
return 1`

// NeedsResend 在同一个键槽中同时判断索引和标记，避免丢失队列后错过上线。
func (q *Queue) NeedsResend(ctx context.Context, device biz.Key) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	key := queueKey(device)
	n, err := q.client.Eval(ctx, checkQueue, []string{key, markerKey(cache.Slot(key))}).Int64()
	return n == 1, cache.MapError(err)
}

// Unready 分批读取所有队列代标记。管道返回首个错误，需逐项区分缺失与故障。
func (q *Queue) Unready(ctx context.Context) ([]int, error) {
	var slots []int
	for first := 0; first < cache.SlotCount; first += markerBatch {
		part, err := q.check(ctx, first, min(first+markerBatch, cache.SlotCount))
		if err != nil {
			return nil, err
		}
		slots = append(slots, part...)
	}
	return slots, nil
}

func (q *Queue) check(ctx context.Context, first, end int) ([]int, error) {
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	p := q.client.Pipeline()
	cmds := make([]*redis.StringCmd, 0, end-first)
	for slot := first; slot < end; slot++ {
		cmds = append(cmds, p.Get(ctx, markerKey(slot)))
	}
	if _, err := p.Exec(ctx); err != nil && !cache.IsNil(err) {
		return nil, cache.MapError(err)
	}
	var slots []int
	for i, cmd := range cmds {
		value, err := cmd.Result()
		if err != nil && !cache.IsNil(err) {
			return nil, cache.MapError(err)
		}
		if !strings.HasPrefix(value, "ready:") {
			slots = append(slots, first+i)
		}
	}
	return slots, nil
}

const readyMarker = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
    redis.call('SET', KEYS[1], ARGV[2])
    return 1
end
return 0`

// Mark 只有同一轮留下的重建标记才能被置为 ready。
func (q *Queue) Mark(ctx context.Context, slots []int, generation uuid.UUID, ready bool) error {
	for part := range slices.Chunk(slots, markerBatch) {
		if err := q.markBatch(ctx, part, generation.String(), ready); err != nil {
			return err
		}
	}
	return nil
}

func (q *Queue) markBatch(ctx context.Context, slots []int, generation string, ready bool) error {
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	p := q.client.Pipeline()
	for _, slot := range slots {
		key := markerKey(slot)
		if ready {
			p.Eval(ctx, readyMarker, []string{key}, "rebuilding:"+generation, "ready:"+generation)
		} else {
			p.Set(ctx, key, "rebuilding:"+generation, 0)
		}
	}
	_, err := p.Exec(ctx)
	return cache.MapError(err)
}
