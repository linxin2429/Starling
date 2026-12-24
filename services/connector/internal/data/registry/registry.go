// Package registry 实现 connector 独占的 Valkey 状态。所有脚本只访问同一槽内的键。
package registry

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// Registry 持有普通连接与使用额外读超时的持久化连接。生命周期由装配层管理。
type Registry struct {
	client, durable *cache.Client
	reader          *session.Reader
	clock           clock.Clock
	cfg             conf.Registry
	generation      [cache.SlotCount]atomic.Pointer[biz.Generation]
}

// New 创建注册表。服务就绪前须调用 LoadGenerations。
func New(client, durable *cache.Client, cfg conf.Registry, clk clock.Clock) *Registry {
	return &Registry{
		client: client, durable: durable, reader: session.NewReaderWithClock(client, clk),
		clock: clk, cfg: cfg,
	}
}

func key(k biz.Key) string { return session.Key(k.ProductKey, k.DeviceName) }
func watermarkKey(d biz.Device) string {
	return key(d.Key) + ":wm:" + idgen.Compact(d.TenantID) + ":" + idgen.Compact(d.DeviceID)
}
func generationKey(slot int) string { return "iot:sess:gen:{" + cache.SlotTag(slot) + "}" }

func (r *Registry) master(ctx context.Context, k string) (*redis.Client, error) {
	if cluster, ok := r.durable.UniversalClient.(*redis.ClusterClient); ok {
		m, err := cluster.MasterForKey(ctx, k)
		if err != nil {
			return nil, fmt.Errorf("registry: 定位 slot %d: %w", cache.Slot(k), err)
		}
		return m, nil
	}
	c, ok := r.durable.UniversalClient.(*redis.Client)
	if !ok {
		return nil, errors.New("registry: 无法固定 Valkey 主节点连接")
	}
	return c, nil
}

// ErrDurability 表示写入已发送，但未达到要求的落盘副本数。
var ErrDurability = errors.New("registry: WAITAOF 落盘副本数不足")

func (r *Registry) persist(ctx context.Context, k, script string, keys []string, args ...any) (*redis.Cmd, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout+r.cfg.WaitAOFTimeout)
	defer cancel()
	node, err := r.master(ctx, k)
	if err != nil {
		return nil, err
	}
	pipe := node.Pipeline()
	result := pipe.Eval(ctx, script, keys, args...)
	if err := r.commit(ctx, pipe); err != nil {
		return nil, err
	}
	return result, nil
}

// WAITAOF 只等待本连接之前的写入。单次写与其在同一批发送，批量操作由调用方固定连接。
func (r *Registry) commit(ctx context.Context, pipe redis.Pipeliner) error {
	wait := pipe.Do(ctx, "WAITAOF", 1, r.cfg.WaitReplicas, r.cfg.WaitAOFTimeout.Milliseconds())
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("registry: 持久化写入: %w", err)
	}
	counts, err := wait.Int64Slice()
	if err != nil {
		return fmt.Errorf("registry: WAITAOF 返回: %w", err)
	}
	if len(counts) != 2 || counts[0] < 1 || counts[1] < int64(r.cfg.WaitReplicas) {
		return fmt.Errorf("%w: %v，要求 1 和 %d", ErrDurability, counts, r.cfg.WaitReplicas)
	}
	return nil
}

// Generation 取本节点最后一次看见当前代号的起始时间。调用者在回源前截取，作为本次登记条件。
func (r *Registry) Generation(k biz.Key) biz.Generation {
	if v := r.generation[cache.Slot(key(k))].Load(); v != nil {
		return *v
	}
	return biz.Generation{}
}

// LoadGenerations 在就绪前读取全部代标记。仅初始化缺失项，不会覆盖其他节点的改写。
func (r *Registry) LoadGenerations(ctx context.Context) error { return r.writeGenerations(ctx, false) }

// ResetGenerations 使集群内所有旧认证上下文失效。消费缺口和人工修复走同一条路径。
func (r *Registry) ResetGenerations(ctx context.Context) error { return r.writeGenerations(ctx, true) }

func (r *Registry) writeGenerations(ctx context.Context, reset bool) error {
	groups := make(map[*redis.Client][]int)
	for i := range cache.SlotCount {
		node, err := r.master(ctx, generationKey(i))
		if err != nil {
			return err
		}
		groups[node] = append(groups[node], i)
	}
	for node, slots := range groups {
		if err := r.writeGroup(ctx, node, slots, reset); err != nil {
			return err
		}
	}
	return nil
}

const loadGeneration = `local v=redis.call('GET',KEYS[1])
if v then return v end
redis.call('SET',KEYS[1],ARGV[1],'NX')
return ARGV[1]`

// 每个主节点只占用一条固定连接。分批读写避免单个大 pipeline 占满套接字，
// 同一连接上的最后一次 WAITAOF 覆盖前面所有批次，失败时不更新本地观测时间。
func (r *Registry) writeGroup(ctx context.Context, node *redis.Client, slots []int, reset bool) (err error) {
	conn := node.Conn()
	defer func() { err = errors.Join(err, conn.Close()) }()
	tokens := make([]string, len(slots))
	start := 0
	for batch := range slices.Chunk(slots, 512) {
		end := start + len(batch)
		if err := writeBatch(ctx, conn, batch, tokens[start:end], reset); err != nil {
			return err
		}
		start = end
	}
	if err := r.commit(ctx, conn.Pipeline()); err != nil {
		return err
	}
	now := r.clock.Now()
	for i, slot := range slots {
		r.generation[slot].Store(&biz.Generation{Token: tokens[i], Since: now})
	}
	return nil
}

func writeBatch(ctx context.Context, conn *redis.Conn, slots []int, tokens []string, reset bool) error {
	pipe := conn.Pipeline()
	reads := make([]*redis.Cmd, len(slots))
	for i, slot := range slots {
		k := generationKey(slot)
		tokens[i] = idgen.Compact(idgen.New())
		if reset {
			pipe.Set(ctx, k, tokens[i], 0)
		} else {
			reads[i] = pipe.Eval(ctx, loadGeneration, []string{k}, tokens[i])
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("registry: 写入代标记: %w", err)
	}
	if reset {
		return nil
	}
	for i, cmd := range reads {
		value, err := cmd.Text()
		if err != nil {
			return fmt.Errorf("registry: 读取 slot %d 代标记: %w", slots[i], err)
		}
		if _, err = idgen.FromCompact(value); err != nil {
			return fmt.Errorf("registry: slot %d 代标记无效: %w", slots[i], err)
		}
		tokens[i] = value
	}
	return nil
}
