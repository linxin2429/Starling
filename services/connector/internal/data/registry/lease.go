package registry

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

var (
	//go:embed lua/renew.lua
	renewScript string
	//go:embed lua/tombstone.lua
	tombstoneScript string
)

func leaseKey(node string) string { return "iot:node:" + node }

// Renew 先续租再无条件更新索引，丢失的索引也会恢复。返回租约分片的签发时刻（毫秒），调用方在下次续租时传回，
// 首次传 0。返回 0 且没有错误时，表明已被回收，或租约缺失且距上次签发过久，该节点 ID 不能再用。
// 租约已写入而索引失败时，同时返回签发时刻和错误。
func (r *Registry) Renew(ctx context.Context, node string, start time.Time, issued int64, ttl time.Duration,
) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	now := r.clock.Now()
	issued, err := r.writeOnce(ctx, "eval", renewScript, 1, leaseKey(node),
		fmt.Sprintf("alive:%d", start.UnixMilli()), ttl.Milliseconds(), issued).Int64()
	if err != nil {
		return 0, fmt.Errorf("registry: 租约写入: %w", err)
	}
	if issued == 0 {
		return 0, nil
	}
	if err := r.writeOnce(ctx, "zadd", session.NodeIndexKey(), now.Add(ttl).UnixMilli(), node).Err(); err != nil {
		return issued, fmt.Errorf("registry: 更新租约索引: %w", err)
	}
	return issued, nil
}

// Retire 在本节点所有信封确认、会话清理完成后撤销索引与租约，保留回收者写入的墓碑。
func (r *Registry) Retire(ctx context.Context, node string) error {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	const script = "if redis.call('GET',KEYS[1])=='reaped' then return 0 end redis.call('DEL',KEYS[1]) return 1"
	owner, err := r.client.Eval(ctx, script, []string{leaseKey(node)}).Int()
	if err != nil {
		return fmt.Errorf("registry: 撤销租约: %w", err)
	}
	if owner == 0 {
		// 回收者已接管索引。延迟退出的旧进程不得清空其尚未补发的成员。
		return nil
	}
	if err := r.client.Del(ctx, session.NodeSessionsKey(node)).Err(); err != nil {
		return fmt.Errorf("registry: 清理节点会话集合: %w", err)
	}
	return r.removeNode(ctx, node)
}

// Observe 先读节点索引，再读取每个独立租约。逐键错误单独标注，不能用于判定租约已消失。
func (r *Registry) Observe(ctx context.Context) ([]biz.Lease, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	rows, err := r.client.ZRangeWithScores(ctx, session.NodeIndexKey(), 0, -1).Result()
	if err != nil {
		return nil, fmt.Errorf("registry: 观测索引: %w", err)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	leases := make([]biz.Lease, len(rows))
	pipe := r.client.Pipeline()
	cmds := make([]*redis.StringCmd, len(rows))
	for i, row := range rows {
		node, ok := row.Member.(string)
		if !ok || node == "" || strings.ContainsAny(node, ":{}") {
			return nil, errors.New("registry: 租约索引损坏")
		}
		leases[i] = biz.Lease{Node: node, Expires: time.UnixMilli(int64(row.Score)).UTC()}
		cmds[i] = pipe.Get(ctx, leaseKey(node))
	}
	// Exec 只返回第一个错误。逐项检查以保留其他节点连续观测的起点。
	_, execErr := pipe.Exec(ctx)
	for i, cmd := range cmds {
		value, err := cmd.Result()
		switch {
		case errors.Is(err, redis.Nil):
		case err != nil:
			leases[i].Err = err
		case value == "" && execErr != nil:
			leases[i].Err = execErr
		case value == "reaped":
			leases[i].Reaped = true
		default:
			leases[i].Alive = true
		}
	}
	return leases, nil
}

// Tombstone 判定和写墓碑在同一脚本执行，以免回收已恢复续租的节点。只有达到要求的副本数落盘后才返回 true，
// 换主因此不会丢失墓碑。已有墓碑可能是上一次没有得到确认的写入，同样重写并等待确认。
func (r *Registry) Tombstone(ctx context.Context, node string) (bool, error) {
	k := leaseKey(node)
	cmd, err := r.persist(ctx, k, tombstoneScript, []string{k})
	if err != nil {
		return false, fmt.Errorf("registry: 写节点墓碑: %w", err)
	}
	n, err := cmd.Int()
	if err != nil {
		return false, fmt.Errorf("registry: 墓碑返回: %w", err)
	}
	return n == 1, nil
}

// Scan 获取故障节点会话的一批 ClientId 和下一次游标。
func (r *Registry) Scan(ctx context.Context, node string, cursor uint64) ([]string, uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	members, next, err := r.client.SScan(ctx, session.NodeSessionsKey(node), cursor, "", 500).Result()
	if err != nil {
		return nil, 0, fmt.Errorf("registry: 扫描会话索引: %w", err)
	}
	return members, next, nil
}

// FinishReaping 仅在集合为空时移除节点索引。空集合已由 Valkey 自动删除。
func (r *Registry) FinishReaping(ctx context.Context, node string) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	n, err := r.client.SCard(ctx, session.NodeSessionsKey(node)).Result()
	if err != nil {
		return 0, fmt.Errorf("registry: 检查回收进度: %w", err)
	}
	if n > 0 {
		return n, nil
	}
	return 0, r.removeNode(ctx, node)
}

func (r *Registry) removeNode(ctx context.Context, node string) error {
	if err := r.client.ZRem(ctx, session.NodeIndexKey(), node).Err(); err != nil {
		return fmt.Errorf("registry: 删除节点索引: %w", err)
	}
	return nil
}
