package registry

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// ReleaseReaped 对已确认信封逐条执行与正常断开相同的代次检查，再按节点批量清理索引。
// 各设备跨槽，脚本只操作自己的单个会话键。第一步结果不确定时保留索引，下一轮按实际条目重新判定。
func (r *Registry) ReleaseReaped(ctx context.Context, node string, confirmed []biz.Session, stale []biz.Key,
) (int, error) {
	members := make([]any, 0, len(confirmed)+len(stale))
	for _, k := range stale {
		members = append(members, k.ClientID())
	}
	released := 0
	if len(confirmed) > 0 {
		cmds, err := r.releaseCommands(ctx, node, confirmed)
		if err != nil {
			return 0, err
		}
		for _, cmd := range cmds {
			owner, err := cmd.reply.Text()
			if err != nil {
				return 0, fmt.Errorf("registry: 读取回收结果: %w", err)
			}
			if owner == node {
				continue // 同节点已有新的代次，保留索引成员。
			}
			if owner == "" {
				released++
			}
			members = append(members, cmd.member)
		}
	}
	if len(members) > 0 {
		op, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
		defer cancel()
		if err := r.client.SRem(op, session.NodeSessionsKey(node), members...).Err(); err != nil {
			return 0, fmt.Errorf("registry: 清理回收索引: %w", err)
		}
	}
	return released, nil
}

type reapCommand struct {
	member string
	reply  *redis.Cmd
}

func (r *Registry) releaseCommands(ctx context.Context, node string, confirmed []biz.Session) ([]reapCommand, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	pipe := r.client.Pipeline()
	cmds := make([]reapCommand, len(confirmed))
	for i := range confirmed {
		s := &confirmed[i]
		if s.Node != node || s.Epoch <= 0 {
			return nil, errors.New("registry: 回收节点或代次不匹配")
		}
		cmds[i] = reapCommand{
			member: s.ClientID(),
			reply:  pipe.Eval(ctx, releaseScript, []string{key(s.Key)}, s.Epoch, s.Node),
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("registry: 回收会话: %w", err)
	}
	return cmds, nil
}
