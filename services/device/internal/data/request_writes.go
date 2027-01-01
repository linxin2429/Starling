package data

import (
	"context"

	"github.com/redis/go-redis/v9"
)

// ProtectRequestWrites 在创建共用客户端后、首次使用前安装。MaxRetries 只控制单节点重试，
// Cluster 另有重定向循环。SET NX 和限流脚本的结果未知时不重发，MOVED 和 ASK 仍由驱动处理。
func ProtectRequestWrites(client redis.UniversalClient) {
	client.AddHook(requestWriteHook{})
}

type requestWriteHook struct{}

type singleAttempt struct{ redis.Cmder }

func (singleAttempt) NoRetry() bool { return true }

func (requestWriteHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (requestWriteHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next // 仅批量读取会话使用流水线。
}

func (requestWriteHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		switch cmd.Name() {
		case "set", "eval", "evalsha":
			return next(ctx, singleAttempt{cmd})
		}
		return next(ctx, cmd)
	}
}
