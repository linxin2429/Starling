package biz

import (
	"errors"

	"github.com/linxin2429/Starling/pkg/errorx"
)

var (
	// ErrClockSkew 表示节点与应用主库的偏差已超过允许参与分片竞争的范围。
	ErrClockSkew = errors.New("scheduler: 节点与主库时钟偏差过大")
	// ErrConcurrentCreate 在同一身份被其他事务抢先创建时触发整组重试。
	ErrConcurrentCreate = errors.New("scheduler: 并发创建定时器")
	// ErrUnavailable 表示无法确认写入结果，调用方可在截止时间内重试。
	ErrUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "定时调度暂不可用")
)
