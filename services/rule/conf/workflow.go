package conf

import (
	"errors"
	"time"
)

// Workflow 限制正式运行的后台工作量和受控归档补偿，不能更改已发布的业务期限。
type Workflow struct {
	PollInterval         time.Duration `koanf:"poll_interval"`
	Actions              int           `koanf:"actions"`
	Commands             int           `koanf:"commands"`
	Scripts              int           `koanf:"scripts"`
	Receipts             int           `koanf:"receipts"`
	Schedulers           int           `koanf:"schedulers"`
	ArchiveBatch         int           `koanf:"archive_batch"`
	ArchiveReservedBytes int64         `koanf:"archive_reserved_bytes"`
	ArchiveRPCPerSecond  int           `koanf:"archive_rpc_per_second"`
	ArchiveReplayPolicy  int64         `koanf:"archive_replay_policy"`
}

func defaultWorkflow() Workflow {
	return Workflow{
		PollInterval: 100 * time.Millisecond, Actions: 32, Commands: 8, Scripts: 8,
		Receipts: 8, Schedulers: 8, ArchiveBatch: 100, ArchiveRPCPerSecond: 4, ArchiveReservedBytes: 20 << 30,
	}
}

func (w Workflow) validate() error {
	if w.PollInterval < 10*time.Millisecond || w.PollInterval > time.Second {
		return errors.New("workflow.poll_interval 须在 10 毫秒至 1 秒内")
	}
	for _, limit := range []int{w.Actions, w.Commands, w.Scripts, w.Receipts, w.Schedulers} {
		if limit < 1 || limit > 32 {
			return errors.New("workflow 工作池容量须在 1 至 32 之间")
		}
	}
	if w.ArchiveRPCPerSecond < 1 || w.ArchiveRPCPerSecond > 40 ||
		w.ArchiveReservedBytes < 1 || w.ArchiveReservedBytes > 1<<53-1 {
		return errors.New("workflow 归档查证限额须在 1 至 40 次每秒之间，预留字节须为可精确表示的正整数")
	}
	if w.ArchiveReplayPolicy < 0 || w.ArchiveBatch < 1 || w.ArchiveBatch > 100 {
		return errors.New("workflow 归档批量须在 1 至 100 之间，补偿修订须非负")
	}
	return nil
}
