package conf

import (
	"errors"
	"regexp"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/mq"
)

// IngestConfig 绑定不可变切换清单与计划维护身份。脚本池只列出真实消耗 SCRIPT_RETRY 的池。
type IngestConfig struct {
	SourceEpoch        string    `koanf:"source_epoch"`
	BlockSize          int64     `koanf:"block_size"`
	ScriptPools        []string  `koanf:"script_pools"`
	BaselinePath       string    `koanf:"baseline_path"`
	GuardRecoveryPath  string    `koanf:"guard_recovery_path"`
	Replicas           int       `koanf:"replicas"`
	PlanMaintainerNATS mq.Config `koanf:"plan_maintainer_nats"`
}

func (c IngestConfig) validate(proof string, prod bool) error {
	if !prod && c.SourceEpoch == "" && proof == "" && c.BaselinePath == "" {
		return nil
	}
	if !epochID(c.SourceEpoch) || !epochID(proof) || c.BaselinePath == "" || c.BlockSize <= 0 {
		return errors.New("writer.ingest 的 source_epoch、baseline_path、block_size 及 latest.proof_epoch 须同时有效")
	}
	if c.Replicas != 0 && c.Replicas != 3 && (prod || c.Replicas != 1) {
		return errors.New("writer.ingest.replicas 须与集群副本数一致")
	}
	if err := c.validatePools(); err != nil {
		return err
	}
	return validateMaintainer(c.PlanMaintainerNATS)
}

func validateMaintainer(m mq.Config) error {
	if m.User != "ingest-plan-maintainer" || m.Password == "" || m.NKeySeed != "" || m.CredsPath != "" {
		return errors.New("writer.ingest.plan_maintainer_nats 需要独立的维护账号")
	}
	return m.Validate()
}

func (c IngestConfig) validatePools() error {
	if len(c.ScriptPools) == 0 {
		return errors.New("writer.ingest.script_pools 不能为空")
	}
	seen := make(map[string]bool)
	pool := regexp.MustCompile(`^[a-z0-9_-]{1,32}$`)
	for _, p := range c.ScriptPools {
		if !pool.MatchString(p) || seen[p] {
			return errors.New("writer.ingest.script_pools 非法或重复")
		}
		seen[p] = true
	}
	return nil
}

func epochID(raw string) bool {
	id, err := uuid.Parse(raw)
	return err == nil && id.Version() == 7 && id.Variant() == uuid.RFC4122 && id.String() == raw
}
