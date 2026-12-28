package conf

import (
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/mq"
)

// Recovery 为独立的离线恢复配置。审批公钥仅由运维配置提供，命令行不接收公钥或私钥。
type Recovery struct {
	App      app.Config    `koanf:"app"`
	Migrate  MigrateConfig `koanf:"migrate"`
	Recovery struct {
		Approvers    map[string]string `koanf:"approvers"`
		BaselinePath string            `koanf:"baseline_path"`
		ScriptPools  []string          `koanf:"script_pools"`
		Replicas     int               `koanf:"replicas"`
		NATS         mq.Config         `koanf:"nats"`
	} `koanf:"recovery"`
}

// IsProd 允许配置加载器在生产模式检查敏感参数。
func (c Recovery) IsProd() bool { return c.App.IsProd() }

// Keys 只接受两位以上独立人员的原始 Ed25519 公钥。拒绝多名同钥。
func (c Recovery) Keys() (map[uuid.UUID]ed25519.PublicKey, error) {
	out := make(map[uuid.UUID]ed25519.PublicKey)
	seen := make(map[string]bool)
	for id, encoded := range c.Recovery.Approvers {
		raw, err := base64.StdEncoding.Strict().DecodeString(encoded)
		if !epochID(id) || err != nil || len(raw) != ed25519.PublicKeySize || seen[string(raw)] {
			return nil, errors.New("recovery.approvers 需要不同的审批人 ID 与 Ed25519 公钥")
		}
		seen[string(raw)] = true
		out[uuid.MustParse(id)] = ed25519.PublicKey(raw)
	}
	if len(out) < 2 {
		return nil, errors.New("recovery.approvers 至少登记两名审批人")
	}
	return out, nil
}

// Validate 无法连接旧消息系统时仍可在主库执行永久封存。
func (c Recovery) Validate() error {
	_, err := c.Keys()
	return errors.Join(err, Migration{App: c.App, Migrate: c.Migrate}.Validate())
}

// ValidateSource 其余操作必须连接离线只读账号，且指定完整的当前或目标代清单。
func (c Recovery) ValidateSource() error {
	r := c.Recovery
	if r.BaselinePath == "" || (r.Replicas != 3 && (r.Replicas != 1 || c.IsProd())) ||
		!recoveryIdentity(r.NATS) {
		return errors.New("恢复核实需要基线、副本数和独立的 ingest-recovery 只读凭据")
	}
	return errors.Join(r.NATS.Validate(), IngestConfig{ScriptPools: r.ScriptPools}.validatePools())
}

func recoveryIdentity(c mq.Config) bool {
	if c.Token != "" || c.NKeySeed != "" {
		return false
	}
	if c.CredsPath != "" {
		return c.Password == "" && (c.User == "" || c.User == "ingest-recovery")
	}
	return c.User == "ingest-recovery" && c.Password != ""
}

// LoadRecovery 仅读取离线恢复必需参数，不加载常驻服务身份。
func LoadRecovery(path string, opts ...conf.Option) (Recovery, error) {
	d := DefaultConfig()
	cfg := Recovery{App: d.App, Migrate: d.Migrate}
	opts = append(slices.Clip(opts), conf.WithEnvSections("app", "migrate", "recovery"))
	if err := load(&cfg, path, opts...); err != nil {
		return Recovery{}, err
	}
	return cfg, nil
}
