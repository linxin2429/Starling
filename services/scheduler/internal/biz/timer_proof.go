package biz

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// TimerKey 标识一个登记方名下的等待。
type TimerKey struct {
	TenantID uuid.UUID
	Owner    string
	Key
}

// TimerProof 只暴露当前行的单代证据，清空取消水位上的历史字段。
type TimerProof struct {
	TimerKey
	Version                      int64
	State                        State
	FireID                       uuid.UUID
	FireAt, ScheduledAt, EndedAt *time.Time
	PayloadDigest                []byte
}

func forbiddenKind() error {
	return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "登记方无权访问此种类的定时器")
}

func validateWait(owner string, key Key, prefix string) error {
	switch owner {
	case "rule":
		if key.Kind != "wait" && key.Kind != "delay" {
			return forbiddenKind()
		}
	case "alarm":
		if key.Kind != "escalation" && key.Kind != "storm" {
			return forbiddenKind()
		}
	default:
		return forbiddenKind()
	}
	if !businessKey(key.Name) {
		return errorx.InvalidField(prefix+"key", "需要小写 UUIDv7 业务键")
	}
	return nil
}

func validateTimer(owner string, key Key, version *int64, field string, index int) error {
	return validateTimerAt(owner, key, version, field, fmt.Sprintf("timers[%d].", index))
}

func validateTimerAt(owner string, key Key, version *int64, field, prefix string) error {
	if key.Kind == CronKind || key.Kind == InspectionKind || key.Name == InspectionKind {
		return forbiddenKind()
	}
	if owner != "rule" && owner != "alarm" {
		return nil
	}
	if err := validateWait(owner, key, prefix); err != nil {
		return err
	}
	if version == nil || *version <= 0 {
		return errorx.InvalidField(prefix+field, "等待代次必须显式指定正数")
	}
	return nil
}

// GetTimer 一次读取全部证据。旧版取消抬高最高版本后留下的已发行不具备有效发布证据。
func (c *Calendar) GetTimer(ctx context.Context, key TimerKey) (*TimerProof, error) {
	if key.TenantID == uuid.Nil {
		return nil, errorx.InvalidField("tenant_id", "需要租户 UUID")
	}
	if err := validateWait(key.Owner, key.Key, ""); err != nil {
		return nil, err
	}
	var proof *TimerProof
	err := c.opts.Tx.InTx(ctx, key.TenantID, func(ctx context.Context) error {
		var err error
		proof, err = c.cron.Repo.ReadTimer(ctx, key)
		return err
	})
	if err != nil {
		return nil, storeError(err)
	}
	if proof == nil || (proof.EndedAt != nil && !proof.EndedAt.Add(Retention).After(c.now())) {
		return nil, errorx.NotFound(errorx.ReasonNotFound, "定时器不存在或已超过保留期")
	}
	return proof, nil
}

// Prove 将主库返回的快照转换成可公开的证据。有效空载荷也必须计算 32 字节摘要。
func (p *TimerProof) Prove(writer string, payload []byte) error {
	invalid := errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "当前行不能证明此代登记或发布结果")
	if p.Version <= 0 || (p.State == Pending) != (p.EndedAt == nil) {
		return invalid
	}
	if p.State == Canceled {
		p.FireID, p.FireAt, p.ScheduledAt, p.PayloadDigest = uuid.Nil, nil, nil, nil
		return nil
	}
	if p.State != Pending && (p.State != Fired || writer != "system:scheduler") {
		return invalid
	}
	if p.FireID == uuid.Nil || p.FireAt == nil || p.ScheduledAt == nil {
		return invalid
	}
	sum := sha256.Sum256(payload)
	p.PayloadDigest = sum[:]
	return nil
}
