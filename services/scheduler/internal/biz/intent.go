package biz

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// Intent 是登记方在第一次提交前固定的逻辑请求。改回相同内容也必须使用新 ID。
type Intent struct {
	Spec
	IntentID uuid.UUID
}

// IntentClaim 只包含去重与清理所需的信息，不保存原始载荷。
type IntentClaim struct {
	IntentID  uuid.UUID
	Digest    [sha256.Size]byte
	Shard     int
	ExpiresAt time.Time
	index     int
}

// Receipt 保存原始判定。重试结果还取决于当前行是否仍然等待同一个 fire_id。
type Receipt struct {
	IntentID uuid.UUID
	Digest   []byte
	Result
}

const (
	intentSkew = time.Hour
	intentAge  = Retention + intentSkew
)

// 租户与 owner 属于唯一键。两个字符串带字节长度，版本与 UTC 微秒以十进制编码，
// 最后一段为载荷原始字节。traceparent 在重试时允许变化。
func intentDigest(s Spec) [sha256.Size]byte {
	prefix := fmt.Appendf(nil, "%d:%s%d:%s:%d:%d:", len(s.Key.Kind), s.Key.Kind, len(s.Key.Name),
		s.Key.Name, s.Version, s.FireAt.UnixMicro())
	return sha256.Sum256(append(prefix, s.Payload...))
}

// 主库约束错误也可能映射为 INVALID_ARGUMENT。只有明确的业务拒绝才能原样返回。
var errInvalidIntent = errors.New("scheduler: 登记意图校验未通过")

func invalidIntent(index int, reason string) error {
	return errorx.InvalidField(fmt.Sprintf("intents[%d].intent_id", index), reason).WithCause(errInvalidIntent)
}

// ScheduleIntents 校验完整批次。同一租户的同一意图只占位一次，逐项返回各自在输入序列中的结果。
func (r *Registrar) ScheduleIntents(ctx context.Context, owner string, items []Intent) ([]Result, error) {
	type identity struct{ tenant, id uuid.UUID }
	seen := make(map[identity]*IntentClaim, len(items))
	ops := make([]operation, len(items))
	for i := range items {
		s := items[i]
		s.FireAt = s.FireAt.UTC().Truncate(time.Microsecond)
		prefix := fmt.Sprintf("intents[%d].timer.", i)
		if err := validateTimerAt(owner, s.Key, &s.Version, "version", prefix); err != nil {
			return nil, err
		}
		if s.TenantID == uuid.Nil {
			return nil, errorx.InvalidField(prefix+"tenant_id", "租户 ID 不能为空")
		}
		issued, ok := idgen.Timestamp(s.IntentID)
		if !ok || s.IntentID.Variant() != uuid.RFC4122 {
			return nil, invalidIntent(i, "需要 UUIDv7 意图标识")
		}
		k, digest := identity{s.TenantID, s.IntentID}, intentDigest(s.Spec)
		claim := seen[k]
		if claim == nil {
			claim = &IntentClaim{
				IntentID: s.IntentID, Digest: digest, Shard: s.Key.Shard(owner, s.TenantID),
				ExpiresAt: issued.Add(intentAge), index: i,
			}
			seen[k] = claim
		} else if claim.Digest != digest {
			return nil, invalidIntent(i, "同一意图不能登记不同内容")
		}
		ops[i] = operation{tenant: s.TenantID, key: s.Key, spec: &s.Spec, claim: claim}
	}
	return r.run(ctx, owner, ops)
}

// 每次进入事务都重新读取已提交回执。writes 还包括须撤销占位的配额拒绝项。
type receiptBook struct {
	known  map[uuid.UUID]Receipt
	writes []Receipt
}

func (r *Registrar) claim(ctx context.Context, b *tenantBatch) (receiptBook, error) {
	if len(b.claims) == 0 {
		return receiptBook{}, nil
	}
	known, err := r.opts.Repo.ClaimIntents(ctx, b.tenant, b.owner, b.claims, r.opts.Clock.Now().UTC())
	if err != nil {
		return receiptBook{}, err
	}
	return receiptBook{known: known}, nil
}

func (b receiptBook) validate(ops []operation, at time.Time) error {
	for _, op := range ops {
		c := op.claim
		if c == nil {
			continue
		}
		if at.Before(c.ExpiresAt.Add(-intentAge-intentSkew)) || !at.Before(c.ExpiresAt) {
			return invalidIntent(c.index, "意图标识超出可受理时段")
		}
		// 到期上限只在首次受理时按锁内主库时刻判断。另一副本的时钟不能推翻已提交的回执。
		old, ok := b.known[c.IntentID]
		if ok && !bytes.Equal(old.Digest, c.Digest[:]) {
			return invalidIntent(c.index, "同一意图不能登记不同内容")
		}
		if !ok && op.spec.FireAt.After(at.Add(MaxDelay)) {
			field := fmt.Sprintf("intents[%d].timer.fire_time", c.index)
			return errorx.InvalidField(field, "到期时间超过七天零一小时").WithCause(errInvalidIntent)
		}
	}
	return nil
}

func (b receiptBook) replay(op operation, current *Timer) bool {
	if op.claim == nil {
		return false
	}
	prior, ok := b.known[op.claim.IntentID]
	if !ok {
		return false
	}
	switch {
	case prior.Outcome == QuotaExceeded:
		*op.result = prior.Result
	case current == nil:
		*op.result = Result{Outcome: Superseded, CurrentVersion: prior.CurrentVersion}
	case current.State == Pending && current.FireID == prior.FireID && prior.FireID != uuid.Nil:
		*op.result = Result{Outcome: Unchanged, CurrentVersion: current.Version, FireID: prior.FireID}
	default:
		*op.result = Result{Outcome: Superseded, CurrentVersion: current.Version}
	}
	return true
}

func (b *receiptBook) record(op operation) {
	if op.claim == nil {
		return
	}
	r := Receipt{IntentID: op.claim.IntentID, Digest: op.claim.Digest[:], Result: *op.result}
	b.known[r.IntentID] = r
	b.writes = append(b.writes, r)
}

func (b receiptBook) finish(ctx context.Context, repo TimerRepo, a account, now, decision time.Time) error {
	if len(b.writes) == 0 {
		return nil
	}
	return repo.FinishIntents(ctx, a.tenant, a.owner, b.writes, now, decision.Add(Retention))
}
