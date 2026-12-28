package data

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// 写出代次未释放时，队列重建、淘汰和丢失定时修复均不能把动作认定为待发送。
const readyForQueue = ` AND (command.created_by<>'system:rule' OR (
    command.unconfirmed_at IS NULL AND EXISTS (SELECT 1 FROM command_rule_action ra
       WHERE ra.tenant_id=command.tenant_id AND ra.command_id=command.id AND ra.write_state='READY')))`

func duplicateAction(constraint string) bool {
	return constraint == requestKey || constraint == "uk_command_rule_action" ||
		constraint == "uk_command_rule_action_request"
}

func (r *Repository) insertRule(tx *gorm.DB, c *biz.Command, req biz.Request) error {
	a := c.Rule
	if c.Creator != biz.RuleCreator && a == nil {
		return nil
	}
	if c.Creator != biz.RuleCreator || a == nil || req.Hash != a.RequestHash || req.ID != a.RequestID ||
		a.State != biz.RuleReady || a.Generation != 0 || c.ProductID != a.Grant.ProductID {
		return biz.ErrRuleUnsafe
	}
	raw, err := json.Marshal(a.Grant)
	if err != nil {
		return err
	}
	return tx.Exec(`INSERT INTO command_rule_action
 (id,tenant_id,rule_id,version_id,action_id,device_id,command_id,command_created_at,request_id,request_hash,
 grant_snapshot,target_policy_digest,root_mid,causation_mid,hop,issued_at,expire_at,write_state,write_generation,
 review_at,review_trigger,created_at,updated_at,created_by,updated_by)
 VALUES (?,?,?,?,?,?,?,?,?,?, CAST(? AS jsonb),?,?,?,?,?,?,?,?, ?,?,?,?,?,?)`,
		r.ids.New(), c.TenantID, a.RuleID, a.VersionID, a.ActionID, c.DeviceID,
		c.ID, c.CreatedAt, a.RequestID, a.RequestHash[:],
		string(raw), a.Grant.TargetPolicyDigest[:], a.RootMID, a.CausationMID, a.Hop,
		a.IssuedAt, a.ExpireAt, a.State, a.Generation,
		nullableTime(a.ReviewAt), a.ReviewTrigger, c.CreatedAt, c.UpdatedAt, c.Creator, c.Creator).Error
}

// 调用者已按指令、动作顺序加锁。管道内的后续变更使用同一事务内刚写回的代次做 CAS。
func (r *Repository) updateRule(tx *gorm.DB, old, c *biz.Command) error {
	a := c.Rule
	if c.Creator != biz.RuleCreator {
		return nil
	}
	if old.Rule == nil || a == nil || old.Rule.ActionID != a.ActionID || old.Rule.RequestHash != a.RequestHash {
		return biz.ErrRuleUnsafe
	}
	var payload []byte
	if a.Generation != 0 {
		payload = a.PayloadDigest[:]
	}
	return tx.Exec(`UPDATE command_rule_action
    SET write_state=?,write_generation=?,payload_digest=?,first_attempt_at=?,review_at=?,review_trigger=?,
        finished_at=?,updated_at=?,updated_by=?
    WHERE tenant_id=? AND command_id=? AND action_id=? AND write_generation=? AND write_state=?`,
		a.State, a.Generation, payload, nullableTime(a.FirstAttemptAt), nullableTime(a.ReviewAt), a.ReviewTrigger,
		nullableTime(c.FinishedAt), r.clock.Now(), system, c.TenantID, c.ID, a.ActionID,
		old.Rule.Generation, old.Rule.State).Error
}

func loadRule(ctx context.Context, p *db.Pipeline, c *biz.Command, lock bool) error {
	if c.Creator != biz.RuleCreator {
		return nil
	}
	item := &locked{command: *c}
	if err := loadRules(ctx, p, c.TenantID, map[uuid.UUID]*locked{c.ID: item}, lock); err != nil {
		return err
	}
	c.Rule = item.command.Rule
	return item.blocked
}

// 一组指令只额外读取一次映射。行缺失或证据损坏时隔离相应指令，不影响同租户其他写入。
func loadRules(ctx context.Context, p *db.Pipeline, tenant uuid.UUID, commands map[uuid.UUID]*locked, lock bool) error {
	var ids []uuid.UUID
	for id, item := range commands {
		if item.command.Creator == biz.RuleCreator {
			ids = append(ids, id)
			item.blocked = biz.ErrRuleUnsafe
		}
	}
	if len(ids) == 0 {
		return nil
	}
	q := `SELECT command_id,command_created_at,device_id,rule_id,version_id,action_id,request_id,
   request_hash,grant_snapshot,target_policy_digest,root_mid,causation_mid,hop,issued_at,expire_at,
   write_state,write_generation,payload_digest,first_attempt_at,review_at,review_trigger FROM command_rule_action
   WHERE tenant_id=? AND command_id=ANY(?) ORDER BY command_id`
	if lock {
		q += " FOR UPDATE"
	}
	return p.Query(ctx, func(row scanner) error { return attachRule(row, commands) }, q, tenant, db.Array(ids))
}

func attachRule(row scanner, commands map[uuid.UUID]*locked) error {
	a := new(biz.RuleAction)
	var digest, grant, policy, payload []byte
	var command, device uuid.UUID
	var created time.Time
	var attempted, review sql.NullTime
	err := row.Scan(&command, &created, &device, &a.RuleID, &a.VersionID, &a.ActionID, &a.RequestID, &digest,
		&grant, &policy, &a.RootMID, &a.CausationMID, &a.Hop, &a.IssuedAt, &a.ExpireAt,
		&a.State, &a.Generation, &payload, &attempted, &review, &a.ReviewTrigger)
	if err != nil {
		return err
	}
	item := commands[command]
	// 映射损坏时保留本条记录的隔离错误，避免中止同批次其他命令的独立状态变更。
	validGrant := json.Unmarshal(grant, &a.Grant) == nil
	if item == nil || !created.Equal(item.command.CreatedAt) || device != item.command.DeviceID ||
		!validGrant || a.Grant.ProductID != item.command.ProductID ||
		!bytes.Equal(policy, a.Grant.TargetPolicyDigest[:]) || a.ActionID == uuid.Nil ||
		a.RootMID == uuid.Nil || a.CausationMID == uuid.Nil {
		return nil
	}
	copy(a.RequestHash[:], digest)
	copy(a.PayloadDigest[:], payload)
	a.FirstAttemptAt, a.ReviewAt = attempted.Time, review.Time
	item.command.Rule, item.blocked = a, nil
	return nil
}

// RuleCommand 查重同时覆盖动作 ID 和稳定请求 ID。任一键已占用均须由领域层核对全部字段。
func (r *Repository) RuleCommand(ctx context.Context, tenant, action, request uuid.UUID) (biz.Command, error) {
	ref := biz.Ref{TenantID: tenant}
	var created time.Time
	err := r.row(ctx, tenant, func(row scanner) error { return row.Scan(&ref.ID, &created) },
		`SELECT command_id,command_created_at FROM command_rule_action
   WHERE tenant_id=? AND (action_id=? OR request_id=?) ORDER BY action_id LIMIT 1`, tenant, action, request)
	if errors.Is(err, sql.ErrNoRows) {
		return biz.Command{}, nil
	}
	if err != nil {
		return biz.Command{}, translate(err)
	}
	if stamp, ok := idgen.Timestamp(ref.ID); !ok || !stamp.Equal(created) {
		return biz.Command{}, biz.ErrRuleUnsafe
	}
	return r.ruleSnapshot(ctx, ref)
}

// 单次查询与写入沿用同一加锁顺序。持有共享锁直至映射已核对，避免混读前后两次修订的证据。
func (r *Repository) ruleSnapshot(ctx context.Context, ref biz.Ref) (biz.Command, error) {
	var c biz.Command
	at, _ := idgen.Timestamp(ref.ID)
	err := r.pipeline(ctx, ref.TenantID, func(ctx context.Context, p *db.Pipeline) error {
		err := p.QueryRow(ctx, func(row scanner) error { return scanCommand(row, &c) }, commandSelect+
			`WHERE tenant_id=? AND id=? AND created_at=? FOR SHARE`, ref.TenantID, ref.ID, at)
		if errors.Is(err, sql.ErrNoRows) {
			return biz.ErrRuleUnsafe
		}
		if err != nil {
			return err
		}
		if c.Creator != biz.RuleCreator || ref.DeviceID != uuid.Nil && c.DeviceID != ref.DeviceID {
			return biz.ErrRuleUnsafe
		}
		return loadRule(ctx, p, &c, false)
	})
	return c, err
}

// PurgeRuleAction 逐租户重核动作年龄和已提交终结事实，不能跨租户删除或提前删除未完成项。
func (r *Repository) PurgeRuleAction(ctx context.Context, ref biz.Ref, cutoff time.Time) error {
	return r.tenant(ctx, ref.TenantID, func(_ context.Context, tx *gorm.DB) error {
		return tx.Exec(`DELETE FROM command_rule_action
   WHERE tenant_id=? AND command_id=? AND created_at<? AND finished_at IS NOT NULL`, ref.TenantID, ref.ID, cutoff).Error
	})
}
