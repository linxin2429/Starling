// Package data 实现规则目录、租户事务、加密保管和服务间授权端口。
package data

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/data/tenantlist"
)

// Store 和工作流、审计、LRO 共享同一个租户连接池，平台池仅枚举租户。
type Store struct {
	DB        *db.DB
	Directory *tenantlist.Source
	Envelope  *crypto.Envelope
	Records   *audit.Recorder
	Jobs      *lro.Store
	Clock     clock.Clock
}

func (s *Store) now() time.Time { return s.Clock.Now().UTC().Truncate(time.Microsecond) }

// InTx 为嵌套调用传递同一租户连接，不允许提升权限。
func (s *Store) InTx(ctx context.Context, tenant string, fn func(context.Context) error) error {
	if tenant == "" || db.IsPlatform(ctx) {
		return catalog.ErrDenied
	}
	return s.DB.InTx(db.WithTenant(ctx, tenant), fn)
}

func changed(r *gorm.DB) error {
	if r.Error != nil {
		return db.MapError(r.Error)
	}
	if r.RowsAffected != 1 {
		return catalog.ErrConflict
	}
	return nil
}

func found(r *gorm.DB) error {
	if r.Error != nil {
		return db.MapError(r.Error)
	}
	if r.RowsAffected != 1 {
		return catalog.ErrMissing
	}
	return nil
}

func encode(v any) ([]byte, error) {
	b, err := json.Marshal(v, json.Deterministic(true))
	if err != nil {
		return nil, fmt.Errorf("rule: 编码不可变快照: %w", err)
	}
	return b, nil
}

func decode(raw []byte, target any) error {
	if err := json.Unmarshal(raw, target, json.RejectUnknownMembers(true)); err != nil {
		return fmt.Errorf("rule: 存储快照不兼容: %w", err)
	}
	return nil
}

func by(a catalog.Actor) string {
	if a.Type == "APP" {
		return "app:" + a.ID
	}
	if a.ID == "" {
		return "system:rule"
	}
	return "user:" + a.ID
}

// Audit 仅记录身份、方法和资源，避免输入、源码和设备值进入审计流。
func (s *Store) Audit(ctx context.Context, c catalog.Change, resource string) error {
	return s.InTx(ctx, c.TenantID, func(ctx context.Context) error {
		e := audit.Entry{
			TenantID: c.TenantID, Entity: "rule", Action: eventAction(c.Method),
			ResourceType: "rule.iot/Rule", ResourceName: "rules/" + resource, Method: c.Method,
		}
		if _, ok := principal.From(ctx); !ok {
			actor := audit.SystemActor("rule")
			e.Actor = &actor
		}
		return s.Records.Record(ctx, s.DB.Conn(ctx), e)
	})
}

func eventAction(method string) string {
	for _, v := range []struct{ part, result string }{
		{"Create", "created"},
		{"Delete", "deleted"},
		{"Publish", "published"},
		{"Disable", "disabled"},
		{"Enable", "enabled"},
		{"Run", "executed"},
		{"Trigger", "triggered"},
		{"Cancel", "canceled"},
		{"Test", "tested"},
		{"Compare", "compared"},
		{"Preview", "previewed"},
		{"Validate", "validated"},
	} {
		if strings.Contains(method, v.part) {
			return v.result
		}
	}
	return "updated"
}

// Replay 在外部复核前读取已提交的幂等结果，检查首次主体和摘要。
func (s *Store) Replay(ctx context.Context, c catalog.Change) ([]byte, error) {
	var row struct {
		RequestHash, Response []byte
		CreatedBy             string
	}
	err := s.InTx(ctx, c.TenantID, func(ctx context.Context) error {
		q := s.DB.Conn(ctx).Raw(`SELECT request_hash,response,created_by FROM rule_request
    WHERE tenant_id=? AND method=? AND request_id=? AND expires_at>?`,
			c.TenantID, c.Method, c.RequestID, s.now()).Scan(&row)
		if q.Error != nil || q.RowsAffected == 0 {
			return db.MapError(q.Error)
		}
		if row.CreatedBy != by(c.Actor) {
			return catalog.ErrMissing
		}
		if !bytes.Equal(row.RequestHash, c.Digest[:]) {
			return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "相同请求 ID 的内容不一致")
		}
		if len(row.Response) == 0 {
			return catalog.ErrConflict
		}
		return nil
	})
	return row.Response, err
}

// Reserve 以唯一约束裁决并发写入。已过期的键才能重新分配给新请求。
func (s *Store) Reserve(ctx context.Context, c catalog.Change) ([]byte, error) {
	now := s.now()
	owner := by(c.Actor)
	result := s.DB.Conn(ctx).Exec(`INSERT INTO rule_request
 (id,tenant_id,method,request_id,request_hash,response,expires_at,created_at,updated_at,created_by,updated_by)
 VALUES (?,?,?,?,?,'',?,?,?,?,?)
 ON CONFLICT (tenant_id,method,request_id) DO UPDATE SET
 id=excluded.id,request_hash=excluded.request_hash,response=excluded.response,
 expires_at=excluded.expires_at,created_at=excluded.created_at,created_by=excluded.created_by,
 updated_at=excluded.updated_at,updated_by=excluded.updated_by
 WHERE rule_request.expires_at<=excluded.created_at`,
		idgen.New(), c.TenantID, c.Method, c.RequestID, c.Digest[:], now.Add(24*time.Hour),
		now, now, owner, owner)
	if result.Error != nil {
		return nil, db.MapError(result.Error)
	}
	if result.RowsAffected == 1 {
		return nil, nil
	}
	return s.Replay(ctx, c)
}

// Finish 只允许首次请求在同一事务中补齐无秘密的首响应。
func (s *Store) Finish(ctx context.Context, c catalog.Change, resource string, raw []byte) error {
	err := changed(s.DB.Conn(ctx).Exec(`UPDATE rule_request SET response=?,updated_at=?
 WHERE tenant_id=? AND method=? AND request_id=? AND request_hash=? AND created_by=? AND octet_length(response)=0`,
		raw, s.now(), c.TenantID, c.Method, c.RequestID, c.Digest[:], by(c.Actor)))
	if err != nil {
		return err
	}
	return s.Audit(ctx, c, resource)
}
