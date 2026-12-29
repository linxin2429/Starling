// Package workflow 实现一次规则决定、租约式交付、结果核对及其租户级事务。
package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq/inbox"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/data/tenantlist"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// Options 由 eval 角色的装配层提供，派发端不拥有跨租户表权限。
type Options struct {
	DB                          *db.DB
	WorkTenants, ArchiveTenants *tenantlist.Source
	WorkGuard                   func(context.Context, string) (func(context.Context) error, error)
	Env                         *crypto.Envelope
	Cache                       *cache.Client
	Clock                       clock.Clock
	IDs                         idgen.Generator
	Metrics                     *observe.Metrics
	Writer                      *outbox.Writer
	Audit                       *audit.Recorder
	Tasks                       *lro.Store
	Targets                     rulecommand.Targets
	ReplayPolicy                int64
	ArchiveBatch                int
	ArchiveReservedBytes        int64
	ArchiveRPCPerSecond         int
}

// Store 使用 PG 作为业务真值，缓存只加速已验证的状态读取。
type Store struct {
	Options
	pressure archivePressure
}

const leaseDuration = time.Minute

var _ wf.Store = (*Store)(nil)

// NewStore 构造租户工作队列的持久化实现。
func NewStore(opt Options) *Store {
	if opt.ArchiveReservedBytes <= 0 {
		opt.ArchiveReservedBytes = 20 << 30
	}
	if opt.ArchiveRPCPerSecond < 1 || opt.ArchiveRPCPerSecond > 40 {
		opt.ArchiveRPCPerSecond = 4
	}
	if opt.Clock == nil {
		opt.Clock = clock.Real()
	}
	if opt.IDs == nil {
		opt.IDs = idgen.V7{}
	}
	if opt.ArchiveBatch < 1 || opt.ArchiveBatch > 100 {
		opt.ArchiveBatch = 100
	}
	return &Store{Options: opt}
}

func checkTenant(ctx context.Context, tenant string) error {
	if id, err := idgen.Parse(tenant); err != nil || id == uuid.Nil || id.String() != tenant {
		return denied()
	}
	if set, ok := db.TenantFrom(ctx); ok && set != tenant {
		return denied()
	}
	return nil
}

// 目录装载可能回源，在事务外完成。每次事务重试都要先锁定并复核同一代目录，再占用租约。
func (s *Store) claimTransaction(ctx context.Context, tenant string, fn func(context.Context, *gorm.DB) error) error {
	if err := checkTenant(ctx, tenant); err != nil {
		return err
	}
	if s.WorkGuard == nil {
		return unavailable("缺少后台作业目录校验")
	}
	guard, err := s.WorkGuard(ctx, tenant)
	if err != nil {
		return err
	}
	if guard == nil {
		return unavailable("缺少后台作业目录校验")
	}
	return s.transaction(ctx, tenant, func(inner context.Context, tx *gorm.DB) error {
		if err := guard(inner); err != nil {
			return err
		}
		return fn(inner, tx)
	})
}

func (s *Store) transaction(ctx context.Context, tenant string, fn func(context.Context, *gorm.DB) error) error {
	if err := checkTenant(ctx, tenant); err != nil {
		return err
	}
	return s.DB.InTx(db.WithTenant(ctx, tenant), func(inner context.Context) error {
		tx, ok := s.DB.Tx(inner)
		if !ok {
			return unavailable("缺少规则事务")
		}
		return fn(inner, tx)
	})
}

// Tenants 只通过平台只读授权查询活跃租户编号，所有实际操作使用独立租户事务。
func (s *Store) Tenants(ctx context.Context, after string, limit int) ([]string, error) {
	return s.WorkTenants.Tenants(ctx, after, limit)
}

func (s *Store) now() time.Time { return s.Clock.Now().UTC().Truncate(time.Microsecond) }
func (s *Store) id() string     { return s.IDs.New().String() }

func denied() error {
	return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "租户或原始授权不匹配")
}
func unavailable(msg string) error { return errorx.Unavailable(errorx.ReasonUnavailable, msg) }
func corrupt() error {
	return errorx.FailedPrecondition("RULE_EVIDENCE_CONFLICT", "规则运行证据冲突")
}
func missing() error { return errorx.NotFound("RULE_EXECUTION_NOT_FOUND", "执行证据不存在") }

func one(q *gorm.DB) error {
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected != 1 {
		return wf.Conflict()
	}
	return nil
}

func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC()
}

func nullID(id string) any {
	if id == "" {
		return nil
	}
	return id
}

func mark(ctx context.Context, tx *gorm.DB, consumer, mid string) (bool, error) {
	id, err := idgen.Parse(mid)
	if err != nil {
		return false, corrupt()
	}
	return inbox.MarkTx(ctx, tx, consumer, id)
}

func encode(v any) ([]byte, error) {
	return json.Marshal(v, json.Deterministic(true))
}

func checksum(v any) ([32]byte, error) {
	data, err := encode(v)
	return sha256.Sum256(data), err
}

type sealed struct {
	cipher  []byte
	version uint32
	digest  [32]byte
}

func (v sealed) key() any {
	if v.version == 0 {
		return nil
	}
	return v.version
}

func aad(tenant, table, column, id string) crypto.AAD {
	return crypto.AAD{TenantID: tenant, Table: table, Column: column, RowID: id}
}

func (s *Store) seal(ctx context.Context, ref crypto.AAD, plain []byte) (sealed, error) {
	data, v, err := s.Env.Encrypt(ctx, ref, plain)
	if err != nil {
		return sealed{}, fmt.Errorf("加密规则证据 %s: %w", ref.Table, err)
	}
	return sealed{cipher: data, version: v, digest: sha256.Sum256(plain)}, nil
}

func (s *Store) open(ctx context.Context, ref crypto.AAD, cipher []byte) ([]byte, error) {
	data, err := s.Env.Decrypt(ctx, ref, cipher)
	if err != nil {
		return nil, fmt.Errorf("解密规则证据 %s: %w", ref.Table, err)
	}
	return data, nil
}

func (s *Store) auditSystem(ctx context.Context, tx *gorm.DB, tenant, id, entity, operation string) error {
	actor := audit.SystemActor("rule")
	return s.Audit.Record(ctx, tx, audit.Entry{
		TenantID: tenant, Entity: entity, Action: operation, Actor: &actor, ResourceType: "rule.iot/RuleExecution",
		ResourceName: "ruleExecutions/" + id, Permission: "rule:execution:reconcile", Method: "internal.rule." + entity,
	})
}
