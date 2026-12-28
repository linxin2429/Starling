// Package dispatch 实现授权账本、月分区尝试及证据。此包只装配到 notify-api，隔离出口没有数据库权限。
package dispatch

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/rollout"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
)

var (
	_ biz.Queue  = (*Store)(nil)
	_ biz.Ledger = (*Store)(nil)
)

// Store 持有应用连接和只有待办索引列读取权的平台连接，平台连接不用于取材料或写入。
type Store struct {
	scans        scans
	gate         rollout.Gate
	db, platform *db.DB
	env          *crypto.Envelope
	clk          clock.Clock
	ids          idgen.Generator
	limits       biz.RetryLimits
	key          []byte
	hooks        biz.Hooks
	metrics      *observe.Metrics
	tracer       trace.Tracer
	hints        hints
}

// New 明确要求分离的平台连接、密钥和可注入时钟。令牌明文只在处理一次调用时出现。
func New(app, platform *db.DB, env *crypto.Envelope, clk clock.Clock, ids idgen.Generator,
	key []byte, hooks biz.Hooks, metrics *observe.Metrics, limits biz.RetryLimits, gate rollout.Gate, instance string,
) (*Store, error) {
	if app == nil || platform == nil || app == platform || env == nil || clk == nil || ids == nil ||
		len(key) < 32 || hooks == nil {
		return nil, errors.New("notify: 派发账本依赖不完整或未隔离平台连接")
	}
	if !limits.Valid() {
		return nil, errors.New("notify: 尝试上限不合法")
	}
	store := &Store{
		limits: limits, gate: gate,
		db: app, platform: platform, env: env, clk: clk, ids: ids, key: bytes.Clone(key), hooks: hooks,
		metrics: metrics, tracer: otel.Tracer("notify.dispatch"),
	}
	if err := store.initScans(instance); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *Store) now() time.Time { return s.clk.Now().UTC().Truncate(time.Microsecond) }

func (s *Store) id() string { return s.ids.New().String() }

func validID(v string) bool {
	u, err := uuid.Parse(v)
	return err == nil && u != uuid.Nil() && u.String() == v
}

func deny() error {
	return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "派发授权不适用")
}

func conflict() error {
	return errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "派发工作已变更或许可失效")
}

func capacity() error {
	return errorx.ResourceExhausted(errorx.ReasonRateLimited, "通知待办或测试额度不足")
}

func once(q *gorm.DB) error {
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	if q.RowsAffected != 1 {
		return conflict()
	}
	return nil
}

func one(q *gorm.DB, v any) error {
	return once(q.Scan(v))
}

func (s *Store) tx(ctx context.Context, tenant string, fn func(context.Context) error) error {
	if old, ok := db.TenantFrom(ctx); ok && old != tenant || !validID(tenant) || db.IsPlatform(ctx) {
		return deny()
	}
	var batch measurements
	err := s.db.InTx(db.WithTenant(ctx, tenant), func(ctx context.Context) error {
		batch = nil
		return fn(context.WithValue(ctx, measurementsKey{}, &batch))
	})
	if err == nil {
		for _, publish := range batch {
			publish(ctx)
		}
	}
	return err
}

// lock 串行化一个租户内的短事务，固定先轮转索引、后工作行、尝试和额度，绝不跨租户持锁。
func (s *Store) lock(ctx context.Context, tenant string) error {
	var id string
	return one(s.db.Conn(ctx).Raw(`SELECT id FROM notify_dispatch_due WHERE tenant_id=? FOR UPDATE`, tenant), &id)
}

func (s *Store) ensure(ctx context.Context, tenant string, at time.Time) error {
	hash := sha256.Sum256([]byte(tenant))
	err := s.db.Conn(ctx).Exec(`INSERT INTO notify_dispatch_due
		(id,tenant_id,shard,turn,created_at,updated_at,created_by,updated_by)
		VALUES (?,?,?,?,?,?,'notify','notify') ON CONFLICT (tenant_id) DO NOTHING`,
		s.id(), tenant, int(hash[0])%32, at, at, at).Error
	if err != nil {
		return db.MapError(err)
	}
	return s.lock(ctx, tenant)
}

func (s *Store) refresh(ctx context.Context, tenant string, rotate bool) error {
	now := s.now()
	return once(s.db.Conn(ctx).Exec(`UPDATE notify_dispatch_due SET
		due_at=(SELECT min(due_at) FROM notify_dispatch_work WHERE tenant_id=? AND due_at IS NOT NULL),
		turn=CASE WHEN ? THEN ? ELSE turn END,updated_at=?,updated_by='notify' WHERE tenant_id=?`,
		tenant, rotate, now, now, tenant))
}

func (s *Store) index(tenant, domain string, parts ...string) []byte {
	m := hmac.New(sha256.New, s.key)
	frame := func(v string) {
		m.Write(binary.BigEndian.AppendUint64(nil, uint64(len(v))))
		m.Write([]byte(v))
	}
	frame("notify.v1")
	frame(tenant)
	frame(domain)
	for _, v := range parts {
		frame(v)
	}
	return m.Sum(nil)
}

func (s *Store) digest(tenant, domain string, v any) ([]byte, error) {
	p, err := biz.Encode(v)
	if err != nil {
		return nil, err
	}
	defer clear(p)
	return s.index(tenant, domain, string(p)), nil
}

func (s *Store) protect(ctx context.Context, aad crypto.AAD, v any) ([]byte, uint32, error) {
	raw, err := biz.Encode(v)
	if err != nil {
		return nil, 0, err
	}
	defer clear(raw)
	b, version, err := s.env.Encrypt(ctx, aad, raw)
	if err != nil {
		return nil, 0, errorx.Unavailable(errorx.ReasonUnavailable, "派发信封暂不可用").WithCause(err)
	}
	return b, version, nil
}

func (s *Store) decode(ctx context.Context, aad crypto.AAD, b []byte, v any) error {
	raw, err := s.env.Decrypt(ctx, aad, b)
	if err != nil {
		s.metrics.Integrity(ctx, "credential")
		return errorx.Unavailable(errorx.ReasonUnavailable, "派发信封不可读").WithCause(err)
	}
	defer clear(raw)
	return biz.Decode(raw, v)
}

func contentAAD(tenant, id string) crypto.AAD {
	return crypto.AAD{TenantID: tenant, Table: "notify_dispatch", RowID: id, Column: "body"}
}

func materialAAD(tenant, id string) crypto.AAD {
	return crypto.AAD{TenantID: tenant, Table: "notify_attempt", RowID: id, Column: "material"}
}

func lookupAAD(tenant, id string) crypto.AAD {
	return crypto.AAD{TenantID: tenant, Table: "notify_attempt", RowID: id, Column: "provider_ref"}
}
