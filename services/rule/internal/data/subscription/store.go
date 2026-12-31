// Package subscription 将订阅、派发和消费进度保存在规则服务的租户事务中。
// 本包只凭租户内已提交的意图访问 SUB，网络 I/O 一律在持有行锁之前或之后进行。
package subscription

import (
	"context"
	"database/sql"
	jsonv1 "encoding/json"
	"encoding/json/v2"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

const system = "system:rule"

// Catalog 负责登记发布订阅的租户并校验对订阅的长期引用。
type Catalog interface {
	Ensure(ctx context.Context, tenantID string) error
	References(ctx context.Context, tenantID, kind, id string, revision int64) (int64, error)
}

// Discovery 只为维护轮询分页列举活跃租户，和目录刷新分别计入平台审计。
type Discovery interface {
	Tenants(ctx context.Context, afterID string, limit int) ([]string, error)
}

// Actions 将原始规则授权和连续成员段的复核限定到原动作。
type Actions interface {
	AuthorizeAction(ctx context.Context, tenant, action string) (time.Time, error)
	AuthorizeRead(ctx context.Context, tenant, action string) (time.Time, error)
}

// Quota 分别限制活跃索引、保守估算的写入速率。
type Quota struct {
	Entries, BytesPerSecond int64
}

// Store 持有 eval 的共享基础设施，所有依赖由装配层一次性注入。
type Store struct {
	DB          *db.DB
	Clock       clock.Clock
	Audit       *audit.Recorder
	Catalog     Catalog
	Discovery   Discovery
	Actions     Actions
	Authority   biz.Authority
	Envelope    *crypto.Envelope
	Bus         *mq.Conn
	Publisher   *mq.Publisher
	Epoch       string
	TenantLimit func(context.Context, string, string) (int64, error)
	Quotas      map[string]Quota
	Metrics     *observe.Metrics
	Gate        biz.Gate
}

func (s *Store) now() time.Time { return s.Clock.Now().UTC().Truncate(time.Microsecond) }

func (s *Store) tx(ctx context.Context, tenant string, write bool, fn func(context.Context, *gorm.DB) error) error {
	if tenant == "" || db.IsPlatform(ctx) {
		return biz.ErrDenied
	}
	if id, ok := db.TenantFrom(ctx); ok && id != tenant {
		return biz.ErrDenied
	}
	var opts []db.TxOption
	if _, nested := s.DB.Tx(ctx); !write && !nested {
		opts = []db.TxOption{db.ReadOnly(), db.WithIsolation(sql.LevelRepeatableRead)}
	}
	err := s.DB.InTx(db.WithTenant(ctx, tenant), func(ctx context.Context) error {
		return fn(ctx, s.DB.Conn(ctx))
	}, opts...)
	if db.IsCommitUnknown(err) {
		return biz.ErrUnknown.WithCause(err)
	}
	return db.MapError(err)
}

func one(q *gorm.DB) error {
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	if q.RowsAffected != 1 {
		return biz.ErrNotFound
	}
	return nil
}

func cas(q *gorm.DB) error {
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	if q.RowsAffected != 1 {
		return biz.ErrConflict
	}
	return nil
}

func encode(v any) (string, error) {
	p, err := json.Marshal(v, json.Deterministic(true), json.FormatNilSliceAsNull(true),
		jsonv1.FormatDurationAsNano(true))
	if err != nil {
		return "", biz.ErrInvalid.WithCause(err)
	}
	return string(p), nil
}

func decode(p string, target any) error {
	if err := json.Unmarshal([]byte(p), target, jsonv1.FormatDurationAsNano(true)); err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	return nil
}

func lock(write bool) string {
	if write {
		return " FOR UPDATE"
	}
	return ""
}

func actor(a biz.Actor) string {
	if a.App {
		return "app:" + a.ID
	}
	if a.ID != "" {
		return "user:" + a.ID
	}
	return system
}

func newID(now time.Time) string { return idgen.NewV7At(now).String() }

func nullable(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

func digest(data []byte) (biz.Hash, error) {
	if len(data) != 32 {
		return biz.Hash{}, biz.ErrUnavailable
	}
	return biz.Hash(data), nil
}
