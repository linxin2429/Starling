// Package sink 实现目标管理、一次性签发、分组交接与出站工作表。
// eval 拥有密文与授权端口，sink 进程仅注入 Work，使用受行、列权限约束的分组登录。
package sink

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"
	"uuid"

	"github.com/nats-io/nats.go"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

const system = "system:rule"

// Catalog 为目标启用检查和跨实例清理提供租户内引用信息。
type Catalog interface {
	Ensure(ctx context.Context, tenantID string) error
	References(ctx context.Context, tenantID, kind, resourceID string, revision int64) (int64, error)
}

// Authority 强复核本次动作及来源成员段，不能用缓存快照替代。
type Authority interface {
	AuthorizeAction(ctx context.Context, tenantID, actionID string) (time.Time, error)
	AuthorizeSinkQuery(ctx context.Context, tenantID, actionID string) (time.Time, error)
}

// Publisher 在事务外等待并核实单次确认。
type Publisher interface {
	PublishMsg(ctx context.Context, msg *nats.Msg) (mq.PubAck, error)
}

// Store 仅在 eval 进程构造。业务与授权都以租户事务为单位。
type Store struct {
	Work
	Catalog         Catalog
	Env             *crypto.Envelope
	Audit           *audit.Recorder
	Grants          Grants
	Authority       Authority
	Publisher       Publisher
	Repairs         []biz.Repair
	StreamBirth     func(ctx context.Context, name string) (int64, error)
	streamAvailable func(context.Context, biz.Route) (bool, error)
}

// Work 持有出站工作组可用的最小资源。
type Work struct {
	DB       *db.DB
	Registry biz.Registry
	Clock    clock.Clock
	Metrics  biz.Observer
	External func(string) bool
}

func (w *Work) tx(ctx context.Context, tenant string, fn func(context.Context, *gorm.DB) error) error {
	if id, ok := db.TenantFrom(ctx); ok && id != tenant || db.IsPlatform(ctx) || tenant == "" {
		return biz.ErrDenied
	}
	return w.DB.InTx(db.WithTenant(ctx, tenant), func(ctx context.Context) error {
		return fn(ctx, w.DB.Conn(ctx))
	})
}

func (w *Work) now() time.Time { return w.Clock.Now().UTC().Truncate(time.Microsecond) }

func updated(res *gorm.DB) error {
	if err := db.MapError(res.Error); err != nil {
		return err
	}
	if res.RowsAffected != 1 {
		return biz.ErrConflict
	}
	return nil
}

func found(res *gorm.DB) error {
	if err := db.MapError(res.Error); err != nil {
		return err
	}
	if res.RowsAffected == 0 {
		return biz.ErrNotFound
	}
	if res.RowsAffected != 1 {
		return biz.ErrCorrupt
	}
	return nil
}

func optional[T comparable](v T) *T {
	var zero T
	if v == zero {
		return nil
	}
	return &v
}

func actor(a biz.Actor) string { return "user:" + a.User }

func validID(id string) bool {
	x, err := uuid.Parse(id)
	return err == nil && x[6]>>4 == 7 && x[8]>>6 == 2 && x.String() == id
}

// Prepare 把本租户现有活动配置和凭据的 DEK 预热到短缓存，之后事务内只允许使用缓存。
// 特意分开读锁与解密。轮换竞态或缓存淘汰时让整个动作回滚并重新加载。
func (s *Store) Prepare(ctx context.Context, tenant string) error {
	var versions []uint32
	err := s.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		return db.MapError(tx.Raw(`SELECT v.key_version FROM rule_sink t JOIN rule_sink_version v
              ON t.tenant_id=v.tenant_id AND t.id=v.target_id AND
            v.target_revision IN (t.active_revision,t.draft_revision)
              WHERE t.tenant_id=? AND t.deleted_at IS NULL
            UNION SELECT c.key_version FROM rule_sink t JOIN rule_sink_credential c ON t.tenant_id=c.tenant_id
              AND t.id=c.target_id AND t.active_credential=c.credential_version WHERE t.tenant_id=? AND
            t.deleted_at IS NULL`,
			tenant, tenant).Scan(&versions).Error)
	})
	if err != nil {
		return err
	}
	if err = s.Env.Prepare(ctx, tenant); err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	for _, v := range versions {
		if err = s.Env.PrepareVersion(ctx, tenant, v); err != nil {
			return biz.ErrUnavailable.WithCause(err)
		}
	}
	return nil
}

type sealed struct {
	ID             string
	Cipher, Digest []byte
	Version        uint32
}

func (s *Store) seal(tenant, table, column string, value any) (sealed, error) {
	return s.sealAs(tenant, table, column, idgen.NewString(), value)
}

func (s *Store) sealAs(tenant, table, column, id string, value any) (sealed, error) {
	item := sealed{ID: id}
	raw, err := biz.Encode(value)
	if err != nil {
		return sealed{}, biz.ErrCorrupt.WithCause(err)
	}
	defer clear(raw)
	aad := crypto.AAD{TenantID: tenant, Table: table, Column: column, RowID: item.ID}
	item.Cipher, item.Version, err = s.Env.EncryptCached(aad, raw)
	if err != nil {
		return sealed{}, biz.ErrUnavailable.WithCause(err)
	}
	digest := sha256.Sum256(raw)
	item.Digest = digest[:]
	return item, nil
}

func (s *Store) open(tenant, table, column string, item sealed, out any) error {
	aad := crypto.AAD{TenantID: tenant, Table: table, Column: column, RowID: item.ID}
	raw, err := s.Env.DecryptCached(aad, item.Cipher)
	if errors.Is(err, crypto.ErrDEKNotCached) {
		return biz.ErrUnavailable.WithCause(err)
	}
	if err != nil {
		return biz.ErrCorrupt.WithCause(err)
	}
	defer clear(raw)
	if item.Digest != nil && (len(item.Digest) != sha256.Size || [32]byte(item.Digest) != sha256.Sum256(raw)) {
		return biz.ErrCorrupt
	}
	if err = biz.Decode(raw, out); err != nil {
		return biz.ErrCorrupt.WithCause(err)
	}
	return nil
}
