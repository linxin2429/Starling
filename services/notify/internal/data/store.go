// Package data 将通知用例映射到租户事务、加密存储、消息与受限的跨服务强复核。
package data

import (
	"context"
	jsonopts "encoding/json"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
)

const (
	system    = "system:notify"
	retention = 90 * 24 * time.Hour
)

// Purge 在巡检事务内清理由投递账本维护的过期记录。
type Purge func(ctx context.Context, tenant string, before time.Time, limit int) (int, error)

// Store 对所有业务数据使用带租户的应用池。平台池仅供调度候选扫描。
type Store struct {
	scans          scans
	privacy        []byte
	metrics        *observe.Metrics
	pool, platform *db.DB
	envelope       *crypto.Envelope
	clock          clock.Clock
	ids            idgen.Generator
	writer         *outbox.Writer
	auditor        *audit.Recorder
	purge          Purge
}

// New 创建存储层，发件箱和审计共用业务事务与逻辑服务名。
func New(pool, platform *db.DB, env *crypto.Envelope, clk clock.Clock, ids idgen.Generator,
	instance string,
) (*Store, error) {
	if pool == nil || pool == platform {
		return nil, errors.New("notify: 缺少独立的应用连接池")
	}
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "notify", Clock: clk, IDs: ids})
	rec, err := audit.NewRecorder("notify", writer, audit.WithClock(clk))
	if err != nil {
		return nil, err
	}
	store := &Store{
		pool: pool, platform: platform, envelope: env, clock: clk, ids: ids,
		writer: writer, auditor: rec,
	}
	if err := store.initScans(instance); err != nil {
		return nil, err
	}
	return store, nil
}

// SetPurge 在服务启动前登记同库派发模块的保留清理。
func (s *Store) SetPurge(p Purge) { s.purge = p }

func (s *Store) now() time.Time { return s.clock.Now().UTC().Truncate(time.Microsecond) }

// Tx 要求真实租户，禁止在平台扫描上下文中执行任何业务读写。
func (s *Store) Tx(ctx context.Context, t uuid.UUID, fn func(context.Context) error) error {
	if t == uuid.Nil || db.IsPlatform(ctx) {
		return db.ErrInvalidTenant
	}
	if current, ok := db.TenantFrom(ctx); ok && current != t.String() {
		return db.ErrTenantMismatch
	}
	if err := s.pool.InTx(db.WithTenant(ctx, t.String()), fn); err != nil {
		if db.IsUniqueViolation(err, "uk_notify_resource_name") {
			return biz.ErrName
		}
		return db.MapError(err)
	}
	return nil
}

func (s *Store) tx(ctx context.Context, t uuid.UUID) (*gorm.DB, error) {
	actual, exists := db.TenantFrom(ctx)
	tx, ok := s.pool.Tx(ctx)
	if !exists || actual != t.String() || db.IsPlatform(ctx) || t == uuid.Nil || !ok {
		return nil, db.ErrTenantMismatch
	}
	return tx.WithContext(ctx), nil
}

func read[T any](ctx context.Context, s *Store, t uuid.UUID, fn func(context.Context, *gorm.DB) (T, error)) (T, error) {
	var out T
	err := s.Tx(ctx, t, func(ctx context.Context) error {
		v, err := fn(ctx, s.pool.Conn(ctx))
		out = v
		return err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

func one(tx *gorm.DB, out any) error {
	q := tx.Scan(out)
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected != 1 {
		return biz.ErrNotFound
	}
	return nil
}

func changed(q *gorm.DB) error {
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected != 1 {
		return biz.ErrConflict
	}
	return nil
}

func lock(query string, forUpdate bool) string {
	if forUpdate {
		return query + " FOR UPDATE"
	}
	return query
}

func actor(ctx context.Context) string {
	if p, ok := principal.From(ctx); ok && p.ID != "" {
		return p.ID
	}
	return system
}

func nullable[T comparable](v T) *T {
	var zero T
	if v == zero {
		return nil
	}
	return &v
}

func aad(t, id uuid.UUID, table, column string) crypto.AAD {
	return crypto.AAD{TenantID: t.String(), RowID: id.String(), Table: table, Column: column}
}

func (s *Store) encrypt(ctx context.Context, scope crypto.AAD, in any) ([]byte, uint32, error) {
	b, err := json.Marshal(in, jsonopts.FormatDurationAsNano(true))
	if err != nil {
		return nil, 0, fmt.Errorf("notify: 编码受保护内容: %w", err)
	}
	defer clear(b)
	cipher, version, err := s.envelope.Encrypt(ctx, scope, b)
	if !errors.Is(err, crypto.ErrInvalidAAD) {
		biz.ObserveKeyAccess(ctx, err)
	}
	return cipher, version, err
}

func (s *Store) decrypt(ctx context.Context, scope crypto.AAD, cipher []byte, out any) error {
	if len(cipher) == 0 {
		return biz.ErrIntegrity
	}
	b, err := s.envelope.Decrypt(ctx, scope, cipher)
	if !errors.Is(err, crypto.ErrDecrypt) && !errors.Is(err, crypto.ErrCiphertextMalformed) &&
		!errors.Is(err, crypto.ErrInvalidAAD) {
		biz.ObserveKeyAccess(ctx, err)
	}
	if err != nil {
		return err
	}
	defer clear(b)
	if err := json.Unmarshal(b, out, jsonopts.FormatDurationAsNano(true)); err != nil {
		return biz.ErrIntegrity.WithCause(err)
	}
	return nil
}

type encrypted struct {
	ID     uuid.UUID
	Cipher []byte
}

func unpack[T any](ctx context.Context, s *Store, t uuid.UUID, table, col string, row encrypted) (*T, error) {
	var v T
	if err := s.decrypt(ctx, aad(t, row.ID, table, col), row.Cipher, &v); err != nil {
		return nil, err
	}
	return &v, nil
}

// Guard 以同一控制行序列化停用、拒收、持有证明与短许可的最后检查。读锁只跨本地事务。
func (s *Store) Guard(ctx context.Context, t uuid.UUID, locked bool) ([]byte, error) {
	return read(ctx, s, t, func(_ context.Context, tx *gorm.DB) ([]byte, error) {
		q := "SELECT generation FROM notify_control WHERE tenant_id=?"
		if locked {
			q += " FOR SHARE"
		}
		var generation int64
		if err := one(tx.Raw(q, t), &generation); err != nil {
			return nil, err
		}
		return strconv.AppendInt(nil, generation, 10), nil
	})
}

func (s *Store) bump(ctx context.Context, tx *gorm.DB, t uuid.UUID) error {
	now, who := s.now(), actor(ctx)
	return tx.Exec(`INSERT INTO notify_control
 (id,tenant_id,generation,fingerprint_version,renew_at,created_at,updated_at,created_by,updated_by)
 VALUES (?,?,1,1,?,?,?,?,?) ON CONFLICT (tenant_id) DO UPDATE SET
 generation=notify_control.generation+1,updated_at=EXCLUDED.updated_at,updated_by=EXCLUDED.updated_by`,
		s.ids.New(), t, now.Add(rotationInterval), now, now, who, who).Error
}
