package data

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

// Store 隔离租户业务池与受限的平台池。后者供 CRL、有效期统计和安全巡检使用。
type Store struct {
	pool, platform *db.DB
	kms            crypto.KMS
	checkCA        CAGuard
	clock          clock.Clock
	audit          *audit.Recorder
	outbox         *outbox.Writer
	metrics        *Metrics
}

var (
	_ biz.Transactor = (*Store)(nil)
	_ biz.Repository = (*Store)(nil)
	_ biz.Authority  = (*Store)(nil)
	_ biz.Journal    = (*Store)(nil)
)

// New 创建仓储与共享的事务日志。
func New(pool, platform *db.DB, kms crypto.KMS, clk clock.Clock, metrics *Metrics, checkCA CAGuard) (*Store, error) {
	rec, writer, err := newJournal(clk)
	if err != nil {
		return nil, err
	}
	return &Store{
		pool: pool, platform: platform, kms: kms, clock: clk, checkCA: checkCA,
		audit: rec, outbox: writer, metrics: metrics,
	}, nil
}

// InTx 在主库开始租户写事务。
func (s *Store) InTx(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error {
	if tenant == uuid.Nil {
		return db.ErrInvalidTenant
	}
	ctx = db.WithTenant(ctx, tenant.String())
	if _, nested := s.pool.Tx(ctx); nested || s.metrics == nil {
		return db.MapError(s.pool.InTx(ctx, fn))
	}
	// 重试只累计最后一次提交的样本，回滚时放弃整个计数。
	var counts sampleCounts
	err := s.pool.InTx(ctx, func(ctx context.Context) error {
		counts = sampleCounts{}
		return fn(context.WithValue(ctx, sampleCountsKey{}, &counts))
	})
	if err == nil {
		s.metrics.samples.WithLabelValues("active").Add(float64(counts.active))
		s.metrics.samples.WithLabelValues("resolved").Add(float64(counts.resolved))
	}
	return db.MapError(err)
}

// InSnapshot 以主库可重复读快照保持总数与分页一致。
func (s *Store) InSnapshot(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error {
	if tenant == uuid.Nil {
		return db.ErrInvalidTenant
	}
	return db.MapError(s.pool.InTx(db.WithTenant(ctx, tenant.String()), fn,
		db.ReadOnly(), db.WithIsolation(db.RepeatableRead)))
}

func (s *Store) tx(ctx context.Context, tenant uuid.UUID) (*gorm.DB, error) {
	tx, ok := s.pool.Tx(ctx)
	if !ok {
		return nil, db.ErrTenantRequired
	}
	tid, ok := db.TenantFrom(ctx)
	if !ok || tenant == uuid.Nil || tid != tenant.String() {
		return nil, db.ErrTenantMismatch
	}
	return tx, nil
}

const publicColumns = "c.id, c.tenant_id, c.device_id, c.issuer_id, c.product_key, c.device_name, c.serial_number, " +
	"c.fingerprint, c.certificate_pem AS pem, ca.chain_pem AS chain, c.start_time, c.expire_time, " +
	"c.created_at, c.updated_at, c.revoked_at, c.revision"

func public(tx *gorm.DB, tenant uuid.UUID) *gorm.DB {
	return tx.Table("device_certificate AS c").Joins("JOIN pki_ca AS ca ON ca.id = c.issuer_id").
		Select(publicColumns).Where("c.tenant_id = ?", tenant)
}

func certificateError(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return biz.ErrNotFound
	}
	return db.MapError(err)
}

// Get 只锁定租户证书行，不对只读的 CA 施加写锁。
func (s *Store) Get(ctx context.Context, tenant, id uuid.UUID, lock bool) (*biz.Certificate, error) {
	tx, err := s.tx(ctx, tenant)
	if err != nil {
		return nil, err
	}
	q := public(tx, tenant).Where("c.id = ?", id)
	if lock {
		q = q.Clauses(clause.Locking{Strength: clause.LockingStrengthUpdate, Table: clause.Table{Name: "c"}})
	}
	var c biz.Certificate
	if err := q.Take(&c).Error; err != nil {
		return nil, certificateError(err)
	}
	return &c, nil
}

// List 先数全量，再以同向的时间和 UUID 作为游标。排序表达式完全由服务端选择。
func (s *Store) List(ctx context.Context, q biz.Query) ([]biz.Certificate, int32, error) {
	tx, err := s.tx(ctx, q.TenantID)
	if err != nil {
		return nil, 0, err
	}
	query := public(tx, q.TenantID)
	if q.DeviceID != uuid.Nil {
		query = query.Where("c.device_id = ?", q.DeviceID)
	}
	var n int64
	if err := query.Session(&gorm.Session{}).Select("c.id").Count(&n).Error; err != nil {
		return nil, 0, db.MapError(err)
	}
	if q.AfterID != uuid.Nil {
		if q.Desc {
			query = query.Where("(c.created_at, c.id) < (?, ?)", q.AfterTime, q.AfterID)
		} else {
			query = query.Where("(c.created_at, c.id) > (?, ?)", q.AfterTime, q.AfterID)
		}
	}
	for _, col := range []string{"created_at", "id"} {
		query = query.Order(clause.OrderByColumn{Column: clause.Column{Table: "c", Name: col}, Desc: q.Desc})
	}
	var rows []biz.Certificate
	if err := query.Offset(int(q.Offset)).Limit(int(q.Limit)).Find(&rows).Error; err != nil {
		return nil, 0, db.MapError(err)
	}
	if n > math.MaxInt32 {
		return rows, math.MaxInt32, nil
	}
	if n < 0 {
		return nil, 0, biz.ErrUnavailable
	}
	return rows, int32(n), nil
}

// Binding 不读取证书正文或 CA，严格排除上界等于当前时间的证书。
func (s *Store) Binding(ctx context.Context, tenant uuid.UUID, fp string, at time.Time) (*biz.Binding, error) {
	tx, err := s.tx(ctx, tenant)
	if err != nil {
		return nil, err
	}
	var binding biz.Binding
	err = tx.Table("device_certificate").Select("id, device_id, issuer_id, expire_time").
		Where("tenant_id = ? AND fingerprint = ? AND revoked_at IS NULL AND start_time <= ? AND expire_time > ?",
			tenant, fp, at, at).Take(&binding).Error
	if err != nil {
		return nil, certificateError(err)
	}
	return &binding, nil
}

// Insert 在提交前核对签发者仍是当前代，插入字段白名单中没有设备私钥。
func (s *Store) Insert(ctx context.Context, c *biz.Certificate, creator string) error {
	tx, err := s.tx(ctx, c.TenantID)
	if err != nil {
		return err
	}
	// 与切换签发者的作业互斥，避免旧签名在切换完成后作为新记录提交。共享锁之间互不冲突。
	if err := tx.Exec("SELECT pg_advisory_xact_lock_shared(hashtextextended('pki.import-ca', 0))").Error; err != nil {
		return db.MapError(err)
	}
	var active bool
	if err := tx.Table("pki_ca").Select("active").Where("id = ?", c.IssuerID).Row().Scan(&active); err != nil {
		return db.MapError(err)
	}
	if !active {
		return biz.ErrUnavailable
	}
	return db.MapError(tx.Table("device_certificate").Create(map[string]any{
		"id": c.ID, "tenant_id": c.TenantID, "device_id": c.DeviceID, "issuer_id": c.IssuerID,
		"product_key": c.ProductKey, "device_name": c.DeviceName, "serial_number": c.SerialNumber,
		"fingerprint": c.Fingerprint, "certificate_pem": c.PEM, "start_time": c.StartTime, "expire_time": c.ExpireTime,
		"created_at": c.CreatedAt, "created_by": creator, "updated_at": c.UpdatedAt, "updated_by": creator,
	}).Error)
}

// Revoke 在行锁之外再限定旧版本和未吊销条件，防止重复写副作用。
func (s *Store) Revoke(ctx context.Context, c *biz.Certificate, actor string) error {
	tx, err := s.tx(ctx, c.TenantID)
	if err != nil {
		return err
	}
	res := tx.Table("device_certificate").
		Where("tenant_id = ? AND id = ? AND revision = ? AND revoked_at IS NULL", c.TenantID, c.ID, c.Revision-1).
		Updates(map[string]any{
			"revoked_at": c.RevokedAt, "revision": gorm.Expr("revision + 1"),
			"updated_at": c.UpdatedAt, "updated_by": actor,
		})
	if res.Error != nil {
		return db.MapError(res.Error)
	}
	if res.RowsAffected != 1 {
		return biz.ErrConflict
	}
	return nil
}

// Lookup 以事务级非阻塞锁保护同一租户、方法和请求 ID。已有结果只保留证书指针和摘要。
func (s *Store) Lookup(ctx context.Context, r biz.Request, lock bool) (uuid.UUID, error) {
	tx, err := s.tx(ctx, r.TenantID)
	if err != nil {
		return uuid.Nil, err
	}
	if lock {
		var acquired bool
		key := r.TenantID.String() + "/" + r.Method + "/" + r.ID.String()
		err := tx.Raw("SELECT pg_try_advisory_xact_lock(hashtextextended(?, 1))", key).Row().Scan(&acquired)
		if err != nil {
			return uuid.Nil, db.MapError(err)
		}
		if !acquired {
			return uuid.Nil, biz.ErrConflict
		}
	}
	var result struct {
		Digest        []byte
		CreatedBy     string
		CertificateID uuid.UUID
	}
	err = tx.Table("pki_request").Select("digest, created_by, certificate_id").
		Where("tenant_id = ? AND method = ? AND request_id = ? AND expire_time > ?",
			r.TenantID, r.Method, r.ID, s.clock.Now().UTC()).Take(&result).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return uuid.Nil, nil
	}
	if err != nil {
		return uuid.Nil, db.MapError(err)
	}
	if r.Creator != result.CreatedBy || !bytes.Equal(result.Digest, r.Digest[:]) {
		return uuid.Nil, errorx.InvalidField("request_id", "请求 ID 已用于其他操作")
	}
	return result.CertificateID, nil
}

// Remember 在请求锁内回收当前过期键，并按租户到期索引顺带清理一小批旧键。
func (s *Store) Remember(ctx context.Context, r biz.Request, id uuid.UUID) error {
	tx, err := s.tx(ctx, r.TenantID)
	if err != nil {
		return err
	}
	now := s.clock.Now().UTC()
	err = tx.Exec(`DELETE FROM pki_request WHERE tenant_id = ? AND expire_time <= ? AND
  ((method = ? AND request_id = ?) OR id IN (SELECT id FROM pki_request
   WHERE tenant_id = ? AND expire_time <= ? ORDER BY expire_time,id LIMIT 32))`,
		r.TenantID, now, r.Method, r.ID, r.TenantID, now).Error
	if err != nil {
		return fmt.Errorf("清理证书请求: %w", db.MapError(err))
	}
	return db.MapError(tx.Table("pki_request").Create(map[string]any{
		"id": idgen.New(), "tenant_id": r.TenantID, "method": r.Method, "request_id": r.ID,
		"digest": r.Digest[:], "certificate_id": id, "expire_time": now.Add(24 * time.Hour),
		"created_by": r.Creator, "updated_by": r.Creator, "created_at": now, "updated_at": now,
	}).Error)
}
