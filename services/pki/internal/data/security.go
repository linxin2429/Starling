package data

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

const (
	samplePage = 100
	purgePage  = 500
)

type securityScan struct {
	started         time.Time
	tenants, failed int
	deleted         int64
}

// CollectSecurity 以平台连接枚举租户键，回到租户事务逐批核对。
// 选主切换可以立即再跑，同一 UTC 日只发布第一条在用样本。
func (s *Store) CollectSecurity(ctx context.Context) error {
	scan := securityScan{started: s.clock.Now().UTC().Truncate(time.Microsecond)}
	err := s.collect(ctx, &scan)
	record, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	err = errors.Join(err, s.auditSecurity(record, scan, err != nil))
	if err != nil && s.metrics != nil {
		s.metrics.samples.WithLabelValues("error").Inc()
	}
	return err
}

func (s *Store) auditSecurity(ctx context.Context, scan securityScan, failed bool) error {
	summary, err := structpb.NewStruct(map[string]any{
		"scope": "pki_leaf_and_retention", "started_at": scan.started.Format(time.RFC3339Nano),
		"finished_at": s.clock.Now().UTC().Format(time.RFC3339Nano), "tenants": scan.tenants,
		"failed": scan.failed, "deleted": scan.deleted,
	})
	if err != nil {
		return fmt.Errorf("创建采样审计摘要: %w", err)
	}
	e := audit.Entry{
		TenantID: audit.PlatformTenantID, Entity: "security", Action: "collected",
		ResourceType: "pki.iot/SecuritySample", ResourceName: "securitySamples", New: summary,
		Actor: new(audit.SystemActor(biz.ServiceName)), Method: "pki-security",
	}
	if failed {
		e.Result = eventv1.AuditRecord_RESULT_FAILED
		e.ErrorReason = "SECURITY_COLLECTION_FAILED"
	}
	return s.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		return s.audit.Record(ctx, s.platform.Conn(ctx), e)
	})
}

// 枚举在用叶证书和曾发布在用样本的租户。滚动升级期间旧版本吊销的证书会在本轮补齐终结证据。
func (s *Store) collect(ctx context.Context, scan *securityScan) error {
	var firstError error
	var after uuid.UUID
	for {
		var tenants []uuid.UUID
		err := s.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
			return s.platform.Conn(ctx).Raw(`SELECT tenant_id FROM device_certificate
                WHERE tenant_id>? AND revoked_at IS NULL
                UNION SELECT tenant_id FROM security_sample WHERE tenant_id>? AND NOT resolved
                ORDER BY tenant_id LIMIT ?`, after, after, samplePage).Scan(&tenants).Error
		}, db.ReadOnly())
		if err != nil {
			return fmt.Errorf("枚举叶证书租户: %w", db.MapError(err))
		}
		for _, tenant := range tenants {
			if err := ctx.Err(); err != nil {
				return err
			}
			scan.tenants++
			if err := s.collectTenant(ctx, tenant, scan); err != nil {
				scan.failed++
				if firstError == nil {
					firstError = err
				}
			}
			after = tenant
		}
		if len(tenants) < samplePage {
			return firstError
		}
	}
}

type securityLeaf struct {
	ID                    uuid.UUID
	CreatedAt, ExpireTime time.Time
	RevokedAt             *time.Time
}

func (s *Store) collectTenant(ctx context.Context, tenant uuid.UUID, scan *securityScan) error {
	var last securityLeaf
	for {
		var leaves []securityLeaf
		err := s.InTx(ctx, tenant, func(ctx context.Context) error {
			tx := s.pool.Conn(ctx)
			var err error
			leaves, err = candidateLeaves(tx, tenant, scan.started, last)
			if err != nil {
				return err
			}
			for _, leaf := range leaves {
				if err := s.observeLeaf(ctx, tx, tenant, leaf, scan.started); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("采样叶证书: %w", err)
		}
		if len(leaves) < samplePage {
			break
		}
		last = leaves[len(leaves)-1]
	}
	return s.purgeSecurity(ctx, tenant, scan)
}

// 持有共享行锁直到样本和 outbox 一起提交，与同一证书的吊销写操作串行。
func candidateLeaves(tx *gorm.DB, tenant uuid.UUID, at time.Time, last securityLeaf) ([]securityLeaf, error) {
	var leaves []securityLeaf
	err := tx.Raw(`SELECT c.id,c.created_at,c.expire_time,c.revoked_at FROM device_certificate c
        WHERE c.tenant_id=? AND (c.created_at,c.id)>(?,?) AND c.created_at<=?
        AND NOT EXISTS (SELECT 1 FROM security_sample t
            WHERE t.tenant_id=c.tenant_id AND t.subject_id=c.id AND t.resolved)
        AND (
            (c.revoked_at IS NULL AND NOT EXISTS (
                SELECT 1 FROM security_sample a WHERE a.tenant_id=c.tenant_id AND a.subject_id=c.id
                AND NOT a.resolved AND a.window_end>=?))
            OR (c.revoked_at IS NOT NULL AND EXISTS (
                SELECT 1 FROM security_sample a WHERE a.tenant_id=c.tenant_id AND a.subject_id=c.id AND NOT a.resolved))
        )
        ORDER BY c.created_at,c.id LIMIT ? FOR SHARE OF c`,
		tenant, last.CreatedAt, last.ID, at, at.Truncate(sampleDay), samplePage).Scan(&leaves).Error
	return leaves, err
}

func (s *Store) observeLeaf(ctx context.Context, tx *gorm.DB, tenant uuid.UUID, leaf securityLeaf, at time.Time) error {
	if leaf.RevokedAt != nil {
		return s.resolveLeaf(ctx, tx, tenant, leaf.ID, *leaf.RevokedAt)
	}
	// 剩余秒向下取整。已过期保持在用状态直至收到权威终结事实。
	seconds := int64(math.Floor(leaf.ExpireTime.Sub(at).Seconds()))
	return s.appendLeaf(ctx, tx, leafSample{tenant: tenant, cert: leaf.ID, end: at, remaining: &seconds})
}

// 仅清理超过 30 天且已有更新在用证据的旧行，最后一次在用和终结证据都保留。
func (s *Store) purgeSecurity(ctx context.Context, tenant uuid.UUID, scan *securityScan) error {
	cutoff := scan.started.Add(-30 * sampleDay)
	for {
		var n int64
		err := s.InTx(ctx, tenant, func(ctx context.Context) error {
			res := s.pool.Conn(ctx).Exec(`DELETE FROM security_sample WHERE tenant_id=? AND id IN (
                SELECT s.id FROM security_sample s WHERE s.tenant_id=? AND NOT s.resolved
                AND s.window_end<? AND s.created_at<? AND EXISTS (
                    SELECT 1 FROM security_sample n WHERE n.tenant_id=s.tenant_id AND n.subject_id=s.subject_id
                    AND NOT n.resolved AND n.window_end>s.window_end)
                ORDER BY s.window_end,s.id LIMIT ?)`, tenant, tenant, cutoff, cutoff, purgePage)
			n = res.RowsAffected
			return res.Error
		})
		if err != nil {
			return fmt.Errorf("清理证书历史样本: %w", err)
		}
		scan.deleted += n
		if n < purgePage {
			return nil
		}
	}
}
