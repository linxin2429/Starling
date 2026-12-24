package pg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Registry 是普通 writer 的补偿通道和 schema leader 的登记仓储。平台级表通过应用池访问。
type Registry struct {
	DB    *db.DB
	Audit *audit.Recorder
	IDs   idgen.Generator
	Clock clock.Clock
}

func optional(id uuid.UUID) any {
	if id == uuid.Nil {
		return nil
	}
	return id
}

// 已在 pending 的请求仅增加序号，不能让不断到达的新写入绕过同一轮的退避。
const enqueueSQL = `INSERT INTO schema_request AS s
 (id,database_name,stable_name,product_tenant_id,product_id,request_seq,state,next_attempt_at,requested_at)
 VALUES (?,?,?,?,?,1,'pending',?,?)
 ON CONFLICT (database_name,stable_name) DO UPDATE SET
 request_seq=s.request_seq+1, state='pending', updated_at=now(),
 attempts=CASE WHEN s.state='pending' THEN s.attempts ELSE 0 END,
 error_message=CASE WHEN s.state='pending' THEN s.error_message END,
 error_code=NULL, finished_at=NULL,
 requested_at=CASE WHEN s.state='pending' THEN s.requested_at ELSE excluded.requested_at END,
 next_attempt_at=CASE WHEN s.state='pending' THEN s.next_attempt_at ELSE excluded.next_attempt_at END
 WHERE s.product_tenant_id IS NOT DISTINCT FROM excluded.product_tenant_id
 AND s.product_id IS NOT DISTINCT FROM excluded.product_id
 RETURNING request_seq`

// Enqueue 分配库内单表的单调序号。产品归属写入后不可修改。
func (s Registry) Enqueue(ctx context.Context, t schema.Target) (int64, error) {
	var seq int64
	now := s.Clock.Now()
	err := s.DB.InTx(ctx, func(ctx context.Context) error {
		result := s.DB.Conn(ctx).Raw(enqueueSQL, s.IDs.New(), t.Database, t.Stable, optional(t.Product.TenantID),
			optional(t.Product.ProductID), now, now).Scan(&seq)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return schema.ErrConflict
		}
		return nil
	}, db.TenantOptional())
	if err != nil {
		return 0, fmt.Errorf("提交 schema_request: %w", err)
	}
	return seq, nil
}

const statusSQL = `SELECT handled_seq,state,COALESCE(error_code,'') FROM schema_request
 WHERE database_name=? AND stable_name=?`

// Status 在同一快照内读出处理序号和最终状态。
func (s Registry) Status(ctx context.Context, t schema.Target) (handled int64, state, code string, err error) {
	err = s.DB.InTx(ctx, func(ctx context.Context) error {
		return s.DB.Conn(ctx).Raw(statusSQL, t.Database, t.Stable).Row().Scan(&handled, &state, &code)
	}, db.ReadOnly(), db.TenantOptional())
	if err != nil {
		err = fmt.Errorf("读取 schema_request: %w", err)
	}
	return handled, state, code, err
}

// Probe 验证补偿表实际可访问。
func (s Registry) Probe(ctx context.Context) error {
	return s.DB.InTx(ctx, func(ctx context.Context) error {
		var ok bool
		return s.DB.Conn(ctx).Raw("SELECT EXISTS (SELECT 1 FROM schema_request LIMIT 1)").Scan(&ok).Error
	}, db.ReadOnly(), db.TenantOptional())
}

type requestRow struct {
	DatabaseName, StableName   string
	ProductTenantID, ProductID uuid.NullUUID
	RequestSeq, Attempts       int64
}

const dueSQL = `SELECT database_name, stable_name, product_tenant_id, product_id, request_seq, attempts
 FROM schema_request WHERE state='pending' AND next_attempt_at<=?
 ORDER BY next_attempt_at, id LIMIT 32`

// Due 在短只读事务内列出应处理请求，不在 TDengine 或 product 调用期间持有锁。
func (s Registry) Due(ctx context.Context) ([]schema.Request, time.Duration, error) {
	now := s.Clock.Now()
	var rows []requestRow
	var oldest sql.NullTime
	err := s.DB.InTx(ctx, func(ctx context.Context) error {
		tx := s.DB.Conn(ctx)
		if err := tx.Raw(dueSQL, now).Scan(&rows).Error; err != nil {
			return err
		}
		return tx.Raw("SELECT min(requested_at) FROM schema_request WHERE state='pending'").Row().Scan(&oldest)
	}, db.ReadOnly(), db.TenantOptional())
	if err != nil {
		return nil, 0, fmt.Errorf("获取到期补偿请求: %w", err)
	}
	requests := make([]schema.Request, 0, len(rows))
	for _, row := range rows {
		requests = append(requests, schema.Request{
			Target: schema.Target{
				Database: row.DatabaseName, Stable: row.StableName,
				Product: schema.Key{TenantID: row.ProductTenantID.UUID, ProductID: row.ProductID.UUID},
			},
			Sequence: row.RequestSeq, Attempts: row.Attempts,
		})
	}
	var age time.Duration
	if oldest.Valid {
		age = max(0, now.Sub(oldest.Time))
	}
	return requests, age, nil
}

const retrySQL = `UPDATE schema_request SET attempts=attempts+1, next_attempt_at=?,error_message=?, updated_at=now()
 WHERE database_name=? AND stable_name=? AND state='pending'
 AND handled_seq<? AND request_seq>=? AND attempts=?`

// 同一行在处理期间可能已有新序号。旧结果只能推进 handled_seq，不能覆盖新的待处理请求。
const completeSQL = `UPDATE schema_request SET
 handled_seq=@seq,updated_at=now(),
 state=CASE WHEN request_seq=@seq THEN @state ELSE 'pending' END,
 error_code=CASE WHEN request_seq=@seq THEN NULLIF(@code,'') END,
 error_message=CASE WHEN request_seq=@seq THEN NULLIF(@message,'') END,
 finished_at=CASE WHEN request_seq=@seq THEN CAST(@at AS timestamptz) END,
 next_attempt_at=CASE WHEN request_seq>@seq THEN CAST(@at AS timestamptz) END,
 requested_at=CASE WHEN request_seq=@seq THEN requested_at ELSE CAST(@at AS timestamptz) END,
 attempts=CASE WHEN request_seq=@seq THEN attempts ELSE 0 END
 WHERE database_name=@database AND stable_name=@stable AND state='pending'
 AND handled_seq<@seq AND request_seq>=@seq`

func (s Registry) completeRequest(tx *gorm.DB, r *schema.Request, operationErr error) error {
	now := s.Clock.Now()
	code := schema.FailureCode(operationErr)
	state, message := "done", ""
	var result *gorm.DB
	if operationErr != nil {
		state = "failed"
		// 只保存归类后的安全信息，避免驱动把 SQL、连接参数或消息原文带入错误字段。
		message = code
		if code == "" {
			message = "依赖暂时不可用，等待重试"
		}
	}
	if operationErr != nil && code == "" {
		backoff := min(30*time.Second, time.Second<<min(r.Attempts, 5))
		result = tx.Exec(retrySQL, now.Add(backoff), message, r.Database, r.Stable, r.Sequence, r.Sequence, r.Attempts)
	} else {
		result = tx.Exec(completeSQL, sql.Named("seq", r.Sequence), sql.Named("state", state), sql.Named("code", code),
			sql.Named("message", message), sql.Named("at", now),
			sql.Named("database", r.Database), sql.Named("stable", r.Stable))
	}
	if result.Error != nil {
		return fmt.Errorf("提交 schema_request 处理结果: %w", result.Error)
	}
	if result.RowsAffected != 1 {
		return errors.New("补偿请求已被其他处理者推进")
	}
	return nil
}
