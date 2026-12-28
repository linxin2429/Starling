package pg

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
)

// Control 处理受租户 RLS 约束的策略和导出，平台账号只发现候选租户。
type Control struct {
	Evidence
	Audit                  *audit.Recorder
	Instance               string
	Platform               *db.DB
	MaxPolicies, MaxSeries int
}

// 同一请求同时到达时立即冲突，已有成功结果时返回最初的安全快照。
func lockRequest(tx *gorm.DB, r grant.Request, now time.Time) (bool, []byte, error) {
	var got bool
	key := r.TenantID.String() + "/" + r.Method + "/" + r.ID.String()
	if err := tx.Raw("SELECT pg_try_advisory_xact_lock(hashtextextended(?,0))", key).Scan(&got).Error; err != nil {
		return false, nil, err
	}
	if !got {
		return false, nil, errorx.Aborted(errorx.ReasonConflict, "请求正在处理")
	}
	const insert = `INSERT INTO data_request(id,tenant_id,method,request_id,principal,params_digest,
 expires_at,created_at,updated_at,created_by,updated_by)
 VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(tenant_id,method,request_id) DO NOTHING`
	result := tx.Exec(insert, idgen.New(), r.TenantID, r.Method, r.ID, r.Creator, r.Digest[:],
		now.Add(24*time.Hour), now, now, r.Creator, r.Creator)
	if result.Error != nil || result.RowsAffected == 1 {
		return false, nil, result.Error
	}
	var row struct {
		Principal, ResultType  string
		ParamsDigest, Response []byte
	}
	const q = `SELECT principal,result_type,params_digest,response FROM data_request
 WHERE tenant_id=? AND method=? AND request_id=? FOR UPDATE`
	if err := tx.Raw(q, r.TenantID, r.Method, r.ID).Scan(&row).Error; err != nil {
		return false, nil, err
	}
	if row.Principal != r.Creator || !bytes.Equal(row.ParamsDigest, r.Digest[:]) {
		return false, nil, errorx.InvalidField("request_id", "请求号的主体或参数不匹配")
	}
	if row.ResultType == "issued" {
		return false, nil, errorx.Aborted(errorx.ReasonConflict, "completed_not_replayable")
	}
	if row.ResultType != "response" {
		return false, nil, errorx.Aborted(errorx.ReasonConflict, "请求正在处理")
	}
	return true, row.Response, nil
}

func saveRequest(tx *gorm.DB, r grant.Request, out any) error {
	resultType := "issued"
	var body []byte
	if r.Method != "sign_export" {
		var err error
		resultType = "response"
		body, err = json.Marshal(out)
		if err != nil {
			return err
		}
		if len(body) > 64<<10 {
			return biz.ErrResponseSizeExceeded
		}
	}
	const q = `UPDATE data_request SET result_type=?,response=?
 WHERE tenant_id=? AND method=? AND request_id=? AND result_type='pending'`
	return aggregateCAS(tx.Exec(q, resultType, body, r.TenantID, r.Method, r.ID))
}

// mutate 只在已完成外部复核后进入，业务写和请求结果使用同一事务。
// 事务体成功退出但提交结果不确定时，调用方需先复查，不可自动重做签发。
func (c *Control) mutate[T any](ctx context.Context, r grant.Request, fn func(context.Context, *gorm.DB,
	time.Time) (T, error),
) (T, error) {
	var out T
	if r.TenantID == uuid.Nil || r.Creator == "" {
		return out, biz.ErrPermissionDenied
	}
	committed := false
	err := c.DB.InTx(db.WithTenant(ctx, r.TenantID.String()), func(ctx context.Context) error {
		tx := c.DB.Conn(ctx)
		now := c.Clock.Now().UTC().Truncate(time.Microsecond)
		if r.ID != uuid.Nil {
			duplicate, body, err := lockRequest(tx, r, now)
			if err != nil {
				return err
			}
			if duplicate {
				return json.Unmarshal(body, &out)
			}
		}
		var err error
		out, err = fn(ctx, tx, now)
		if err != nil {
			return err
		}
		if r.ID != uuid.Nil {
			if err := saveRequest(tx, r, out); err != nil {
				return err
			}
		}
		committed = true
		return nil
	})
	if err != nil {
		var zero T
		return zero, mutationError(err, committed)
	}
	return out, nil
}

func mutationError(err error, committed bool) error {
	if committed {
		return errorx.Internal(errorx.ReasonInternal, "提交结果未确认，请先查询").WithCause(err)
	}
	if _, ok := errors.AsType[*errorx.Error](err); ok {
		return err
	}
	return biz.ErrUnavailable.WithCause(err)
}

func usage(tx *gorm.DB, tenant uuid.UUID, by string, now time.Time) error {
	const q = `INSERT INTO data_tenant_usage(id,tenant_id,created_by,updated_by,created_at,updated_at)
 VALUES (?,?,?,?,?,?) ON CONFLICT(tenant_id) DO NOTHING`
	return tx.Exec(q, idgen.New(), tenant, by, by, now, now).Error
}
