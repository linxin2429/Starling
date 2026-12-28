package data

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// SecuritySampleRepo 只读取有可信租户归属的登录事实，不收集登录标识、IP 或凭据。
type SecuritySampleRepo struct{ d *Data }

// NewSecuritySampleRepo 创建认证失败样本仓储。
func NewSecuritySampleRepo(d *Data) *SecuritySampleRepo { return &SecuritySampleRepo{d: d} }

// CountLoginFailures 从认证路径同步保存的 login_log 汇总。白名单排除限流、依赖异常、要求验证码及密码过期等挑战。
// 未知租户尝试写在平台租户日志中，必须用 attempted_tenant_code 排除。
func (r *SecuritySampleRepo) CountLoginFailures(ctx context.Context, tid uuid.UUID,
	start, end time.Time,
) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	start = start.UTC()
	if !start.Equal(start.Truncate(time.Minute)) || !end.Equal(start.Add(time.Minute)) {
		return 0, errorx.InvalidField("window", "登录样本须为完整 UTC 分钟")
	}
	month := time.Date(start.Year(), start.Month(), 1, 0, 0, 0, 0, time.UTC)
	reasons := []string{
		biz.LoginFailBadCredentials, biz.LoginFailLocked, biz.LoginFailCaptchaInvalid,
		biz.LoginFailUserDisabled, biz.LoginFailIPDenied, biz.LoginFailUserChanged,
	}
	var count int64
	// 同一快照核实供数分区和聚合结果。无分区、待分离或边界异常时 HAVING 不返回行，
	// 与正常分区内没有失败记录的 count=0 区分。分区界值按同一会话时区与日期格式生成。
	err = tx.Raw(`SELECT count(*) FROM login_log
 WHERE tenant_id = ? AND created_at >= ? AND created_at < ?
   AND event = 'login' AND result = 'failed' AND attempted_tenant_code IS NULL AND failure_reason = ANY(?)
 HAVING EXISTS (
   SELECT 1 FROM pg_catalog.pg_inherits i JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid
   WHERE i.inhparent = 'login_log'::regclass AND NOT i.inhdetachpending
     AND i.inhrelid = to_regclass(?) AND c.relkind = 'r'
     AND pg_get_expr(c.relpartbound, c.oid) = format('FOR VALUES FROM (%L) TO (%L)', ?::timestamptz, ?::timestamptz)
 )`, tid, start, end, db.Array(reasons), db.PartitionName(TableLoginLog, month), month, month.AddDate(0, 1, 0)).
		Row().Scan(&count)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, errorx.Unavailable(errorx.ReasonUnavailable, "登录日志分区未完整覆盖采样窗口")
	}
	return count, wrap("统计登录失败", err)
}

// SaveLoginSample 以窗口唯一键与发布者竞争，只有首次插入者能在同事务内创建 outbox。
func (r *SecuritySampleRepo) SaveLoginSample(ctx context.Context, eventID uuid.UUID, s biz.LoginSecuritySample) (
	bool, error,
) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return false, err
	}
	now := r.d.now()
	res := tx.Exec(`INSERT INTO security_sample
 (id, tenant_id, kind, scope, subject_id, window_start, window_end, value, complete, resolved,
  event_id, created_at, updated_at, created_by, updated_by)
 VALUES (?, ?, 'auth_failure', 'iam', ?, ?, ?, ?, true, false, ?, ?, ?, 'system:iam', 'system:iam')
 ON CONFLICT (tenant_id, kind, scope, subject_id, window_end) DO NOTHING`,
		r.d.ids.New(), s.TenantID, s.TenantID, s.WindowStart, s.WindowEnd, s.Failures, eventID, now, now)
	return res.RowsAffected == 1, wrap("登记登录安全样本", res.Error)
}

// PurgeLoginSamples 只清理窗口和写入时间均已过保留期限的证据，单个租户单轮最多 5000 条。
func (r *SecuritySampleRepo) PurgeLoginSamples(ctx context.Context, tid uuid.UUID, before time.Time) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	res := tx.Exec(`WITH expired AS (
  SELECT id FROM security_sample
  WHERE tenant_id = ? AND kind = 'auth_failure' AND scope = 'iam' AND subject_id = ?
    AND window_end < ? AND created_at < ?
  ORDER BY window_end LIMIT 5000 FOR UPDATE SKIP LOCKED
 )
 DELETE FROM security_sample s USING expired WHERE s.tenant_id = ? AND s.id = expired.id`,
		tid, tid, before, before, tid)
	return res.RowsAffected, wrap("清理到期登录安全样本", res.Error)
}
