package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// SecurityRepo 使用业务池写入和清理，平台池仅持有候选列的读取授权。
type SecurityRepo struct {
	d        *Data
	writer   *outbox.Writer
	platform *db.DB
}

// NewSecurityRepo 绑定两种部署账号。
func NewSecurityRepo(d *Data, w *outbox.Writer, platform *db.DB) *SecurityRepo {
	return &SecurityRepo{d: d, writer: w, platform: platform}
}

// 对封口和接收使用同一事务级互斥键。锁等待后重新读取注入时钟，不能用事务开始时间绕过封口。
func (r *SecurityRepo) lockWindow(ctx context.Context, tenant uuid.UUID, end time.Time) (*gorm.DB, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	key := "security:" + tenant.String() + ":" + end.UTC().Format(time.RFC3339)
	if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?,0))", key).Error; err != nil {
		return nil, wrap("锁定安全窗口", err)
	}
	return tx, nil
}

// AcceptWindow 明确区分重复、冲突与迟到，不允许修订已接管的桶。
func (r *SecurityRepo) AcceptWindow(ctx context.Context, w biz.SecurityWindow) (bool, error) {
	w.Start, w.End = w.Start.UTC(), w.End.UTC()
	b, err := json.Marshal(w, json.Deterministic(true))
	if err != nil {
		return false, fmt.Errorf("编码窗口摘要: %w", err)
	}
	sum := sha256.Sum256(b)
	tx, err := r.lockWindow(ctx, w.TenantID, w.End)
	if err != nil {
		return false, err
	}
	now, by := r.d.now(), biz.CreatedBy(ctx)
	if now.Before(w.End) {
		return false, biz.InvalidField("window_end", "上报窗口尚未结束")
	}
	if now.Before(w.End.Add(biz.SecurityDelay)) {
		res := tx.Exec(`INSERT INTO device_security_window
			(id,tenant_id,boot_id,window_start,window_end,request_id,request_digest,auth_failures,
			 short_sessions,complete,retired,created_at,updated_at,created_by,updated_by)
			SELECT ?,?,?,?,?,?,?,?,?,?,?,?,?,?,? WHERE NOT EXISTS (
				SELECT 1 FROM security_sample WHERE tenant_id=? AND window_end=? AND scope='MQTT')
			ON CONFLICT DO NOTHING`, r.d.ids.New(), w.TenantID, w.BootID, w.Start, w.End, w.RequestID, sum[:],
			w.AuthFailures, w.ShortSessions, w.Complete, w.Retired, now, now, by, by, w.TenantID, w.End)
		if res.Error != nil {
			return false, wrap("接收安全窗口", res.Error)
		}
		if res.RowsAffected == 1 {
			return false, r.recordSource(tx, w, now, by)
		}
	}
	var old []struct{ RequestDigest []byte }
	err = tx.Raw(`SELECT request_digest FROM device_security_window WHERE tenant_id=?
		AND ((boot_id=? AND window_start=?) OR request_id=?) LIMIT 2`,
		w.TenantID, w.BootID, w.Start, w.RequestID).Scan(&old).Error
	switch {
	case err != nil:
		return false, wrap("核对安全窗口", err)
	case len(old) == 0:
		return false, biz.ErrSecurityWindowClosed
	case len(old) != 1 || !bytes.Equal(old[0].RequestDigest, sum[:]):
		return false, biz.ErrConflict
	default:
		return true, nil
	}
}

// 未退场实例的最后参与证据与不可变窗口原子提交。清理原始计数不得把漏报变成退场。
func (r *SecurityRepo) recordSource(tx *gorm.DB, w biz.SecurityWindow, now time.Time, by string) error {
	if !w.Retired {
		return wrap("记录采样实例", tx.Exec(`INSERT INTO device_security_source
   (id,tenant_id,boot_id,last_end,created_at,updated_at,created_by,updated_by)
   VALUES (?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,boot_id) DO UPDATE SET
   last_end=excluded.last_end,updated_at=excluded.updated_at,updated_by=excluded.updated_by
   WHERE device_security_source.last_end<excluded.last_end`,
			r.d.ids.New(), w.TenantID, w.BootID, w.End, now, now, by, by).Error)
	}
	// 窗口键按分钟唯一且首尾对齐，5 个不同的完整零桶才能共同证明连续无活动。
	res := tx.Exec(`DELETE FROM device_security_source WHERE tenant_id=? AND boot_id=? AND last_end=?
  AND 5=(SELECT count(*) FROM device_security_window WHERE tenant_id=? AND boot_id=?
   AND window_end>? AND window_end<=? AND complete AND auth_failures=0 AND short_sessions=0
   AND (NOT retired OR window_end=?))`,
		w.TenantID, w.BootID, w.Start, w.TenantID, w.BootID, w.End.Add(-5*time.Minute), w.End, w.End)
	if res.Error != nil {
		return wrap("确认采样退场", res.Error)
	}
	if res.RowsAffected != 1 {
		return biz.InvalidField("retired", "缺少连续五个完整零桶")
	}
	return nil
}

// RecentWindows 在封口后读取当前与前一分钟的计数，并补入漏报实例的最后参与时间。
// 超过计数保留期仍未退场的实例没有可用计数，只能作为缺报证据。
func (r *SecurityRepo) RecentWindows(ctx context.Context, tenant uuid.UUID, end time.Time) (
	[]biz.SecurityWindow, error,
) {
	tx, err := r.lockWindow(ctx, tenant, end)
	if err != nil {
		return nil, err
	}
	if r.d.now().Before(end.Add(biz.SecurityDelay)) {
		return nil, biz.ErrSecurityWindowClosed
	}
	var rows []biz.SecurityWindow
	err = tx.Raw(`SELECT tenant_id,boot_id,request_id,window_start AS "start",window_end AS "end",
		auth_failures,short_sessions,complete,retired FROM device_security_window
		WHERE tenant_id=? AND window_end BETWEEN ? AND ?
 UNION ALL SELECT tenant_id,boot_id,NULL,NULL,last_end,NULL,NULL,false,false
 FROM device_security_source WHERE tenant_id=? AND last_end<?`,
		tenant, end.Add(-time.Minute), end, tenant, end.Add(-time.Minute)).Scan(&rows).Error
	return rows, wrap("读取安全窗口", err)
}

// DeviceUsage 灰度迁移期间原列是新旧实例共同维护的权威计数。
func (r *SecurityRepo) DeviceUsage(ctx context.Context, tenant uuid.UUID) (int64, bool, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, false, err
	}
	var value int64
	res := tx.Raw("SELECT device_count FROM device_tenant_usage WHERE tenant_id=?", tenant).Scan(&value)
	return value, res.RowsAffected > 0, wrap("读取设备实际用量", res.Error)
}

func securityPayload(tenant uuid.UUID, s biz.SecuritySample) (*eventv1.SecuritySample, string, error) {
	p := &eventv1.SecuritySample{
		SubjectId: tenant.String(), Value: s.Value, Limit: s.Limit, Complete: s.Complete,
		WindowStart: timestamppb.New(s.Start), WindowEnd: timestamppb.New(s.End),
		Scope: eventv1.SecuritySample_SCOPE_MQTT,
	}
	switch s.Kind {
	case biz.SecurityAuth:
		p.Kind = eventv1.SecuritySample_KIND_AUTH_FAILURE
	case biz.SecurityFlap:
		p.Kind = eventv1.SecuritySample_KIND_CONNECTION_FLAP
	case biz.SecurityQuota:
		p.Kind, p.Scope = eventv1.SecuritySample_KIND_QUOTA_NEAR_LIMIT, eventv1.SecuritySample_SCOPE_DEVICE_COUNT
		return p, "DEVICE_COUNT", nil
	default:
		return nil, "", biz.InvalidField("kind", "设备服务不能发布此类型的安全样本")
	}
	return p, "MQTT", nil
}

// AppendSample 在同一事务中归档与登记 outbox。重入只确认既有样本，不重复生成信封。
func (r *SecurityRepo) AppendSample(ctx context.Context, tenant uuid.UUID, s biz.SecuritySample) (bool, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return false, err
	}
	p, scope, err := securityPayload(tenant, s)
	if err != nil {
		return false, err
	}
	now, by, eventID := r.d.now(), biz.CreatedBy(ctx), r.d.ids.New()
	res := tx.Exec(`INSERT INTO security_sample (id,tenant_id,kind,scope,subject_id,window_start,window_end,
		value,limit_value,complete,resolved,event_id,created_at,updated_at,created_by,updated_by)
		VALUES (?,?,?,?,?,?,?,?,?,?,false,?,?,?,?,?) ON CONFLICT (tenant_id,kind,scope,subject_id,window_end)
		DO NOTHING`, r.d.ids.New(), tenant, string(s.Kind), scope, tenant, s.Start, s.End, s.Value, s.Limit, s.Complete,
		eventID, now, now, by, by)
	if res.Error != nil || res.RowsAffected == 0 {
		return false, wrap("持久化安全样本", res.Error)
	}
	n := domainNotice{
		tenant: tenant, subject: tenant, aggregate: "security",
		entity: "security", action: "sampled", payload: p,
	}
	if err := n.publish(ctx, r.d, tx, r.writer, eventID); err != nil {
		return false, err
	}
	return true, nil
}
