package data

import (
	"context"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Diagnostics 只在单会话读取中加载轨迹，目录刷新只读取活动状态。
func (s *Store) Diagnostics(ctx context.Context, f catalog.Query) ([]catalog.Diagnostic, error) {
	var rows []struct {
		Stamp                                  stamp `gorm:"embedded"`
		RuleID, BindingID, VersionID, DeviceID string
		ExpiresAt                              time.Time
		MaxRecords, UsedRecords, UsedBytes     int64
	}
	err := s.InTx(ctx, f.TenantID, func(ctx context.Context) error {
		q := s.DB.Conn(ctx).Table("rule_diagnostic d").Where("d.deleted_at IS NULL")
		if f.RuleID == "" {
			q = q.Where("d.expires_at>? AND d.used_records<d.max_records AND d.used_bytes<1048576", s.now())
		}
		q, err := list(q, f, map[string]db.FilterColumn{})
		if err != nil {
			return err
		}
		return db.MapError(q.Select(stampColumns + `,d.rule_id,d.binding_id,d.version_id,d.device_id,
   d.expires_at,d.max_records,d.used_records,d.used_bytes`).Scan(&rows).Error)
	})
	if err != nil {
		return nil, err
	}
	out := make([]catalog.Diagnostic, len(rows))
	for i := range rows {
		r := &rows[i]
		out[i] = catalog.Diagnostic{
			Stamp: r.Stamp.domain(), RuleID: r.RuleID, BindingID: r.BindingID,
			VersionID: r.VersionID, DeviceID: r.DeviceID, MaxRecords: r.MaxRecords,
			UsedRecords: r.UsedRecords,
			UsedBytes:   r.UsedBytes, ExpiresAt: r.ExpiresAt,
		}
		if f.ID != "" {
			out[i].Trace, err = s.traces(ctx, f.TenantID, f.ID)
			if err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func (s *Store) traces(ctx context.Context, tenant, id string) ([]ruleengine.Trace, error) {
	var rows []struct{ Trace []byte }
	err := s.InTx(ctx, tenant, func(ctx context.Context) error {
		return db.MapError(s.DB.Conn(ctx).Raw(`SELECT trace FROM rule_diagnostic_event
   WHERE tenant_id=? AND diagnostic_id=? AND created_at>? ORDER BY created_at,id LIMIT 1000`,
			tenant, id, s.now().Add(-24*time.Hour)).Scan(&rows).Error)
	})
	if err != nil {
		return nil, err
	}
	var out []ruleengine.Trace
	for _, row := range rows {
		var traces []ruleengine.Trace
		if err := decode(row.Trace, &traces); err != nil {
			return nil, err
		}
		out = append(out, traces...)
	}
	return out, nil
}

// CreateDiagnostic 与目录版本同锁裁决每租户最多五个活动会话。
func (s *Store) CreateDiagnostic(ctx context.Context, d catalog.Diagnostic) error {
	if err := s.bump(ctx, d.TenantID); err != nil {
		return err
	}
	owner := "user:" + strings.TrimPrefix(d.Creator, "user:")
	q := s.DB.Conn(ctx).Exec(`INSERT INTO rule_diagnostic
  (id,tenant_id,rule_id,binding_id,version_id,device_id,expires_at,max_records,used_records,used_bytes,
   created_at,updated_at,created_by,updated_by)
  SELECT ?,?,?,?,?,?,?,?,0,0,?,?,?,? WHERE (SELECT COUNT(*) FROM rule_diagnostic
   WHERE tenant_id=? AND deleted_at IS NULL AND used_records<max_records AND used_bytes<1048576 AND expires_at>?)<5`,
		d.ID, d.TenantID, d.RuleID, d.BindingID, d.VersionID, d.DeviceID, d.ExpiresAt, d.MaxRecords,
		d.CreatedAt, d.UpdatedAt, owner, owner, d.TenantID, s.now())
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	if q.RowsAffected == 0 {
		return errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "活动诊断会话已达上限")
	}
	return nil
}

// DeleteDiagnostic 即时停止采样，不允许再读会话。
func (s *Store) DeleteDiagnostic(ctx context.Context, d catalog.Diagnostic) error {
	if err := s.bump(ctx, d.TenantID); err != nil {
		return err
	}
	now := s.now()
	return changed(s.DB.Conn(ctx).Exec(`UPDATE rule_diagnostic SET deleted_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND rule_id=? AND id=? AND deleted_at IS NULL`,
		now, now, "user:"+d.Updater, d.TenantID, d.RuleID, d.ID))
}

func (s *Store) bump(ctx context.Context, tenant string) error {
	return changed(s.DB.Conn(ctx).Exec(`UPDATE rule_catalog SET generation=generation+1,
  updated_at=?,updated_by=? WHERE tenant_id=?`, s.now(), system, tenant))
}

// Record 由执行事务提交，只保留节点 ID、路径、真值及稳定原因。
func (s *Store) Record(ctx context.Context, e workflow.ExecutionView) error {
	if e.ObjectType != "DEVICE" || len(e.Trace) == 0 {
		return nil
	}
	raw, err := encode(e.Trace)
	if err != nil {
		return err
	}
	now := s.now()
	tx := s.DB.Conn(ctx)
	var updated []string
	result := tx.Raw(`UPDATE rule_diagnostic
 SET used_records=used_records+1,used_bytes=used_bytes+?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND rule_id=? AND binding_id=? AND version_id=? AND device_id=?
 AND deleted_at IS NULL AND expires_at>? AND used_records<max_records AND used_bytes+?<=1048576
 RETURNING id`,
		len(raw), now, system, e.TenantID, e.RuleID, e.BindingID, e.VersionID, e.ObjectID, now, len(raw)).Scan(&updated)
	if result.Error != nil {
		return db.MapError(result.Error)
	}
	for _, id := range updated {
		if err := changed(tx.Exec(`INSERT INTO rule_diagnostic_event
   (id,tenant_id,diagnostic_id,execution_id,trace,created_at,updated_at,created_by,updated_by)
    VALUES(?,?,?,?,?,?,?,?,?)`, idgen.New(), e.TenantID, id, e.ID, raw, now, now, system, system)); err != nil {
			return err
		}
	}
	return nil
}

// Clean 对已处理的临时证据作分批清理。业务主键、活跃游标及未决投递不在此列。
func (s *Store) Clean(ctx context.Context, tenant string, at time.Time) error {
	return s.InTx(ctx, tenant, func(ctx context.Context) error {
		tx := s.DB.Conn(ctx)
		rules := []struct {
			table, where string
			cutoff       time.Time
		}{
			{"rule_request", "expires_at<?", at},
			{"rule_replica", "lease_until<?", at.Add(-time.Hour)},
			{
				"rule_webhook_input", "execution_id IS NOT NULL AND accepted_at<?",
				at.Add(-7 * 24 * time.Hour),
			},
			{"rule_diagnostic", "expires_at<?", at.Add(-24 * time.Hour)},
			{"rule_stage", "completed_at<?", at.Add(-24 * time.Hour)},
			// 单次等待与观测间隔最长 7 天，更早的界限不再影响任何窗口。
			{"rule_device_gap", "gap_end<?", at.Add(-30 * 24 * time.Hour)},
		}
		for _, rule := range rules {
			// 选中的行可能在等锁期间被更新，外层重复条件，按提交后的值再判断一次。
			expired := " FROM " + rule.table + " WHERE tenant_id=? AND " + rule.where
			stmt := "DELETE" + expired + " AND id IN (SELECT id" + expired + " ORDER BY id LIMIT 500)"
			if err := db.MapError(tx.Exec(stmt, tenant, rule.cutoff, tenant, rule.cutoff).Error); err != nil {
				return err
			}
		}
		return db.MapError(tx.Exec(`DELETE FROM rule_stage WHERE tenant_id=? AND id IN (
   SELECT a.id FROM rule_stage a JOIN rule_release r ON r.tenant_id=a.tenant_id AND r.id=a.release_id
   WHERE a.tenant_id=? AND r.state IN ('FAILED','CANCELED') LIMIT 500)`, tenant, tenant).Error)
	})
}
