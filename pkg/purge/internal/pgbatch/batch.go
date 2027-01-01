// Package pgbatch 在只删账号的租户事务内执行一批删除。运行时和清单集成测试共用同一条语句。
package pgbatch

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
)

// Target 由经核实的删除范围与编译进服务的清单生成。
type Target struct {
	Table, TenantColumn, FilterColumn string
	Key                               []string
	Tenant                            uuid.UUID
	IDs                               []uuid.UUID
	Cursor                            []string
}

// Result 返回已删行数与租户级下一批的排他下界。
type Result struct {
	Deleted int64
	Cursor  []string
}

func (t Target) validate() error {
	if t.Tenant == uuid.Nil || len(t.Key) < 1 || len(t.Key) > 2 {
		return errors.New("purge: 租户或主键非法")
	}
	for _, name := range append([]string{t.Table, t.TenantColumn}, t.Key...) {
		if err := db.ValidateIdentifier(name); err != nil {
			return err
		}
	}
	if t.FilterColumn != "" {
		if len(t.IDs) == 0 || len(t.IDs) > 500 || len(t.Cursor) > 0 {
			return errors.New("purge: 设备或产品删除范围非法")
		}
		return db.ValidateIdentifier(t.FilterColumn)
	}
	if len(t.IDs) > 0 || len(t.Cursor) > 0 && len(t.Cursor) != len(t.Key) {
		return errors.New("purge: 租户删除范围非法")
	}
	return nil
}

func (t Target) where(alias string, cursor bool) (string, []any) {
	sql, args := alias+t.TenantColumn+" = ?", []any{t.Tenant}
	if t.FilterColumn != "" {
		return sql + " AND " + alias + t.FilterColumn + " = ANY(?)", append(args, db.Array(t.IDs))
	}
	if !cursor || len(t.Cursor) == 0 {
		return sql, args
	}
	for _, v := range t.Cursor {
		args = append(args, v)
	}
	return sql + " AND (" + strings.Join(t.Key, ",") + ") > (?" + strings.Repeat(",?", len(t.Key)-1) + ")", args
}

// Exists 用删除语句相同的筛选条件只读探测。核零时传空游标。
func Exists(tx *gorm.DB, t Target) (bool, error) {
	if err := t.validate(); err != nil {
		return false, err
	}
	where, args := t.where("", true)
	var found bool
	err := tx.Raw("SELECT EXISTS(SELECT 1 FROM "+t.Table+" WHERE "+where+")", args...).Scan(&found).Error
	return found, err
}

// Delete 只在持有许可的事务中调用。显式按真实类型排序，避免把时间戳或数值按文本比较。
func Delete(tx *gorm.DB, t Target, limit int) (Result, error) {
	if err := t.validate(); err != nil {
		return Result{}, err
	}
	if limit < 1 || limit > 1000 {
		return Result{}, errors.New("purge: 删除行数超限")
	}
	where, args := t.where("", true)
	filter, params := t.where("c.", false)
	args = append(append(args, limit), params...)
	keys := strings.Join(t.Key, ",")
	matches := make([]string, 0, len(t.Key))
	for _, k := range t.Key {
		matches = append(matches, "c."+k+"=b."+k)
	}
	stmt := "WITH b AS MATERIALIZED (SELECT " + keys + " FROM " + t.Table + " WHERE " + where +
		" ORDER BY " + keys + " LIMIT ?), dropped AS (DELETE FROM " + t.Table + " c USING b WHERE " +
		filter + " AND " + strings.Join(matches, " AND ") + " RETURNING c." + strings.Join(t.Key, ",c.") +
		") SELECT COUNT(*) AS deleted, (SELECT array_to_json(ARRAY[" +
		strings.Join(t.Key, "::text,") + "::text])::text FROM dropped ORDER BY " +
		strings.Join(t.Key, " DESC,") + " DESC LIMIT 1) AS last_key FROM dropped"
	var row struct {
		Deleted int64
		LastKey string
	}
	if err := tx.Raw(stmt, args...).Scan(&row).Error; err != nil {
		return Result{}, err
	}
	result := Result{Deleted: row.Deleted}
	if row.Deleted > 0 && t.FilterColumn == "" {
		if err := json.Unmarshal([]byte(row.LastKey), &result.Cursor); err != nil {
			return Result{}, err
		}
	}
	return result, nil
}
