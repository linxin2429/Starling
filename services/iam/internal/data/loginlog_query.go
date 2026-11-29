package data

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// LoginLogReader 实现 biz.LoginLogReader：在调用方租户的事务内读取 login_log（窗口与键集条件见 audit_query.go）。
type LoginLogReader struct{ d *Data }

var _ biz.LoginLogReader = (*LoginLogReader)(nil)

// NewLoginLogReader 创建登录日志查询端口。
func NewLoginLogReader(d *Data) *LoginLogReader { return &LoginLogReader{d: d} }

// GetLoginLog 实现 biz.LoginLogReader。
func (r *LoginLogReader) GetLoginLog(ctx context.Context, tenantID, id uuid.UUID, w biz.TimeWindow,
) (*biz.LoginLog, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var row loginLogModel
	err = logWindow(tx.Select(loginLogColumns), tenantID, w).Where("id = ?", id).Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrLoginLogNotFound
	}
	if err != nil {
		return nil, wrap("读取登录日志", err)
	}
	return loginLogFromRow(&row)
}

// ListLoginLogs 实现 biz.LoginLogReader：过滤字段为等值条件（client_ip 无索引，只在窗口内过滤）。
func (r *LoginLogReader) ListLoginLogs(ctx context.Context, tenantID uuid.UUID, q biz.LoginLogQuery,
) ([]*biz.LoginLog, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	db := loginLogFilter(logWindow(tx.Select(loginLogColumns), tenantID, q.Window), q.Filter)
	if db, err = logKeyset(db, q.After, q.Limit); err != nil {
		return nil, err
	}
	var rows []loginLogModel
	if err := db.Find(&rows).Error; err != nil {
		return nil, wrap("列出登录日志", err)
	}
	out := make([]*biz.LoginLog, len(rows))
	for i := range rows {
		if out[i], err = loginLogFromRow(&rows[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// loginLogFilter 追加登录日志的过滤条件（零值字段不过滤）。
func loginLogFilter(q *gorm.DB, f biz.LoginLogFilter) *gorm.DB {
	if f.UserID != uuid.Nil {
		q = q.Where("user_id = ?", f.UserID)
	}
	if f.Username != "" {
		q = q.Where("username = ?", f.Username)
	}
	if f.Event != "" {
		q = q.Where("event = ?", string(f.Event))
	}
	if f.Result != "" {
		q = q.Where("result = ?", string(f.Result))
	}
	if f.ClientIP.IsValid() {
		q = q.Where("client_ip = ?::inet", f.ClientIP.String())
	}
	return q
}
