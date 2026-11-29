package data

import (
	"context"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// 登录日志列的长度上限（字符，与迁移的 CHECK 约束一致）与结果取值。
const (
	loginLogMaxUsername   = 128
	loginLogMaxTenantCode = 32
	loginLogResultSucceed = "succeeded"
	loginLogResultFailed  = "failed"
)

// LoginLogWriter 实现 biz.LoginLogWriter：只追加写入 login_log（认证流程直接写入，不经 NATS，设计第 8.2 节）。
type LoginLogWriter struct{ d *Data }

var _ biz.LoginLogWriter = (*LoginLogWriter)(nil)

// NewLoginLogWriter 创建登录日志写入器。
func NewLoginLogWriter(d *Data) *LoginLogWriter { return &LoginLogWriter{d: d} }

// WriteLoginLog 实现 biz.LoginLogWriter：ID 为 e.At 时刻的 UUIDv7，created_at = updated_at = e.At（UTC）；
// 登录名截断到 128 字符、尝试的租户编码截断到 32 字符；必须在 e.TenantID 的事务内调用（RLS）。
func (w *LoginLogWriter) WriteLoginLog(ctx context.Context, e biz.LoginLogEntry) error {
	tx, err := w.d.tx(ctx)
	if err != nil {
		return err
	}
	at := e.At.UTC()
	row := loginLogModel{
		ID: idgen.NewV7At(at), CreatedAt: at, TenantID: e.TenantID, UserID: loginLogOptionalID(e.UserID),
		Username: loginLogTruncate(e.Username, loginLogMaxUsername), Event: string(e.Event),
		Result: loginLogResultFailed, FailureReason: e.FailureReason, ClientIP: sessionIPColumn(e.ClientIP),
		UserAgent: e.UserAgent, SessionID: loginLogOptionalID(e.SessionID), UpdatedAt: at, CreatedBy: e.By,
		UpdatedBy: e.By,
	}
	if e.Succeeded {
		row.Result = loginLogResultSucceed
	}
	if e.AttemptedTenantCode != nil {
		code := loginLogTruncate(*e.AttemptedTenantCode, loginLogMaxTenantCode)
		row.AttemptedTenantCode = &code
	}
	if err := tx.Select(loginLogColumns).Create(&row).Error; err != nil {
		return wrap("写入登录日志", err)
	}
	return nil
}

// loginLogOptionalID 把 uuid.Nil 转换为 NULL。
func loginLogOptionalID(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

// loginLogTruncate 按字符（rune）截断到 n 个。
func loginLogTruncate(s string, n int) string {
	i := 0
	for pos := range s {
		if i == n {
			return s[:pos]
		}
		i++
	}
	return s
}
