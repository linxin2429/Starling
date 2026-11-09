package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/puddle/v2"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// 常用 SQLSTATE（https://www.postgresql.org/docs/17/errcodes-appendix.html）。
const (
	SQLStateUniqueViolation      = "23505"
	SQLStateCheckViolation       = "23514"
	SQLStateNotNullViolation     = "23502"
	SQLStateSerializationFailure = "40001"
	SQLStateDeadlockDetected     = "40P01"
	SQLStateQueryCanceled        = "57014"
	SQLStateLockNotAvailable     = "55P03"
	SQLStateInsufficientPriv     = "42501"
	SQLStateDuplicateTable       = "42P07"
	SQLStateUndefinedTable       = "42P01"
)

// 错误元数据键。
const (
	// MetaConstraint 为违反的约束名（如 uk_device_product_id_name），供 data 层翻译为领域错误。
	MetaConstraint = "constraint"
	// MetaSQLState 为 PostgreSQL 的 SQLSTATE。
	MetaSQLState = "sqlstate"
)

// MapError 把 GORM / database/sql / pgx / PostgreSQL 错误映射为 errorx 领域错误，原始错误保留为 Cause：
//
//	ErrRecordNotFound / ErrNoRows     → NOT_FOUND
//	23505                             → ALREADY_EXISTS（metadata 带约束名）
//	23514 / 23502 / 22xxx             → INVALID_ARGUMENT
//	40001 / 40P01                     → CONFLICT（ABORTED，可重试）
//	57014 / 55P03                     → TIMEOUT（DEADLINE_EXCEEDED）
//	42501（含 RLS 拒绝写入）          → PERMISSION_DENIED
//	08xxx / 53xxx / 57P0x / 网络错误  → UNAVAILABLE
//	context 取消 / 超时               → CANCELED / TIMEOUT
//	其他                              → INTERNAL
//
// nil 返回 nil；已是 *errorx.Error 的错误原样返回。data 层可在此基础上按约束名翻译为更具体的领域错误。
func MapError(err error) error {
	if err == nil {
		return nil
	}
	var xe *errorx.Error
	if errors.As(err, &xe) {
		return err
	}
	if errors.Is(err, gorm.ErrRecordNotFound) || errors.Is(err, sql.ErrNoRows) || errors.Is(err, pgx.ErrNoRows) {
		return errorx.NotFound(errorx.ReasonNotFound, "记录不存在").WithCause(err)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return mapPgError(pgErr, err)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return errorx.From(err)
	}
	var netErr net.Error
	if pgconn.Timeout(err) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return errorx.DeadlineExceeded(errorx.ReasonTimeout, "数据库操作超时").WithCause(err)
	}
	if isConnectionError(err) {
		return errorx.Unavailable(errorx.ReasonUnavailable, "数据库暂不可用").WithCause(err)
	}
	return errorx.Internal(errorx.ReasonInternal, "数据库内部错误").WithCause(err)
}

// mapPgError 按 SQLSTATE 映射服务端错误。
func mapPgError(pgErr *pgconn.PgError, err error) error {
	code := pgErr.Code
	switch {
	case code == SQLStateUniqueViolation:
		return errorx.AlreadyExists(errorx.ReasonAlreadyExists, "记录已存在").
			WithMetadata(MetaConstraint, pgErr.ConstraintName, MetaSQLState, code).WithCause(err)
	case code == SQLStateCheckViolation || code == SQLStateNotNullViolation || strings.HasPrefix(code, "22"):
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "数据不满足约束").
			WithMetadata(MetaConstraint, pgErr.ConstraintName, MetaSQLState, code).WithCause(err)
	case code == SQLStateSerializationFailure || code == SQLStateDeadlockDetected:
		return errorx.Aborted(errorx.ReasonConflict, "并发冲突，请重试").
			WithMetadata(MetaSQLState, code).WithCause(err)
	case code == SQLStateQueryCanceled || code == SQLStateLockNotAvailable:
		return errorx.DeadlineExceeded(errorx.ReasonTimeout, "数据库操作超时").
			WithMetadata(MetaSQLState, code).WithCause(err)
	case code == SQLStateInsufficientPriv:
		return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "无权访问该数据").
			WithMetadata(MetaSQLState, code).WithCause(err)
	case strings.HasPrefix(code, "08") || strings.HasPrefix(code, "53") || strings.HasPrefix(code, "57P0"):
		return errorx.Unavailable(errorx.ReasonUnavailable, "数据库暂不可用").
			WithMetadata(MetaSQLState, code).WithCause(err)
	default:
		return errorx.Internal(errorx.ReasonInternal, "数据库内部错误").
			WithMetadata(MetaSQLState, code).WithCause(err)
	}
}

// isConnectionError 判断是否为连接类错误（建连失败、网络中断、连接或连接池已关闭）。
func isConnectionError(err error) bool {
	var connErr *pgconn.ConnectError
	if errors.As(err, &connErr) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, puddle.ErrClosedPool) || errors.Is(err, net.ErrClosed) ||
		errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone)
}

// SQLState 返回错误链中 PostgreSQL 错误的 SQLSTATE；没有时返回空串。
func SQLState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

// IsRetryable 判断错误是否为可整体重试事务的并发冲突（40001 序列化失败、40P01 死锁）。
func IsRetryable(err error) bool {
	switch SQLState(err) {
	case SQLStateSerializationFailure, SQLStateDeadlockDetected:
		return true
	default:
		return false
	}
}

// IsUniqueViolation 判断错误是否为唯一约束冲突；constraint 非空时还要求约束名一致。
func IsUniqueViolation(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != SQLStateUniqueViolation {
		return false
	}
	return constraint == "" || pgErr.ConstraintName == constraint
}
