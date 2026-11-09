package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/puddle/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// timeoutErr 是实现 net.Error 且 Timeout 为 true 的错误。
type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

func TestMapError(t *testing.T) {
	sentinel := errorx.NotFound("DEVICE_NOT_FOUND", "设备不存在")
	tests := []struct {
		name       string
		err        error
		wantCode   errorx.Code
		wantReason string
	}{
		{"no rows", fmt.Errorf("get: %w", pgx.ErrNoRows), errorx.CodeNotFound, errorx.ReasonNotFound},
		{"gorm not found", fmt.Errorf("take: %w", gorm.ErrRecordNotFound), errorx.CodeNotFound, errorx.ReasonNotFound},
		{"sql no rows", sql.ErrNoRows, errorx.CodeNotFound, errorx.ReasonNotFound},
		{"errorx passthrough", sentinel, errorx.CodeNotFound, "DEVICE_NOT_FOUND"},
		{"unique", pgErr(SQLStateUniqueViolation), errorx.CodeAlreadyExists, errorx.ReasonAlreadyExists},
		{"check", pgErr(SQLStateCheckViolation), errorx.CodeInvalidArgument, errorx.ReasonInvalidArgument},
		{"not null", pgErr(SQLStateNotNullViolation), errorx.CodeInvalidArgument, errorx.ReasonInvalidArgument},
		{"data exception", pgErr("22P02"), errorx.CodeInvalidArgument, errorx.ReasonInvalidArgument},
		{"serialization", pgErr(SQLStateSerializationFailure), errorx.CodeAborted, errorx.ReasonConflict},
		{"deadlock", pgErr(SQLStateDeadlockDetected), errorx.CodeAborted, errorx.ReasonConflict},
		{"query canceled", pgErr(SQLStateQueryCanceled), errorx.CodeDeadlineExceeded, errorx.ReasonTimeout},
		{"lock timeout", pgErr(SQLStateLockNotAvailable), errorx.CodeDeadlineExceeded, errorx.ReasonTimeout},
		{"rls denied", pgErr(SQLStateInsufficientPriv), errorx.CodePermissionDenied, errorx.ReasonPermissionDenied},
		{"connection failure", pgErr("08006"), errorx.CodeUnavailable, errorx.ReasonUnavailable},
		{"too many connections", pgErr("53300"), errorx.CodeUnavailable, errorx.ReasonUnavailable},
		{"admin shutdown", pgErr("57P01"), errorx.CodeUnavailable, errorx.ReasonUnavailable},
		{"internal pg", pgErr("XX000"), errorx.CodeInternal, errorx.ReasonInternal},
		{"canceled", context.Canceled, errorx.CodeCanceled, errorx.ReasonCanceled},
		{"deadline", fmt.Errorf("q: %w", context.DeadlineExceeded), errorx.CodeDeadlineExceeded, errorx.ReasonTimeout},
		{"net timeout", &net.OpError{Op: "read", Err: timeoutErr{}}, errorx.CodeDeadlineExceeded, errorx.ReasonTimeout},
		{"net error", &net.OpError{Op: "dial", Err: errors.New("refused")}, errorx.CodeUnavailable, errorx.ReasonUnavailable},
		{"eof", io.ErrUnexpectedEOF, errorx.CodeUnavailable, errorx.ReasonUnavailable},
		{"closed pool", puddle.ErrClosedPool, errorx.CodeUnavailable, errorx.ReasonUnavailable},
		{"bad conn", driver.ErrBadConn, errorx.CodeUnavailable, errorx.ReasonUnavailable},
		{"conn done", sql.ErrConnDone, errorx.CodeUnavailable, errorx.ReasonUnavailable},
		{"other", errors.New("boom"), errorx.CodeInternal, errorx.ReasonInternal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := MapError(tt.err)
			require.Error(t, got)
			assert.Equal(t, tt.wantCode, errorx.CodeOf(got))
			assert.Equal(t, tt.wantReason, errorx.ReasonOf(got))
			assert.ErrorIs(t, got, tt.err, "原始错误应保留在错误链中")
		})
	}
}

func TestMapErrorNil(t *testing.T) {
	t.Parallel()
	assert.NoError(t, MapError(nil))
}

func TestMapErrorMetadata(t *testing.T) {
	t.Parallel()
	err := MapError(&pgconn.PgError{Code: SQLStateUniqueViolation, ConstraintName: "uk_device_product_id_name"})
	md := errorx.From(err).Metadata()
	assert.Equal(t, "uk_device_product_id_name", md[MetaConstraint])
	assert.Equal(t, SQLStateUniqueViolation, md[MetaSQLState])
}

func TestMapErrorConnectError(t *testing.T) {
	t.Parallel()
	// ConnectError 的底层错误字段不可设置；isConnectionError 只按类型判断，不调用 Error()。
	err := fmt.Errorf("open: %w", &pgconn.ConnectError{Config: &pgconn.Config{}})
	assert.True(t, isConnectionError(err))
}

func TestErrorHelpers(t *testing.T) {
	t.Parallel()
	unique := &pgconn.PgError{Code: SQLStateUniqueViolation, ConstraintName: "uk_a"}
	wrapped := fmt.Errorf("insert: %w", unique)
	assert.Equal(t, SQLStateUniqueViolation, SQLState(wrapped))
	assert.Empty(t, SQLState(errors.New("x")))
	assert.True(t, IsUniqueViolation(wrapped, ""))
	assert.True(t, IsUniqueViolation(wrapped, "uk_a"))
	assert.False(t, IsUniqueViolation(wrapped, "uk_b"))
	assert.False(t, IsUniqueViolation(pgErr(SQLStateCheckViolation), ""))
	assert.True(t, IsRetryable(MapError(pgErr(SQLStateSerializationFailure))))
	assert.True(t, IsRetryable(pgErr(SQLStateDeadlockDetected)))
	assert.False(t, IsRetryable(pgErr(SQLStateUniqueViolation)))
	assert.False(t, IsRetryable(nil))
}
