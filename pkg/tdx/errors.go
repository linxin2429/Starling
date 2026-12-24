package tdx

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strconv"

	taoserrors "github.com/taosdata/driver-go/v3/errors"
	wsclient "github.com/taosdata/driver-go/v3/ws/client"
	"github.com/taosdata/driver-go/v3/ws/unified"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 本包返回的领域错误。均为 errorx 哨兵，按 reason 用 errors.Is 判断；底层驱动错误经 errors.Unwrap 可取得。
var (
	// ErrSchemaMismatch 表示写入与表结构不一致（列、超级表或库不存在，或语句基于旧结构）。
	// 调用方按 TD-28 补执行幂等 DDL 后重试一次。
	ErrSchemaMismatch = errorx.FailedPrecondition("TDENGINE_SCHEMA_MISMATCH", "TDengine 表结构与写入不一致")
	// ErrTableNotFound 表示查询的子表或超级表不存在，同时匹配 ErrSchemaMismatch。
	ErrTableNotFound = errorx.FailedPrecondition("TDENGINE_TABLE_NOT_FOUND", "TDengine 表不存在").
				WithCause(ErrSchemaMismatch)
	// ErrColumnNotFound 表示查询的列不存在，同时匹配 ErrSchemaMismatch。
	ErrColumnNotFound = errorx.FailedPrecondition("TDENGINE_COLUMN_NOT_FOUND", "TDengine 列不存在").
				WithCause(ErrSchemaMismatch)
	// ErrDatabaseNotFound 表示查询的库不存在，同时匹配 ErrSchemaMismatch。
	ErrDatabaseNotFound = errorx.FailedPrecondition("TDENGINE_DATABASE_NOT_FOUND", "TDengine 库不存在").
				WithCause(ErrSchemaMismatch)
	// ErrSchemaConflict 表示期望的表结构与现有结构冲突（类型不同、VARCHAR 变窄等），只能人工处理。
	ErrSchemaConflict = errorx.FailedPrecondition("TDENGINE_SCHEMA_CONFLICT", "TDengine 表结构冲突")
	// ErrInvalidData 表示数据本身非法（类型无法转换、超长、主键为空等），属于永久错误。
	ErrInvalidData = errorx.InvalidArgument("TDENGINE_INVALID_DATA", "写入 TDengine 的数据非法")
	// ErrValueTooLong 是绑定行时发现的超长值，同时匹配 ErrInvalidData。
	// metadata 中的 column、length、width 分别为列名、实际字节数和列宽（字节）。
	ErrValueTooLong = errorx.InvalidArgument("TDENGINE_VALUE_TOO_LONG", "写入值超过 TDengine 列宽").
			WithCause(ErrInvalidData)
	// ErrExpired 表示数据时间早于库的 KEEP，写入会被拒绝。
	ErrExpired = errorx.OutOfRange("TDENGINE_DATA_EXPIRED", "数据时间早于保留期")
	// ErrUnavailable 表示 TDengine 暂时不可用（连接中断、超时、节点切换），重试耗尽后返回。
	ErrUnavailable = errorx.Unavailable("TDENGINE_UNAVAILABLE", "TDengine 暂不可用")
	// ErrInvalidIdentifier 表示库、表、列或标签名不符合 [a-z][a-z0-9_]* 规则。
	ErrInvalidIdentifier = errorx.InvalidArgument("TDENGINE_INVALID_IDENTIFIER", "非法的 TDengine 标识符")
	// ErrInvalidSchema 表示 schema 定义本身非法（缺少 ts 列、主键位置错误、类型不支持等）。
	ErrInvalidSchema = errorx.InvalidArgument("TDENGINE_INVALID_SCHEMA", "非法的 TDengine 表结构定义")
	// ErrRowBudgetExceeded 表示列定义超出行长或列数预算（TD-49、TD-50）。
	ErrRowBudgetExceeded = errorx.InvalidArgument("TDENGINE_ROW_BUDGET_EXCEEDED", "超出 TDengine 行长或列数预算")
	// ErrInvalidQuery 表示查询缺少三要素或参数非法，构造器拒绝生成语句（TD-40）。
	ErrInvalidQuery = errorx.InvalidArgument("TDENGINE_INVALID_QUERY", "非法的 TDengine 查询")
	// ErrQueryConcurrency 表示租户并发查询数超过上限（TD-47）。
	ErrQueryConcurrency = errorx.ResourceExhausted("TDENGINE_QUERY_CONCURRENCY_EXCEEDED", "并发查询数超过上限")
	// ErrQueryPoints 表示查询的点数或设备数超过上限（TD-47）。
	ErrQueryPoints = errorx.ResourceExhausted("TDENGINE_QUERY_POINTS_EXCEEDED", "查询点数超过上限")
	// ErrQueryRange 表示查询时间范围超出保留期（TD-47）。
	ErrQueryRange = errorx.OutOfRange("TDENGINE_QUERY_RANGE_EXCEEDED", "查询时间范围超出保留期")
	// ErrDatabaseMismatch 表示已存在的库的不可变参数（如时间精度）与期望不一致。
	ErrDatabaseMismatch = errorx.FailedPrecondition("TDENGINE_DATABASE_MISMATCH", "TDengine 库参数与期望不一致")
	// errInternal 表示无法归类的驱动或服务端错误。
	errInternal = errorx.Internal("TDENGINE_INTERNAL", "TDengine 访问失败")
)

// TDengine 服务端错误码（taoserror.h 中的低 16 位，名称见各行注释）。
const (
	codeColumnExists      int32 = 0x036B // TSDB_CODE_MND_COLUMN_ALREADY_EXIST
	codeStableNotExist    int32 = 0x0362 // TSDB_CODE_MND_STB_NOT_EXIST
	codeDBNotExist        int32 = 0x0388 // TSDB_CODE_MND_DB_NOT_EXIST
	codeTimestampOutRange int32 = 0x060B // TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE（早于 KEEP）
	codeSchemaOld         int32 = 0x061B // TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER（语句基于旧结构）
	codeStmtTbname        int32 = 0x022B // TSDB_CODE_TSC_STMT_TBNAME_ERROR（STMT2 取超级表字段失败）
	codeInvalidColumn     int32 = 0x2602 // TSDB_CODE_PAR_INVALID_COLUMN
	codeTableNotExist     int32 = 0x2603 // TSDB_CODE_PAR_TABLE_NOT_EXIST
	codeValueTooLong      int32 = 0x2653 // TSDB_CODE_PAR_VALUE_TOO_LONG
	codePKNull            int32 = 0x267B // TSDB_CODE_PAR_PRIMARY_KEY_IS_NULL
)

// transientCodes 是可重试的服务端错误码：RPC 网络、超时、vnode 停止、同步层选主与恢复、mnode 事务冲突等。
var transientCodes = map[int32]bool{
	0x000B: true, // TSDB_CODE_RPC_NETWORK_UNAVAIL
	0x0018: true, // TSDB_CODE_RPC_BROKEN_LINK
	0x0019: true, // TSDB_CODE_RPC_TIMEOUT
	0x0020: true, // TSDB_CODE_RPC_SOMENODE_NOT_CONNECTED
	0x0021: true, // TSDB_CODE_RPC_SOMENODE_BROKEN_LINK
	0x0023: true, // TSDB_CODE_RPC_NETWORK_ERROR
	0x0024: true, // TSDB_CODE_RPC_NETWORK_BUSY
	0x0129: true, // TSDB_CODE_NO_AVAIL_DISK
	0x012B: true, // TSDB_CODE_NO_DISKSPACE
	0x012E: true, // TSDB_CODE_NO_ENOUGH_DISKSPACE（还能查询，但写入被拒绝）
	0x0613: true, // TSDB_CODE_TDB_NO_AVAIL_DISK
	0x2208: true, // TSDB_CODE_FS_NO_VALID_DISK
	0x012C: true, // TSDB_CODE_TIMEOUT_ERROR
	0x0130: true, // TSDB_CODE_APP_IS_STARTING
	0x0213: true, // TSDB_CODE_TSC_DISCONNECTED
	0x03D3: true, // TSDB_CODE_MND_TRANS_CONFLICT
	0x03D5: true, // TSDB_CODE_MND_TRANS_NETWORK_UNAVAILL
	0x03D7: true, // TSDB_CODE_MND_TRANS_SYNC_TIMEOUT
	0x0529: true, // TSDB_CODE_VND_STOPPED
	0x0531: true, // TSDB_CODE_VND_QUERY_BUSY
	0x0903: true, // TSDB_CODE_SYN_TIMEOUT
	0x090C: true, // TSDB_CODE_SYN_NOT_LEADER
	0x0911: true, // TSDB_CODE_SYN_PROPOSE_NOT_READY
	0x0914: true, // TSDB_CODE_SYN_RESTORING
	0x0916: true, // TSDB_CODE_SYN_BUFFER_FULL
	0x0917: true, // TSDB_CODE_SYN_WRITE_STALL
	0x2402: true, // TSDB_CODE_CTG_NOT_READY
}

// schemaCodes 是表结构不一致类错误码，调用方应补执行 DDL 后重试。
var schemaCodes = map[int32]bool{
	codeStableNotExist: true,
	codeDBNotExist:     true,
	codeSchemaOld:      true,
	codeStmtTbname:     true,
	codeInvalidColumn:  true,
	codeTableNotExist:  true,
	0x0526:             true, // TSDB_CODE_VND_COL_NOT_EXISTS
	0x0602:             true, // TSDB_CODE_TDB_IVD_TB_SCHEMA_VERSION
	0x061A:             true, // TSDB_CODE_TDB_STB_NOT_EXIST
}

// invalidCodes 是数据非法类错误码，属于永久错误。
var invalidCodes = map[int32]bool{
	codeValueTooLong: true,
	codePKNull:       true,
	0x0224:           true, // TSDB_CODE_TSC_VALUE_OUT_OF_RANGE
	0x2635:           true, // TSDB_CODE_PAR_INCORRECT_TIMESTAMP_VAL
}

// errClass 是驱动错误的分类。
type errClass int

const (
	classInternal errClass = iota
	classTransient
	classSchema
	classInvalid
	classExpired
	classCanceled
)

// kindLabel 返回写入错误指标的 kind 标签值。
func (c errClass) kindLabel() string {
	switch c {
	case classTransient:
		return "transient"
	case classSchema:
		return "schema"
	case classInvalid:
		return "invalid"
	case classExpired:
		return "expired"
	case classCanceled:
		return "canceled"
	default:
		return "internal"
	}
}

// codeInMessage 匹配错误消息中的「[0x357]」形式的错误码。
var codeInMessage = regexp.MustCompile(`\[0x([0-9a-fA-F]{1,8})\]`)

// ServerCode 返回错误链中 TDengine 服务端错误码；不是服务端错误时返回 false。
// taosWS 把连接阶段的错误包装为 BadConnError，其 Unwrap 只返回 driver.ErrBadConn，
// 原始错误码只保留在消息中（如「[0x357] Authentication failure」），此时从消息中解析。
func ServerCode(err error) (int32, bool) {
	if err == nil {
		return 0, false
	}
	if te, ok := errors.AsType[*taoserrors.TaosError](err); ok && te.Code != taoserrors.UNKNOWN {
		return te.Code & 0xffff, true
	}
	m := codeInMessage.FindStringSubmatch(err.Error())
	if m == nil {
		return 0, false
	}
	code, perr := strconv.ParseInt(m[1], 16, 64)
	if perr != nil {
		return 0, false
	}
	return int32(code & 0xffff), true
}

// classify 对驱动返回的错误分类。
func classify(err error) errClass {
	if err == nil {
		return classInternal
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return classCanceled
	}
	if code, ok := ServerCode(err); ok {
		switch {
		case code == codeTimestampOutRange:
			return classExpired
		case schemaCodes[code]:
			return classSchema
		case invalidCodes[code]:
			return classInvalid
		case transientCodes[code]:
			return classTransient
		}
		return classInternal
	}
	if isConnectionError(err) {
		return classTransient
	}
	return classInternal
}

// isConnectionError 判断是否为连接类（可重连重试）错误。
func isConnectionError(err error) bool {
	if unified.IsConnectionRelatedError(err) || unified.IsConnectionDisconnectedError(err) ||
		unified.IsReconnectFailedError(err) {
		return true
	}
	if errors.Is(err, unified.ErrStmtConnectionLost) || errors.Is(err, unified.ErrStmtMessageTimeout) ||
		errors.Is(err, unified.ErrUnifiedClosed) || errors.Is(err, wsclient.ClosedError) {
		return true
	}
	_, network := errors.AsType[net.Error](err)
	return network || errors.Is(err, driver.ErrBadConn)
}

// toDomain 把驱动错误转换为本包的领域错误，保留原始错误作为 cause。
func toDomain(err error, class errClass) error {
	if err == nil {
		return nil
	}
	var e *errorx.Error
	switch class {
	case classTransient:
		e = ErrUnavailable
	case classSchema:
		e = ErrSchemaMismatch
	case classInvalid:
		e = ErrInvalidData
	case classExpired:
		e = ErrExpired
	case classCanceled:
		return errorx.From(err)
	default:
		e = errInternal
	}
	if code, ok := ServerCode(err); ok {
		e = e.WithMetadata("tdengine_code", "0x"+strconv.FormatInt(int64(code), 16))
	}
	return e.WithCause(err)
}

// wrapDomain 分类并转换错误，同时附加操作说明，便于定位。
func wrapDomain(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("tdx: %s: %w", op, toDomain(err, classify(err)))
}

// wrapQueryError 区分查询时的结构缺失，保留驱动错误及其错误码。写入与 DDL 仍按原规则归类。
func wrapQueryError(op string, err error) error {
	code, ok := ServerCode(err)
	if !ok {
		return wrapDomain(op, err)
	}
	var missing *errorx.Error
	switch code {
	case codeTableNotExist, codeStableNotExist, 0x061A:
		missing = ErrTableNotFound
	case codeInvalidColumn, 0x0526:
		missing = ErrColumnNotFound
	case codeDBNotExist:
		missing = ErrDatabaseNotFound
	default:
		return wrapDomain(op, err)
	}
	e := missing.WithMetadata("tdengine_code", "0x"+strconv.FormatInt(int64(code), 16)).
		WithCause(ErrSchemaMismatch.WithCause(err))
	return fmt.Errorf("tdx: %s: %w", op, e)
}
