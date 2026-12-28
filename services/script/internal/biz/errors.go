package biz

import (
	"errors"
	"strconv"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 领域错误及非脚本原因的批级错误，元数据在返回前添加。
var (
	ErrInvalidInput = errorx.InvalidField("inputs", "输入条数或请求大小不合法")
	// ErrBudget 表示剩余时间无法再次开始执行，由批执行用例统一归因。
	ErrBudget         = errors.New("script: 整批执行时间不足")
	ErrScriptNotFound = errorx.NotFound("SCRIPT_NOT_FOUND", "脚本版本不存在或未发布")
	ErrCompileFailed  = errorx.FailedPrecondition("SCRIPT_COMPILE_FAILED", "脚本版本无法编译")
	ErrCircuitOpen    = errorx.FailedPrecondition("SCRIPT_CIRCUIT_OPEN", "脚本连续失败，已暂时隔离")
	ErrTenantBusy     = errorx.ResourceExhausted("SCRIPT_TENANT_BUSY", "租户的脚本并发已满，请稍后重试").
				WithMetadata("retry_after_ms", "500")
	ErrUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "脚本服务暂不可用，请稍后重试").
			WithMetadata("retry_after_ms", "1000")
	ErrSourceMismatch = errorx.Internal(errorx.ReasonInternal, "服务内部错误").
				WithMetadata("cause", "source_mismatch")
)

// CompileError 在执行阶段之前失败。Resource 只在编译消耗过多时间或进程退出时为真。
type CompileError struct {
	Message  string
	Resource bool
	Reason   string
}

// Error 返回平台生成的固定说明。
func (e *CompileError) Error() string { return e.Message }

// NotFound 构造含产品和版本信息的脚本不存在错误。
func (k Key) NotFound() error {
	if k.IsRule() {
		return ErrScriptNotFound.WithMetadata("rule_id", k.RuleID.String(),
			"version", k.VersionID.String(), "node_id", k.NodeID)
	}
	return ErrScriptNotFound.WithMetadata("product_id", k.ProductID.String(),
		"version", strconv.FormatInt(k.Version, 10))
}

// CompileFailed 构造缺少入口或编译失败的整批错误。
func (k Key) CompileFailed() error {
	if k.IsRule() {
		return ErrCompileFailed.WithMetadata("version", k.VersionID.String(), "node_id", k.NodeID)
	}
	return ErrCompileFailed.WithMetadata("version", strconv.FormatInt(k.Version, 10))
}
