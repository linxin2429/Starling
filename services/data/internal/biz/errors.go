// Package biz 定义 data 的领域错误；各子包独立定义其用例需要的端口。
package biz

import "github.com/linxin2429/Starling/pkg/errorx"

// 领域错误与 DataErrorReason 一一对应，元数据由用例补齐。
var (
	ErrDeviceNotFound          = errorx.NotFound("DATA_DEVICE_NOT_FOUND", "设备不存在")
	ErrPropertyNotFound        = errorx.InvalidArgument("DATA_PROPERTY_NOT_FOUND", "产品物模型中没有该属性")
	ErrAggregationUnsupported  = errorx.InvalidArgument("DATA_AGGREGATION_UNSUPPORTED", "属性不支持该聚合或填充方式")
	ErrQueryRangeExceeded      = errorx.OutOfRange("DATA_QUERY_RANGE_EXCEEDED", "查询起点早于数据保留期")
	ErrQueryPointsExceeded     = errorx.ResourceExhausted("DATA_QUERY_POINTS_EXCEEDED", "查询点数超过上限，请缩短时间范围或增大窗口")
	ErrResponseSizeExceeded    = errorx.ResourceExhausted("DATA_RESPONSE_SIZE_EXCEEDED", "响应超过大小上限，请减少设备或属性数")
	ErrMessageTraceNotFound    = errorx.NotFound("MESSAGE_TRACE_NOT_FOUND", "报文跟踪不存在")
	ErrDLQMessageNotFound      = errorx.NotFound("DLQ_MESSAGE_NOT_FOUND", "死信不存在")
	ErrDLQMessageNotReplayable = errorx.FailedPrecondition("DLQ_MESSAGE_NOT_REPLAYABLE", "该死信不允许重放")
	ErrDLQReplayTaskNotFound   = errorx.NotFound("DLQ_REPLAY_TASK_NOT_FOUND", "死信重放任务不存在")
	ErrDLQReplayTaskFinished   = errorx.FailedPrecondition("DLQ_REPLAY_TASK_FINISHED", "任务已结束，不能取消")
	ErrExportTaskNotFound      = errorx.NotFound("DATA_EXPORT_TASK_NOT_FOUND", "导出任务不存在或不可见")
	ErrExportTaskFinished      = errorx.FailedPrecondition("DATA_EXPORT_TASK_FINISHED", "导出任务已经结束")
	ErrExportFileUnavailable   = errorx.FailedPrecondition("DATA_EXPORT_FILE_UNAVAILABLE", "导出文件未就绪或已过期")
	ErrExportLimitExceeded     = errorx.ResourceExhausted("DATA_EXPORT_LIMIT_EXCEEDED", "导出超过行数、单元格、字节或检查点限制")
	ErrCoverageIncomplete      = errorx.FailedPrecondition("DATA_COVERAGE_INCOMPLETE", "该时间段内缺少可信的完整数据")
	ErrRosterBudgetExceeded    = errorx.ResourceExhausted("DATA_ROSTER_BUDGET_EXCEEDED", "查询所需的汇总名册超过预算，请缩短时间范围")
	ErrIngestPending           = errorx.Unavailable("DATA_INGEST_PENDING", "数据尚未处理完毕，请在原读取轮次稍后重试")
	ErrRollupPolicyNotFound    = errorx.NotFound("DATA_ROLLUP_POLICY_NOT_FOUND", "汇总策略不存在或不可见")
	ErrRollupPolicyExists      = errorx.AlreadyExists("DATA_ROLLUP_POLICY_EXISTS", "该产品已有汇总策略")

	// 报文重算错误与 DLQ 重放错误由不同的权限、任务类型和处理路径使用。
	ErrMessageReplayTaskNotFound = errorx.NotFound("DATA_MESSAGE_REPLAY_TASK_NOT_FOUND", "重算任务不存在或不可见")
	ErrMessageReplayTaskFinished = errorx.FailedPrecondition("DATA_MESSAGE_REPLAY_TASK_FINISHED",
		"重算任务已结束，不能取消")
	ErrMessageReplaySourceEmpty = errorx.FailedPrecondition("DATA_MESSAGE_REPLAY_SOURCE_EMPTY",
		"所选范围内没有保存的报文原文，请先开启产品调试")
	ErrMessageReplayLimitExceeded = errorx.ResourceExhausted("DATA_MESSAGE_REPLAY_LIMIT_EXCEEDED",
		"候选报文数超过重算上限，请缩小范围")
)

// 公共原因由 errorx 统一定义。
var (
	ErrQuotaExceeded    = errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "配额已用尽")
	ErrRateLimited      = errorx.ResourceExhausted(errorx.ReasonRateLimited, "请求过于频繁，请稍后重试")
	ErrTimeout          = errorx.DeadlineExceeded(errorx.ReasonTimeout, "查询超时，请缩小查询条件")
	ErrPermissionDenied = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "没有执行该操作的权限")
	ErrUnavailable      = errorx.Unavailable(errorx.ReasonUnavailable, "服务暂不可用，请稍后重试")
)
