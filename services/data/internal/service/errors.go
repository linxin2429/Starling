// Package service 在 data 的传输边界完成 gRPC、JetStream 与领域类型之间的转换。
package service

import (
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// RegisterMessages 注册 data 的英文消息模板，参数取自 errors.proto 中声明的元数据。
func RegisterMessages(catalog *errorx.Catalog) {
	catalog.Register(errorx.LangEnUS, englishMessages)
}

var englishMessages = map[string]string{
	biz.ErrDeviceNotFound.Reason():   "Device not found: {devices}",
	biz.ErrPropertyNotFound.Reason(): "Property not found in the product's thing model: {property_ids}",
	biz.ErrAggregationUnsupported.Reason(): "Property {property_path} does not support " +
		"the requested aggregation or fill mode",
	biz.ErrQueryRangeExceeded.Reason(): "The start time is earlier than the retention period; " +
		"the earliest available time is {earliest_time}",
	biz.ErrQueryPointsExceeded.Reason(): "The query requests {requested} points, exceeding the limit of {limit}; " +
		"narrow the time range or increase the interval",
	biz.ErrResponseSizeExceeded.Reason(): "The response exceeds {limit_bytes} bytes; " +
		"request fewer devices or properties",
	biz.ErrMessageTraceNotFound.Reason():    "Message trace not found",
	biz.ErrDLQMessageNotFound.Reason():      "Dead-letter message not found",
	biz.ErrDLQMessageNotReplayable.Reason(): "The dead-letter message cannot be replayed ({rule})",
	biz.ErrDLQReplayTaskNotFound.Reason():   "Dead-letter replay task not found",
	biz.ErrDLQReplayTaskFinished.Reason():   "The task has finished ({state}) and cannot be canceled",
	biz.ErrExportTaskNotFound.Reason():      "Data export task not found",
	biz.ErrExportTaskFinished.Reason():      "Data export task already finished",
	biz.ErrExportFileUnavailable.Reason():   "Data export file unavailable",
	biz.ErrExportLimitExceeded.Reason():     "Data export limit exceeded",
	biz.ErrCoverageIncomplete.Reason():      "Data coverage is incomplete",
	biz.ErrRosterBudgetExceeded.Reason():    "Rollup roster budget exceeded",
	biz.ErrIngestPending.Reason():           "Ingestion or aggregation is pending",
	biz.ErrRollupPolicyNotFound.Reason():    "Rollup policy not found",
	biz.ErrRollupPolicyExists.Reason():      "Rollup policy already exists",

	biz.ErrMessageReplayTaskNotFound.Reason():  "Message replay task not found",
	biz.ErrMessageReplayTaskFinished.Reason():  "The message replay task has finished and cannot be canceled",
	biz.ErrMessageReplaySourceEmpty.Reason():   "No saved payloads in this range. Enable product debugging first.",
	biz.ErrMessageReplayLimitExceeded.Reason(): "Replay count {count} exceeds the limit of {limit}.",
}
