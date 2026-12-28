package biz

import (
	"errors"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 以下领域错误与 CommandErrorReason 一一对应。只有参数名称、标识和原因可进入错误。
var (
	ErrCommandNotFound   = errorx.NotFound("COMMAND_NOT_FOUND", "指令不存在")
	ErrDeviceNotFound    = errorx.NotFound("COMMAND_DEVICE_NOT_FOUND", "设备不存在")
	ErrProductNotFound   = errorx.NotFound("COMMAND_PRODUCT_NOT_FOUND", "产品不存在")
	ErrBroadcastNotFound = errorx.NotFound("BROADCAST_NOT_FOUND", "广播不存在")
	ErrNotCancelable     = errorx.FailedPrecondition("COMMAND_NOT_CANCELABLE", "只有排队中的指令可以取消")
	ErrModelMissing      = errorx.FailedPrecondition("COMMAND_THING_MODEL_NOT_PUBLISHED", "尚未发布物模型")
	ErrParameter         = errorx.InvalidArgument("COMMAND_PARAMETER_INVALID", "指令参数不符合物模型")
	ErrTopic             = errorx.FailedPrecondition("COMMAND_TOPIC_NOT_ALLOWED", "没有允许设备订阅的主题类")
	ErrPayload           = errorx.InvalidArgument("COMMAND_PAYLOAD_TOO_LARGE", "下行报文过大")
	ErrScript            = errorx.FailedPrecondition("COMMAND_SCRIPT_FAILED", "透传脚本编码失败")
	ErrVersion           = errorx.FailedPrecondition("COMMAND_SCRIPT_VERSION_MISMATCH", "脚本版本已变化")
	ErrOffline           = errorx.FailedPrecondition("DEVICE_OFFLINE", "设备离线")
	ErrNotSubscribed     = errorx.FailedPrecondition("DEVICE_NOT_SUBSCRIBED", "设备没有订阅该主题")
	ErrReply             = errorx.FailedPrecondition("COMMAND_REPLY_FAILED", "设备返回失败应答")
	ErrRejected          = errorx.FailedPrecondition("COMMAND_DELIVERY_REJECTED", "接入节点拒绝投递")
	ErrQueueFull         = errorx.ResourceExhausted("COMMAND_QUEUE_FULL", "设备离线队列已满")
	ErrQueueEvicted      = errorx.FailedPrecondition("COMMAND_QUEUE_EVICTED", "指令已被队列淘汰")
	ErrUnknown           = errorx.FailedPrecondition("COMMAND_DELIVERY_UNKNOWN", "投递结果未知且超过去重窗口")
	ErrSuperseded        = errorx.FailedPrecondition("COMMAND_SUPERSEDED", "指令已被更新的属性设置取代")
	ErrAttempts          = errorx.FailedPrecondition("COMMAND_ATTEMPTS_EXHAUSTED", "指令重投次数已耗尽")
	// ErrRuleRevoked 表示已确认失权，未写出的指令不得补发。
	ErrRuleRevoked = errorx.FailedPrecondition("COMMAND_RULE_AUTHORIZATION_REVOKED", "原规则授权已失效")
	// ErrRuleUnsafe 表示缺少已核实的目标许可或接收端去重证据。
	ErrRuleUnsafe = errorx.FailedPrecondition("COMMAND_RULE_TARGET_UNSAFE", "目标未通过规则下发审核")
)

// 批量任务错误及执行记录原因，对应 Jobs 设计第 7.3、7.4 节。
var (
	// ErrJobNotFound 任务不存在、已过期、属于他租户或调用方不可见。
	ErrJobNotFound = errorx.NotFound("JOB_NOT_FOUND", "任务不存在")
	// ErrJobStateConflict 任务当前状态不允许该操作。metadata：state。
	ErrJobStateConflict = errorx.FailedPrecondition("JOB_STATE_CONFLICT", "任务当前状态不允许该操作")
	// ErrJobTargetInvalid 目标列表为空、分组不存在或 CSV 格式错误。metadata：line 或 field。
	ErrJobTargetInvalid = errorx.InvalidArgument("JOB_TARGET_INVALID", "任务目标无效")
	// ErrJobTargetTooLarge 匹配设备数超过任务上限。metadata：limit。
	ErrJobTargetTooLarge = errorx.InvalidArgument("JOB_TARGET_TOO_LARGE", "任务设备数超过上限")
	// ErrJobReferenceNotReady 升级包状态不允许该用途，或配置不是当前生效版本。
	ErrJobReferenceNotReady = errorx.FailedPrecondition("JOB_REFERENCE_NOT_READY", "升级包或配置当前不可用")
	// ErrJobContinuousConflict 该产品模块已有持续型升级任务。metadata：job，仅调用方可见时提供。
	ErrJobContinuousConflict = errorx.AlreadyExists("JOB_CONTINUOUS_CONFLICT", "该产品模块已有持续型升级任务")
	// ErrJobUploadNotReady CSV 上传不存在、未完成、已过期或不是本人上传。
	ErrJobUploadNotReady = errorx.FailedPrecondition("JOB_UPLOAD_NOT_READY", "目标文件尚不可用")
	// ErrJobDisabled 批量任务功能未开启。
	ErrJobDisabled = errorx.FailedPrecondition("JOB_DISABLED", "批量任务功能未开启")
	// ErrJobConfigPushConflict 该产品已有未结束的配置推送任务。metadata：job，仅调用方可见时提供。
	ErrJobConfigPushConflict = errorx.AlreadyExists("JOB_CONFIG_PUSH_CONFLICT", "该产品已有未结束的配置推送任务")
	// ErrJobCanceled 仅作执行记录原因。用户已取消任务。
	ErrJobCanceled = errorx.FailedPrecondition("JOB_CANCELED", "任务已取消")
	// ErrJobEnded 仅作执行记录原因。已到任务计划结束时间。
	ErrJobEnded = errorx.FailedPrecondition("JOB_ENDED", "已到任务结束时间")
	// ErrJobTargetUnavailable 仅作执行记录原因。放行时设备已删除或超出当前授权范围。
	ErrJobTargetUnavailable = errorx.FailedPrecondition("JOB_TARGET_UNAVAILABLE", "目标设备已不可用")
	// ErrDeviceDeleted 仅作执行记录原因。设备已被清理流程删除。
	ErrDeviceDeleted = errorx.FailedPrecondition("DEVICE_DELETED", "设备已删除")
	// ErrAlreadyApplied 仅作成功记录原因。设备已经是目标版本，无须升级。
	ErrAlreadyApplied = errorx.FailedPrecondition("ALREADY_APPLIED", "设备已是目标版本")
)

// 公共错误与内部幂等冲突标记。
var (
	ErrUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "依赖暂不可用")
	ErrTimeout     = errorx.DeadlineExceeded(errorx.ReasonTimeout, "等待超时，请查询记录确认结果")
	ErrConflict    = errorx.Aborted(errorx.ReasonConflict, "指令或广播正在处理")
	ErrRate        = errorx.ResourceExhausted(errorx.ReasonRateLimited, "请求过于频繁")
	ErrDenied      = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "没有操作权限")
	ErrDuplicate   = errors.New("command: 幂等记录已由其他事务写入")
)

// RateLimited 提供向上取整的重试等待毫秒数。
func RateLimited(delay time.Duration) *errorx.Error {
	ms := max((delay+time.Millisecond-1)/time.Millisecond, 1)
	return ErrRate.WithMetadata("retry_after_ms", strconv.FormatInt(int64(ms), 10))
}

func tooLarge(size int) *errorx.Error {
	return ErrPayload.WithMetadata("limit_bytes", strconv.Itoa(MaxPayload), "size_bytes", strconv.Itoa(size))
}

// RetryableRejection 标识确定没有写出、允许用原幂等键重试的失败。
func RetryableRejection(reason string) bool {
	return reason == ErrUnavailable.Reason() || reason == ErrRate.Reason() || reason == ErrQueueFull.Reason()
}

// failure 返回已记录的失败。重放只依据记录，不再次读取物模型或调用设备。
func failure(c Command, reason string) *errorx.Error {
	for _, e := range []*errorx.Error{
		ErrScript, ErrPayload, ErrRejected, ErrQueueFull, ErrSuperseded, ErrAttempts, ErrQueueEvicted,
		ErrOffline.WithMetadata("device", "devices/"+c.DeviceID.String()),
		ErrNotSubscribed.WithMetadata("topic", c.Topic), ErrUnavailable, RateLimited(time.Second), ErrUnknown,
	} {
		if e.Reason() == reason {
			return e.WithMetadata("command", c.Name())
		}
	}
	return ErrReply.WithMetadata("command", c.Name(), "reply_code", strconv.Itoa(int(c.ReplyCode)),
		"reply_message", c.ReplyMessage)
}
