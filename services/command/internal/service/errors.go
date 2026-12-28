package service

import (
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// RegisterMessages 注册 command 域的英文错误文案，中文由领域错误本身提供。
func RegisterMessages(c *errorx.Catalog) {
	messages := make(map[string]string)
	for err, message := range catalog() {
		messages[err.Reason()] = message
	}
	c.Register(errorx.LangEnUS, messages)
}

func catalog() map[*errorx.Error]string {
	return map[*errorx.Error]string{
		biz.ErrCommandNotFound:   "Command not found",
		biz.ErrDeviceNotFound:    "Device not found",
		biz.ErrProductNotFound:   "Product not found",
		biz.ErrBroadcastNotFound: "Broadcast not found",
		biz.ErrNotCancelable:     "Only queued commands can be canceled",
		biz.ErrModelMissing:      "The product has no published thing model",
		biz.ErrParameter:         "The parameter does not match the thing model",
		biz.ErrTopic:             "No topic class allows this subscription",
		biz.ErrPayload:           "The downlink payload is too large",
		biz.ErrScript:            "The script failed to encode the command",
		biz.ErrVersion:           "The published script version has changed",
		biz.ErrOffline:           "The device is offline",
		biz.ErrNotSubscribed:     "The device has no matching subscription",
		biz.ErrReply:             "The device returned an unsuccessful reply",
		biz.ErrRejected:          "The connector rejected the command",
		biz.ErrQueueFull:         "The offline queue is full",
		biz.ErrQueueEvicted:      "The command was evicted from the offline queue",
		biz.ErrUnknown:           "Delivery could not be confirmed within the deduplication window",
		biz.ErrSuperseded:        "A later property update superseded the command",
		biz.ErrAttempts:          "The command reached its retry limit",
		biz.ErrRuleRevoked:       "The rule authorization is no longer valid",
		biz.ErrRuleUnsafe:        "The target has not been approved for rule commands",

		biz.ErrJobNotFound:           "Job not found",
		biz.ErrJobStateConflict:      "The operation is not allowed in the current job state",
		biz.ErrJobTargetInvalid:      "The job target is invalid",
		biz.ErrJobTargetTooLarge:     "The job exceeds the device limit",
		biz.ErrJobReferenceNotReady:  "The upgrade package or configuration is not ready",
		biz.ErrJobContinuousConflict: "This product module already has a continuous upgrade job",
		biz.ErrJobUploadNotReady:     "The target upload is unavailable",
		biz.ErrJobDisabled:           "Jobs are disabled",
		biz.ErrJobConfigPushConflict: "This product already has an unfinished configuration push job",
		biz.ErrJobCanceled:           "The job was canceled",
		biz.ErrJobEnded:              "The job reached its scheduled end time",
		biz.ErrJobTargetUnavailable:  "The target device is no longer available",
		biz.ErrDeviceDeleted:         "The device was deleted",
		biz.ErrAlreadyApplied:        "The device already runs the target version",
	}
}
