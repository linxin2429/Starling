// Package service 提供 OTA 的传输层错误本地化。
package service

import (
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/ota/internal/biz"
)

// RegisterMessages 注册 OTA 错误的英文模板。中文默认消息由领域错误提供。
func RegisterMessages(c *errorx.Catalog) {
	c.Register(errorx.LangEnUS, map[string]string{
		biz.ErrPackageNotFound.Reason():             "OTA package not found",
		biz.ErrProductNotFound.Reason():             "Product not found",
		biz.ErrDeviceNotFound.Reason():              "Device not found",
		biz.ErrPackageDuplicated.Reason():           "An OTA package with the same identity already exists",
		biz.ErrPackageStateInvalid.Reason():         "The current OTA package state does not allow this operation",
		biz.ErrPackageUploadInvalid.Reason():        "The uploaded file is missing or does not match the declared file",
		biz.ErrPackageInUse.Reason():                "An active job still references the OTA package",
		biz.ErrPackageLimitExceeded.Reason():        "The OTA package count limit has been reached",
		biz.ErrSigningKeyUnavailable.Reason():       "The OTA signing key is unavailable",
		biz.ErrDownloadProtocolUnsupported.Reason(): "MQTT downloads are limited to 16 MiB",
		biz.ErrJobEnded.Reason():                    "The OTA job has ended",
	})
}
