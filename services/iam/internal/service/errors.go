// Package service 是 iam 的传输层：gRPC 服务实现（proto ↔ 领域模型、update_mask 白名单、AIP-160 过滤、分页令牌）、
// InternalService，以及审计前后值的编码注册表。只依赖 biz 的用例与领域类型，不访问数据层（LAY-20、LAY-23）。
package service

import (
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// englishMessages 是 iam 领域错误的英文消息模板（ERR-42）；中文消息取自 biz 中哨兵的默认文案。
var englishMessages = map[string]string{
	biz.ErrTenantNotFound.Reason():           "Tenant not found",
	biz.ErrTenantCodeDuplicated.Reason():     "Tenant code is already in use",
	biz.ErrTenantDisabled.Reason():           "Tenant is disabled",
	biz.ErrPlatformTenantProtected.Reason():  "The platform tenant is protected",
	biz.ErrPlanNotFound.Reason():             "Plan not found",
	biz.ErrFeatureNotEnabled.Reason():        "Feature {feature} is not enabled for this tenant",
	biz.ErrSecurityPolicyInvalid.Reason():    "Security policy field {field} is out of the allowed range",
	biz.ErrTenantNotDisabled.Reason():        "Disable the tenant before requesting deletion",
	biz.ErrTenantDeleting.Reason():           "The tenant is in the deletion grace period",
	biz.ErrTenantNotDeleting.Reason():        "The tenant has no pending deletion request",
	biz.ErrTenantPurgeStarted.Reason():       "Tenant data deletion has already started",
	biz.ErrTenantPurgeDisabled.Reason():      "Tenant deletion is disabled",
	biz.ErrTenantPurgeNotFound.Reason():      "No tenant deletion request was found",
	biz.ErrUserNotFound.Reason():             "User not found",
	biz.ErrUsernameDuplicated.Reason():       "Username already exists",
	biz.ErrUserDisabled.Reason():             "User is disabled",
	biz.ErrUserProtected.Reason():            "The operation is not allowed on a protected user",
	biz.ErrLoginFailed.Reason():              "Incorrect tenant, username or password",
	biz.ErrAccountLocked.Reason():            "Account is temporarily locked, retry in {retry_after_seconds} seconds",
	biz.ErrCaptchaRequired.Reason():          "A captcha is required",
	biz.ErrCaptchaInvalid.Reason():           "Captcha is incorrect or expired",
	biz.ErrPasswordPolicy.Reason():           "The new password violates the password policy ({rule})",
	biz.ErrPasswordExpired.Reason():          "Password has expired, please change it first",
	biz.ErrPasswordMismatch.Reason():         "Current password is incorrect",
	biz.ErrLoginIPDenied.Reason():            "Login from this address is not allowed",
	biz.ErrRefreshTokenInvalid.Reason():      "Session has expired, please sign in again",
	biz.ErrRefreshTokenReused.Reason():       "Token reuse detected, the session was revoked; please sign in again",
	biz.ErrSessionNotFound.Reason():          "Session not found",
	biz.ErrDepartmentNotFound.Reason():       "Department not found",
	biz.ErrDepartmentNameDuplicated.Reason(): "A sibling department with the same name already exists",
	biz.ErrDepartmentNotEmpty.Reason():       "Department still has sub-departments or members",
	biz.ErrDepartmentTreeInvalid.Reason():    "Department tree constraint violated ({limit})",
	biz.ErrRoleNotFound.Reason():             "Role not found",
	biz.ErrRoleCodeDuplicated.Reason():       "Role code already exists",
	biz.ErrRoleInUse.Reason():                "Role is still assigned",
	biz.ErrRoleBuiltinImmutable.Reason():     "Built-in roles cannot be modified or deleted",
	biz.ErrPermissionInvalid.Reason():        "Invalid permission pattern {permission}",
	biz.ErrPermissionNotGrantable.Reason():   "Exceeds what the caller is allowed to grant ({check})",
	biz.ErrAppNotFound.Reason():              "App not found",
	biz.ErrAppNameDuplicated.Reason():        "App name already exists",
	biz.ErrAppDisabled.Reason():              "App is disabled",
	biz.ErrAccessKeyNotFound.Reason():        "Access key not found",
	biz.ErrAccessKeyLimit.Reason():           "The app already has the maximum number of active access keys",

	biz.ErrMFARequired.Reason():                    "Multi-factor authentication is required",
	biz.ErrMFACodeInvalid.Reason():                 "Invalid verification or recovery code",
	biz.ErrMFAChallengeInvalid.Reason():            "The MFA challenge is invalid or expired. Sign in again",
	biz.ErrMFANotEnrolled.Reason():                 "No authenticator is enrolled",
	biz.ErrMFAAlreadyEnrolled.Reason():             "An authenticator is already enrolled",
	biz.ErrMFAEnforced.Reason():                    "The security policy requires multi-factor authentication",
	biz.ErrReauthenticationRequired.Reason():       "Sign in again before proceeding",
	biz.ErrRoleSeparationConflict.Reason():         "The selected roles have conflicting duties",
	biz.ErrOfficerLastSecurityAdmin.Reason():       "Cannot dismiss the last active security administrator",
	biz.ErrOfficerIdentityLinked.Reason():          "A user linked to an external identity cannot hold this office",
	biz.ErrIdentityProviderNotFound.Reason():       "Identity provider not found",
	biz.ErrIdentityProviderNameDuplicated.Reason(): "Identity provider name already exists",
	biz.ErrIdentityProviderInUse.Reason():          "Identity provider is still in use",
	biz.ErrIdentityProviderUnavailable.Reason():    "Identity provider is temporarily unavailable",
	biz.ErrIdentityNotLinked.Reason():              "The external identity is not linked",
	biz.ErrIdentityAlreadyLinked.Reason():          "The external identity is already linked",
	biz.ErrIdentityUsernameConflict.Reason():       "The external username is unavailable",
	biz.ErrIdentityStateInvalid.Reason():           "External login validation failed. Sign in again",
	biz.ErrLastCredential.Reason():                 "Cannot unlink the last sign-in method",
	biz.ErrResourceGrantNotFound.Reason():          "Resource grant not found",
	biz.ErrResourceGrantDuplicated.Reason():        "Resource grant already exists",
	biz.ErrIAMTaskNotFound.Reason():                "Import or export task not found",
	biz.ErrIAMTaskFinished.Reason():                "Import or export task has finished",
	biz.ErrIAMTaskFileUnavailable.Reason():         "Task result file is unavailable",
	biz.ErrUserImportFileInvalid.Reason():          "Invalid user import file ({rule})",
	biz.ErrLogExportTooLarge.Reason():              "Over one million rows. Narrow the time range ({rule})",
}

// RegisterMessages 把 iam 领域错误的英文消息注册到 catalog，在服务装配时调用。
func RegisterMessages(catalog *errorx.Catalog) {
	catalog.Register(errorx.LangEnUS, englishMessages)
}

// allErrors 是 biz 中声明的全部 iam 领域错误（errors_test.go 与 proto 枚举逐一对照）。
var allErrors = []*errorx.Error{
	biz.ErrTenantNotFound, biz.ErrTenantCodeDuplicated, biz.ErrTenantDisabled, biz.ErrPlatformTenantProtected,
	biz.ErrPlanNotFound, biz.ErrFeatureNotEnabled, biz.ErrSecurityPolicyInvalid,
	biz.ErrTenantNotDisabled, biz.ErrTenantDeleting, biz.ErrTenantNotDeleting,
	biz.ErrTenantPurgeStarted, biz.ErrTenantPurgeDisabled, biz.ErrTenantPurgeNotFound,
	biz.ErrUserNotFound, biz.ErrUsernameDuplicated, biz.ErrUserDisabled, biz.ErrUserProtected,
	biz.ErrLoginFailed, biz.ErrAccountLocked, biz.ErrCaptchaRequired, biz.ErrCaptchaInvalid, biz.ErrPasswordPolicy,
	biz.ErrPasswordExpired, biz.ErrPasswordMismatch, biz.ErrLoginIPDenied, biz.ErrRefreshTokenInvalid,
	biz.ErrRefreshTokenReused, biz.ErrSessionNotFound,
	biz.ErrMFARequired, biz.ErrMFACodeInvalid, biz.ErrMFAChallengeInvalid,
	biz.ErrMFANotEnrolled, biz.ErrMFAAlreadyEnrolled, biz.ErrMFAEnforced,
	biz.ErrReauthenticationRequired, biz.ErrRoleSeparationConflict, biz.ErrOfficerLastSecurityAdmin,
	biz.ErrOfficerIdentityLinked, biz.ErrIdentityProviderNotFound, biz.ErrIdentityProviderNameDuplicated,
	biz.ErrIdentityProviderInUse, biz.ErrIdentityProviderUnavailable, biz.ErrIdentityNotLinked,
	biz.ErrIdentityAlreadyLinked, biz.ErrIdentityUsernameConflict, biz.ErrIdentityStateInvalid,
	biz.ErrLastCredential, biz.ErrResourceGrantNotFound, biz.ErrResourceGrantDuplicated,
	biz.ErrIAMTaskNotFound, biz.ErrIAMTaskFinished, biz.ErrIAMTaskFileUnavailable,
	biz.ErrUserImportFileInvalid, biz.ErrLogExportTooLarge,
	biz.ErrDepartmentNotFound, biz.ErrDepartmentNameDuplicated, biz.ErrDepartmentNotEmpty, biz.ErrDepartmentTreeInvalid,
	biz.ErrRoleNotFound, biz.ErrRoleCodeDuplicated, biz.ErrRoleInUse, biz.ErrRoleBuiltinImmutable,
	biz.ErrPermissionInvalid, biz.ErrPermissionNotGrantable,
	biz.ErrAppNotFound, biz.ErrAppNameDuplicated, biz.ErrAppDisabled, biz.ErrAccessKeyNotFound, biz.ErrAccessKeyLimit,
}
