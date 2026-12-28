// Package biz 是 iam 的领域层：租户、用户、部门、角色、数据范围、可授予性、认证、会话、应用、审计与平台目录的
// 领域模型与用例。只依赖本包定义的端口（由 internal/data 实现）与纯工具包（errorx、clock、idgen、principal、authz 的
// 模式判定），不依赖数据库、缓存、消息、传输层与生成的 proto 代码（LAY-21、LAY-22，depguard 强制）。
package biz

import "github.com/linxin2429/Starling/pkg/errorx"

// 领域错误（reason 与 api/proto/iot/iam/v1/errors.proto 的 IamErrorReason 一一对应，去掉 IAM_ERROR_REASON_ 前缀；
// 一致性由 internal/service/errors_test.go 校验）。消息为中文默认文案，英文模板见 service.RegisterMessages。
// 需要 metadata 的错误由调用方 WithMetadata 补充（键名见 proto 注释）。
var (
	ErrTenantNotFound          = errorx.NotFound("TENANT_NOT_FOUND", "租户不存在")
	ErrTenantCodeDuplicated    = errorx.AlreadyExists("TENANT_CODE_DUPLICATED", "租户编码已被占用")
	ErrTenantDisabled          = errorx.FailedPrecondition("TENANT_DISABLED", "租户已停用")
	ErrPlatformTenantProtected = errorx.FailedPrecondition("PLATFORM_TENANT_PROTECTED", "平台租户受保护，不能执行该操作")
	ErrPlanNotFound            = errorx.NotFound("PLAN_NOT_FOUND", "套餐不存在")
	ErrFeatureNotEnabled       = errorx.FailedPrecondition("FEATURE_NOT_ENABLED", "租户未开通该功能")
	ErrSecurityPolicyInvalid   = errorx.InvalidArgument("SECURITY_POLICY_INVALID", "安全策略超出平台允许的范围")

	// ErrTenantNotDisabled 表示申请注销前必须先停用租户。
	ErrTenantNotDisabled = errorx.FailedPrecondition("TENANT_NOT_DISABLED", "请先停用租户，再申请注销")
	// ErrTenantDeleting 表示租户在注销冷静期内，不能被修改、停用或启用。
	ErrTenantDeleting = errorx.FailedPrecondition("TENANT_DELETING", "租户处于注销冷静期")
	// ErrTenantNotDeleting 表示没有可撤回的注销申请。
	ErrTenantNotDeleting = errorx.FailedPrecondition("TENANT_NOT_DELETING", "租户没有可撤回的注销申请")
	// ErrTenantPurgeStarted 表示已进入不可撤回的清除阶段。
	ErrTenantPurgeStarted = errorx.FailedPrecondition("TENANT_PURGE_STARTED", "租户数据已开始清除")
	// ErrTenantPurgeDisabled 表示平台尚未开放注销申请。
	ErrTenantPurgeDisabled = errorx.FailedPrecondition("TENANT_PURGE_DISABLED", "租户注销功能未启用")
	// ErrTenantPurgeNotFound 表示租户从未申请注销。
	ErrTenantPurgeNotFound = errorx.NotFound("TENANT_PURGE_NOT_FOUND", "租户没有注销记录")

	ErrUserNotFound        = errorx.NotFound("USER_NOT_FOUND", "用户不存在")
	ErrUsernameDuplicated  = errorx.AlreadyExists("USERNAME_DUPLICATED", "登录名已存在")
	ErrUserDisabled        = errorx.FailedPrecondition("USER_DISABLED", "用户已禁用")
	ErrUserProtected       = errorx.FailedPrecondition("USER_PROTECTED", "受保护的用户不允许该操作")
	ErrLoginFailed         = errorx.Unauthenticated("LOGIN_FAILED", "租户编码、登录名或口令错误")
	ErrAccountLocked       = errorx.FailedPrecondition("ACCOUNT_LOCKED", "账号因连续登录失败已被临时锁定")
	ErrCaptchaRequired     = errorx.FailedPrecondition("CAPTCHA_REQUIRED", "需要验证码")
	ErrCaptchaInvalid      = errorx.InvalidArgument("CAPTCHA_INVALID", "验证码错误或已失效")
	ErrPasswordPolicy      = errorx.InvalidArgument("PASSWORD_POLICY_VIOLATED", "新口令不满足口令策略")
	ErrPasswordExpired     = errorx.FailedPrecondition("PASSWORD_EXPIRED", "口令已过期，请先修改口令")
	ErrPasswordMismatch    = errorx.InvalidArgument("PASSWORD_MISMATCH", "原口令不正确")
	ErrLoginIPDenied       = errorx.PermissionDenied("LOGIN_IP_DENIED", "登录来源不在允许范围内")
	ErrRefreshTokenInvalid = errorx.Unauthenticated("REFRESH_TOKEN_INVALID", "登录已失效，请重新登录")
	ErrRefreshTokenReused  = errorx.Unauthenticated("REFRESH_TOKEN_REUSED", "检测到令牌重复使用，会话已注销，请重新登录")
	ErrSessionNotFound     = errorx.NotFound("USER_SESSION_NOT_FOUND", "会话不存在")

	// ErrMFARequired 表示刷新令牌或过期改密需要完成第二步。
	ErrMFARequired = errorx.Unauthenticated("MFA_REQUIRED", "请先完成多因素认证")
	// ErrMFACodeInvalid 表示验证码校验失败或恢复码已使用。
	ErrMFACodeInvalid = errorx.InvalidArgument("MFA_CODE_INVALID", "验证码或恢复码无效")
	// ErrMFAChallengeInvalid 表示挑战过期、来源变化或验证次数用尽。
	ErrMFAChallengeInvalid = errorx.Unauthenticated("MFA_CHALLENGE_INVALID", "多因素认证挑战已失效，请重新登录")
	// ErrMFANotEnrolled 表示用户尚未绑定验证器。
	ErrMFANotEnrolled = errorx.FailedPrecondition("MFA_NOT_ENROLLED", "尚未绑定验证器")
	// ErrMFAAlreadyEnrolled 表示同一用户已绑定验证器。
	ErrMFAAlreadyEnrolled = errorx.FailedPrecondition("MFA_ALREADY_ENROLLED", "已绑定验证器")
	// ErrMFAEnforced 表示当前策略禁止停用验证器。
	ErrMFAEnforced = errorx.FailedPrecondition("MFA_ENFORCED", "当前安全策略要求启用多因素认证")
	// ErrReauthenticationRequired 表示无本地口令的用户须建立新会话。
	ErrReauthenticationRequired = errorx.FailedPrecondition("REAUTHENTICATION_REQUIRED", "请重新登录后操作")

	// ErrRoleSeparationConflict 表示角色权限并集违反职责分离约束。
	ErrRoleSeparationConflict = errorx.FailedPrecondition("ROLE_SEPARATION_CONFLICT", "角色组合违反职责分离要求")
	// ErrOfficerLastSecurityAdmin 防止免去最后一名在用的安全管理员。
	ErrOfficerLastSecurityAdmin = errorx.FailedPrecondition("OFFICER_LAST_SECURITY_ADMIN", "不能免去最后一名在用的安全管理员")
	// ErrOfficerIdentityLinked 表示已关联外部身份，不能担任安全管理员或审计员。
	ErrOfficerIdentityLinked = errorx.FailedPrecondition("OFFICER_IDENTITY_LINKED", "已关联外部身份的用户不能担任该职务")

	// ErrIdentityProviderNotFound 表示身份源不存在或不可见。
	ErrIdentityProviderNotFound = errorx.NotFound("IDENTITY_PROVIDER_NOT_FOUND", "身份源不存在")
	// ErrIdentityProviderNameDuplicated 表示同一租户已使用此身份源名称。
	ErrIdentityProviderNameDuplicated = errorx.AlreadyExists("IDENTITY_PROVIDER_NAME_DUPLICATED", "身份源名称已存在")
	// ErrIdentityProviderInUse 表示已存在关联，不能修改身份归属参数。
	ErrIdentityProviderInUse = errorx.FailedPrecondition("IDENTITY_PROVIDER_IN_USE", "身份源仍在使用")
	// ErrIdentityProviderUnavailable 表示目录或身份源连接、TLS 或协议失败。
	ErrIdentityProviderUnavailable = errorx.Unavailable("IDENTITY_PROVIDER_UNAVAILABLE", "身份源暂不可用")
	// ErrIdentityNotLinked 表示该外部身份尚未关联用户。
	ErrIdentityNotLinked = errorx.FailedPrecondition("IDENTITY_NOT_LINKED", "尚未关联该外部身份")
	// ErrIdentityAlreadyLinked 表示该外部身份或当前用户已有关联。
	ErrIdentityAlreadyLinked = errorx.AlreadyExists("IDENTITY_ALREADY_LINKED", "外部身份已关联")
	// ErrIdentityUsernameConflict 表示自动开通时用户名不合法或已被占用。
	ErrIdentityUsernameConflict = errorx.AlreadyExists("IDENTITY_USERNAME_CONFLICT", "外部登录名不可用")
	// ErrIdentityStateInvalid 表示 OIDC 授权状态或浏览器绑定校验失败。
	ErrIdentityStateInvalid = errorx.Unauthenticated("IDENTITY_STATE_INVALID", "外部登录校验失败，请重新登录")
	// ErrLastCredential 防止解除最后一种可用的登录方式。
	ErrLastCredential = errorx.FailedPrecondition("LAST_CREDENTIAL", "不能解除最后一种登录方式")

	// ErrResourceGrantNotFound 表示资源授权不存在或不可见。
	ErrResourceGrantNotFound = errorx.NotFound("RESOURCE_GRANT_NOT_FOUND", "资源授权不存在")
	// ErrResourceGrantDuplicated 表示主体对该分组已获授权。
	ErrResourceGrantDuplicated = errorx.AlreadyExists("RESOURCE_GRANT_DUPLICATED", "资源授权已存在")

	// ErrIAMTaskNotFound 表示导入或导出任务不存在或不可见。
	ErrIAMTaskNotFound = errorx.NotFound("IAM_TASK_NOT_FOUND", "导入或导出任务不存在")
	// ErrIAMTaskFinished 表示任务已结束，不能取消。
	ErrIAMTaskFinished = errorx.FailedPrecondition("IAM_TASK_FINISHED", "导入或导出任务已结束")
	// ErrIAMTaskFileUnavailable 表示结果文件未就绪、不存在或已过期。
	ErrIAMTaskFileUnavailable = errorx.FailedPrecondition("IAM_TASK_FILE_UNAVAILABLE", "任务结果文件不可用")
	// ErrUserImportFileInvalid 表示导入文件的格式或内容不符合约定。
	ErrUserImportFileInvalid = errorx.InvalidArgument("USER_IMPORT_FILE_INVALID", "用户导入文件不合法")
	// ErrLogExportTooLarge 表示导出的日志超过 100 万行。
	ErrLogExportTooLarge = errorx.FailedPrecondition("LOG_EXPORT_TOO_LARGE", "导出超过 100 万行，请缩小范围")

	ErrDepartmentNotFound       = errorx.NotFound("DEPARTMENT_NOT_FOUND", "部门不存在")
	ErrDepartmentNameDuplicated = errorx.AlreadyExists("DEPARTMENT_NAME_DUPLICATED", "同级部门名称重复")
	ErrDepartmentNotEmpty       = errorx.FailedPrecondition("DEPARTMENT_NOT_EMPTY", "部门仍有下级部门或成员")
	ErrDepartmentTreeInvalid    = errorx.FailedPrecondition("DEPARTMENT_TREE_INVALID", "部门树约束不满足")

	ErrRoleNotFound           = errorx.NotFound("ROLE_NOT_FOUND", "角色不存在")
	ErrRoleCodeDuplicated     = errorx.AlreadyExists("ROLE_CODE_DUPLICATED", "角色编码已存在")
	ErrRoleInUse              = errorx.FailedPrecondition("ROLE_IN_USE", "角色仍被使用")
	ErrRoleBuiltinImmutable   = errorx.FailedPrecondition("ROLE_BUILTIN_IMMUTABLE", "内置角色不能修改或删除")
	ErrPermissionInvalid      = errorx.InvalidArgument("PERMISSION_PATTERN_INVALID", "权限模式格式非法")
	ErrPermissionNotGrantable = errorx.PermissionDenied("PERMISSION_NOT_GRANTABLE", "超出调用方可授予的范围")

	ErrAppNotFound       = errorx.NotFound("APP_NOT_FOUND", "应用不存在")
	ErrAppNameDuplicated = errorx.AlreadyExists("APP_NAME_DUPLICATED", "应用名称已存在")
	ErrAppDisabled       = errorx.FailedPrecondition("APP_DISABLED", "应用已禁用")
	ErrAccessKeyNotFound = errorx.NotFound("ACCESS_KEY_NOT_FOUND", "访问密钥不存在")
	ErrAccessKeyLimit    = errorx.FailedPrecondition("ACCESS_KEY_LIMIT_EXCEEDED", "有效访问密钥已达上限")
)

// 公共原因（errorx 预定义的 reason，不在 IamErrorReason 中重复）。
var (
	// ErrConflict 表示 etag 不匹配（ABORTED / CONFLICT）。
	ErrConflict = errorx.Aborted(errorx.ReasonConflict, "资源已被修改，请刷新后重试")
	// ErrPreconditionFailed 表示操作的前置条件不满足（如非强制删除仍有访问密钥的应用）。
	ErrPreconditionFailed = errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "操作的前置条件不满足")
	// ErrUnavailable 表示依赖暂不可用（fail closed 的场景，如 Valkey 不可用时需要验证码的登录）。
	ErrUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "服务暂不可用，请稍后重试")
)

// InvalidField 返回字段校验失败的 INVALID_ARGUMENT 错误（errorx.InvalidField，metadata field.<路径>）。
func InvalidField(field, message string) *errorx.Error { return errorx.InvalidField(field, message) }
