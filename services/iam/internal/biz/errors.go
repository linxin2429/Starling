// Package biz 是 iam 的领域层：租户、用户、部门、角色、数据范围、可授予性、认证、会话、应用、审计与平台目录的
// 领域模型与用例。只依赖本包定义的端口（由 internal/data 实现）与纯工具包（errorx、clock、idgen、principal、authz 的
// 模式判定），不依赖数据库、缓存、消息、传输层与生成的 proto 代码（LAY-21、LAY-22，depguard 强制）。
package biz

import "github.com/dengxinlin/iot-platform/pkg/errorx"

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

// InvalidField 返回字段校验失败的 INVALID_ARGUMENT 错误（metadata field.<路径>，与 grpcx 的字段违例格式一致）。
func InvalidField(field, message string) *errorx.Error {
	return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "请求参数校验失败").WithMetadata("field."+field, message)
}
