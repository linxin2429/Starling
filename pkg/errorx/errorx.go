// Package errorx 定义平台统一的领域错误模型。
//
// 一个错误由四部分组成：
//
//   - Code：错误类别，决定 gRPC 状态码与 HTTP 状态码；
//   - Reason：UPPER_SNAKE 形式的全局唯一错误原因，供调用方程序化判断；
//   - Message：面向用户的默认消息（中文），可经 Catalog 本地化；
//   - Metadata：结构化上下文，会进入 google.rpc.ErrorInfo.metadata。
//
// 使用约定：
//
//	var ErrDeviceNotFound = errorx.NotFound("DEVICE_NOT_FOUND", "设备不存在")
//	return ErrDeviceNotFound.WithMetadata("device_id", id)          // 返回
//	if errors.Is(err, ErrDeviceNotFound) { ... }                     // 按 Reason 判断
//
// Error 为不可变值：WithXxx 方法总是返回副本，因此可以安全地把错误定义为包级哨兵。
package errorx

import (
	"context"
	"errors"
	"fmt"
	"maps"
)

// 平台通用错误原因。服务专属的原因在各服务 proto 的错误枚举中定义。
const (
	ReasonInvalidArgument    = "INVALID_ARGUMENT"
	ReasonUnauthenticated    = "UNAUTHENTICATED"
	ReasonPermissionDenied   = "PERMISSION_DENIED"
	ReasonNotFound           = "NOT_FOUND"
	ReasonAlreadyExists      = "ALREADY_EXISTS"
	ReasonConflict           = "CONFLICT"
	ReasonPreconditionFailed = "PRECONDITION_FAILED"
	ReasonRateLimited        = "RATE_LIMITED"
	ReasonQuotaExceeded      = "QUOTA_EXCEEDED"
	ReasonUnimplemented      = "UNIMPLEMENTED"
	ReasonInternal           = "INTERNAL"
	ReasonUnavailable        = "UNAVAILABLE"
	ReasonTimeout            = "TIMEOUT"
	ReasonCanceled           = "CANCELED"
	ReasonTenantMismatch     = "TENANT_MISMATCH"
	ReasonUnknown            = "UNKNOWN"
	// ReasonRouteNotFound 表示 HTTP 入口没有与请求路径匹配的接口（NOT_FOUND）。
	ReasonRouteNotFound = "ROUTE_NOT_FOUND"
	// ReasonMethodNotAllowed 表示 HTTP 入口的路径存在但不接受该请求方法（UNIMPLEMENTED，北向固定 405）。
	ReasonMethodNotAllowed = "METHOD_NOT_ALLOWED"
	// ReasonRequestBodyTooLarge 表示请求体超过入口的大小上限（INVALID_ARGUMENT，北向固定 413，metadata limit_bytes）。
	ReasonRequestBodyTooLarge = "REQUEST_BODY_TOO_LARGE"
	// ReasonPurgeNotFound 表示清理记录不存在或与请求租户不符（NOT_FOUND）。
	ReasonPurgeNotFound = "PURGE_NOT_FOUND"
	// ReasonPurgeRoundMismatch 表示清理回执轮次已不匹配（ABORTED，metadata round）。
	ReasonPurgeRoundMismatch = "PURGE_ROUND_MISMATCH"
)

// Error 是平台统一的领域错误，实现 error 接口。
type Error struct {
	code     Code
	reason   string
	message  string
	metadata map[string]string
	cause    error
	domain   string
}

// New 创建错误。reason 应为 UPPER_SNAKE 形式且全局唯一。
func New(code Code, reason, message string) *Error {
	return &Error{code: code, reason: reason, message: message}
}

// Newf 创建错误，消息支持格式化。
func Newf(code Code, reason, format string, args ...any) *Error {
	return New(code, reason, fmt.Sprintf(format, args...))
}

// Code 返回错误类别。
func (e *Error) Code() Code { return e.code }

// Reason 返回错误原因。
func (e *Error) Reason() string { return e.reason }

// Message 返回默认消息。
func (e *Error) Message() string { return e.message }

// Metadata 返回元数据的副本。
func (e *Error) Metadata() map[string]string { return maps.Clone(e.metadata) }

// Cause 返回底层原因（可能为 nil）。
func (e *Error) Cause() error { return e.cause }

// Domain 返回错误的来源域（google.rpc.ErrorInfo.domain，如 iam.iot）。本进程产生的错误为空；
// 从下游 gRPC 调用还原的错误（grpcx.FromError）带下游的域，转发时据此保留错误来源。
func (e *Error) Domain() string { return e.domain }

// WithDomain 返回设置了来源域的副本。来源域只用于标识错误来自哪个服务，不参与 errors.Is 判定。
func (e *Error) WithDomain(domain string) *Error {
	c := e.clone()
	c.domain = domain
	return c
}

// WithMetadata 返回追加了键值对的副本；kv 必须成对出现，落单的键会被忽略。
func (e *Error) WithMetadata(kv ...string) *Error {
	c := e.clone()
	if c.metadata == nil {
		c.metadata = make(map[string]string, len(kv)/2)
	}
	for i := 0; i+1 < len(kv); i += 2 {
		c.metadata[kv[i]] = kv[i+1]
	}
	return c
}

// WithMessage 返回替换了默认消息的副本。
func (e *Error) WithMessage(message string) *Error {
	c := e.clone()
	c.message = message
	return c
}

// WithMessagef 返回替换了默认消息（格式化）的副本。
func (e *Error) WithMessagef(format string, args ...any) *Error {
	return e.WithMessage(fmt.Sprintf(format, args...))
}

// WithCause 返回包装了底层原因的副本，底层原因可经 errors.Unwrap 取得。
func (e *Error) WithCause(cause error) *Error {
	c := e.clone()
	c.cause = cause
	return c
}

// Error 实现 error 接口，格式为 "REASON: message: cause"。
func (e *Error) Error() string {
	s := e.reason
	if e.message != "" {
		s += ": " + e.message
	}
	if e.cause != nil {
		s += ": " + e.cause.Error()
	}
	return s
}

// Unwrap 返回底层原因。
func (e *Error) Unwrap() error { return e.cause }

// Is 实现 errors.Is：当目标同为 *Error 且 Reason 相同时视为同一错误。
func (e *Error) Is(target error) bool {
	var t *Error
	if !errors.As(target, &t) || t == nil {
		return false
	}
	return e.reason == t.reason
}

func (e *Error) clone() *Error {
	c := *e
	c.metadata = maps.Clone(e.metadata)
	return &c
}

// From 将任意错误转换为 *Error：
// 链路中已有 *Error 时直接返回；context 取消/超时映射为对应类别；其余映射为 CodeInternal。
func From(err error) *Error {
	if err == nil {
		return nil
	}
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	switch {
	case errors.Is(err, context.Canceled):
		return Canceled(ReasonCanceled, "请求已取消").WithCause(err)
	case errors.Is(err, context.DeadlineExceeded):
		return DeadlineExceeded(ReasonTimeout, "请求超时").WithCause(err)
	default:
		return Internal(ReasonInternal, "服务内部错误").WithCause(err)
	}
}

// CodeOf 返回错误的类别；nil 返回 CodeOK。
func CodeOf(err error) Code {
	if err == nil {
		return CodeOK
	}
	return From(err).code
}

// ReasonOf 返回错误原因；nil 返回空字符串。
func ReasonOf(err error) string {
	if err == nil {
		return ""
	}
	return From(err).reason
}

// IsCode 判断错误是否属于指定类别。
func IsCode(err error, code Code) bool {
	return err != nil && CodeOf(err) == code
}

// IsReason 判断错误原因是否为 reason。
func IsReason(err error, reason string) bool {
	return err != nil && ReasonOf(err) == reason
}

// ReasonCoder 由 protoc-gen-go-errors 为错误原因枚举生成的方法集实现：
// Reason 返回去掉枚举前缀的原因，Code 返回 google.rpc.Code 数值。
type ReasonCoder interface {
	Reason() string
	Code() int32
}

// FromReason 用生成的错误原因枚举创建错误，类别取自枚举定义。
func FromReason(r ReasonCoder, message string) *Error {
	return New(Code(r.Code()), r.Reason(), message)
}

// IsReasonOf 判断错误原因是否为指定的错误原因枚举。
func IsReasonOf(err error, r ReasonCoder) bool {
	return IsReason(err, r.Reason())
}
