package errorx

// 以下构造函数按错误类别创建错误，reason 应为 UPPER_SNAKE 形式且全局唯一。

// InvalidArgument 表示请求参数非法（HTTP 400）。
func InvalidArgument(reason, message string) *Error {
	return New(CodeInvalidArgument, reason, message)
}

// InvalidField 表示请求字段校验失败（INVALID_ARGUMENT，reason INVALID_ARGUMENT，消息「请求参数校验失败」），
// metadata field.<field> 为 message，与 grpcx 的字段违例格式一致。
func InvalidField(field, message string) *Error {
	return InvalidArgument(ReasonInvalidArgument, "请求参数校验失败").WithMetadata("field."+field, message)
}

// FailedPrecondition 表示系统状态不满足操作前提（HTTP 400）。
func FailedPrecondition(reason, message string) *Error {
	return New(CodeFailedPrecondition, reason, message)
}

// OutOfRange 表示参数超出有效范围（HTTP 400）。
func OutOfRange(reason, message string) *Error {
	return New(CodeOutOfRange, reason, message)
}

// Unauthenticated 表示未认证或凭据无效（HTTP 401）。
func Unauthenticated(reason, message string) *Error {
	return New(CodeUnauthenticated, reason, message)
}

// PermissionDenied 表示无权限（HTTP 403）。
func PermissionDenied(reason, message string) *Error {
	return New(CodePermissionDenied, reason, message)
}

// NotFound 表示资源不存在（HTTP 404）。
func NotFound(reason, message string) *Error {
	return New(CodeNotFound, reason, message)
}

// AlreadyExists 表示资源已存在（HTTP 409）。
func AlreadyExists(reason, message string) *Error {
	return New(CodeAlreadyExists, reason, message)
}

// Aborted 表示并发冲突，如乐观锁版本不匹配（HTTP 409）。
func Aborted(reason, message string) *Error {
	return New(CodeAborted, reason, message)
}

// ResourceExhausted 表示配额耗尽或被限流（HTTP 429）。
func ResourceExhausted(reason, message string) *Error {
	return New(CodeResourceExhausted, reason, message)
}

// Canceled 表示请求被调用方取消（HTTP 499）。
func Canceled(reason, message string) *Error {
	return New(CodeCanceled, reason, message)
}

// Internal 表示服务内部错误（HTTP 500），不应向用户暴露细节。
func Internal(reason, message string) *Error {
	return New(CodeInternal, reason, message)
}

// DataLoss 表示不可恢复的数据丢失或损坏（HTTP 500）。
func DataLoss(reason, message string) *Error {
	return New(CodeDataLoss, reason, message)
}

// Unimplemented 表示功能未实现（HTTP 501）。
func Unimplemented(reason, message string) *Error {
	return New(CodeUnimplemented, reason, message)
}

// Unavailable 表示服务暂不可用，可重试（HTTP 503）。
func Unavailable(reason, message string) *Error {
	return New(CodeUnavailable, reason, message)
}

// DeadlineExceeded 表示处理超时（HTTP 504）。
func DeadlineExceeded(reason, message string) *Error {
	return New(CodeDeadlineExceeded, reason, message)
}
