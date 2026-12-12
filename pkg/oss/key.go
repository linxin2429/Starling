package oss

import (
	"log/slog"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 对象键的长度约束：S3 的键上限为 1024 字节；单段上限与常见文件系统的文件名上限一致。
const (
	maxKeyBytes     = 1024
	maxSegmentBytes = 255
)

// Key 是经过租户前缀校验的对象键：形如 {tenantId}/seg/seg…，租户为规范形式的 UUID，其余每段只含
// [A-Za-z0-9._-] 且不是 "." 或 ".."。Key 只能由 TenantKey 拼接或 CheckTenantKey 校验得到，
// 本包的全部对象操作只接受 Key，因此读写与预签名之前必然做过租户校验（ADR-0013 约定 3）。
//
// 对象键不写日志（LOG-50）：Key 实现 slog.LogValuer，日志中只输出租户段。
type Key struct {
	tenant uuid.UUID
	s      string
}

// TenantKey 以租户 ID 与若干段拼接对象键。tenantID 不能是零值，至少一段；任一段不合法时返回 INVALID_ARGUMENT。
func TenantKey(tenantID uuid.UUID, segments ...string) (Key, error) {
	if tenantID == uuid.Nil {
		return Key{}, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "对象键的租户不能为空")
	}
	if len(segments) == 0 {
		return Key{}, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "对象键至少需要租户之后的一段")
	}
	for _, s := range segments {
		if err := validateSegment(s); err != nil {
			return Key{}, err
		}
	}
	s := tenantID.String() + "/" + strings.Join(segments, "/")
	if len(s) > maxKeyBytes {
		return Key{}, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "对象键超过 1024 字节")
	}
	return Key{tenant: tenantID, s: s}, nil
}

// CheckTenantKey 校验已保存的对象键（例如任务行中记录的结果文件键）属于 tenantID 并且每段合法。
// 首段不是该租户时返回 PERMISSION_DENIED（reason TENANT_MISMATCH），格式不合法时返回 INVALID_ARGUMENT。
func CheckTenantKey(tenantID uuid.UUID, key string) (Key, error) {
	if tenantID == uuid.Nil {
		return Key{}, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "对象键的租户不能为空")
	}
	first, rest, ok := strings.Cut(key, "/")
	if !ok || rest == "" {
		return Key{}, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "对象键缺少租户段之后的部分")
	}
	if first != tenantID.String() {
		return Key{}, errorx.PermissionDenied(errorx.ReasonTenantMismatch, "对象键不属于当前租户")
	}
	return TenantKey(tenantID, strings.Split(rest, "/")...)
}

// validateSegment 校验租户之后的一段。
func validateSegment(s string) error {
	if s == "" || s == "." || s == ".." {
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "对象键含有空段或相对路径段")
	}
	if len(s) > maxSegmentBytes {
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "对象键的单段超过 255 字节")
	}
	for i := range len(s) {
		if !segmentByte(s[i]) {
			return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "对象键只能包含字母、数字、点、下划线与连字符")
		}
	}
	return nil
}

func segmentByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-'
}

// String 返回完整的对象键，用于持久化（例如写入任务行）；不要写入日志。
func (k Key) String() string { return k.s }

// Tenant 返回键所属的租户。
func (k Key) Tenant() uuid.UUID { return k.tenant }

// IsZero 表示 k 未经 TenantKey 或 CheckTenantKey 构造。
func (k Key) IsZero() bool { return k.s == "" }

// LogValue 实现 slog.LogValuer：只输出租户段（LOG-50）。
func (k Key) LogValue() slog.Value {
	if k.IsZero() {
		return slog.StringValue("")
	}
	return slog.StringValue(k.tenant.String() + "/[REDACTED]")
}
