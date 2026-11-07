// Package idgen 提供平台统一的 ID 生成与解析。
//
// 平台实体 ID 一律使用 UUIDv7（RFC 9562）：前 48 位为毫秒时间戳，天然按时间有序，
// 作为数据库主键时具有良好的索引局部性；对外以标准 36 位字符串表示。
// TDengine 表名等不允许连字符的场景使用 32 位十六进制紧凑形式（Compact）。
package idgen

import (
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Generator 生成 UUID，便于测试注入确定性实现。
type Generator interface {
	// New 生成一个新的 UUID。
	New() uuid.UUID
}

// V7 是基于系统时间与 crypto/rand 的 UUIDv7 生成器。
type V7 struct{}

// New 生成一个 UUIDv7。随机源故障（极罕见）时退化为 UUIDv4，保证不会返回零值。
func (V7) New() uuid.UUID {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.New()
	}
	return id
}

// New 生成一个 UUIDv7。
func New() uuid.UUID { return V7{}.New() }

// NewString 生成一个 UUIDv7 的标准字符串形式。
func NewString() string { return New().String() }

// Parse 解析标准（36 位）或紧凑（32 位）形式的 UUID 字符串。
func Parse(s string) (uuid.UUID, error) {
	id, err := uuid.Parse(strings.TrimSpace(s))
	if err != nil {
		return uuid.Nil, fmt.Errorf("idgen: 非法的 UUID %q: %w", s, err)
	}
	return id, nil
}

// Compact 返回不含连字符的 32 位小写十六进制形式（用于 TDengine 表名等场景）。
func Compact(id uuid.UUID) string {
	return hex.EncodeToString(id[:])
}

// FromCompact 解析 Compact 生成的 32 位十六进制字符串。
func FromCompact(s string) (uuid.UUID, error) {
	if len(s) != 32 {
		return uuid.Nil, fmt.Errorf("idgen: 紧凑 UUID 长度应为 32，实际为 %d", len(s))
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return uuid.Nil, fmt.Errorf("idgen: 非法的紧凑 UUID %q: %w", s, err)
	}
	return uuid.FromBytes(b)
}

// Timestamp 返回 UUIDv7 中编码的毫秒时间戳；非 v7 返回 false。
func Timestamp(id uuid.UUID) (time.Time, bool) {
	if id.Version() != 7 {
		return time.Time{}, false
	}
	sec, nsec := id.Time().UnixTime()
	return time.Unix(sec, nsec).UTC(), true
}

// Sequence 是用于测试的确定性生成器，按序返回预设的 UUID，耗尽后返回递增的伪造值。
type Sequence struct {
	ids  []uuid.UUID
	next int
}

// NewSequence 创建确定性生成器。
func NewSequence(ids ...uuid.UUID) *Sequence {
	return &Sequence{ids: ids}
}

// New 返回下一个预设 UUID。
func (s *Sequence) New() uuid.UUID {
	defer func() { s.next++ }()
	if s.next < len(s.ids) {
		return s.ids[s.next]
	}
	var id uuid.UUID
	n := s.next + 1 // 从 1 开始，避免返回零值 UUID
	for i := 15; i >= 0 && n > 0; i-- {
		id[i] = byte(n)
		n >>= 8
	}
	return id
}
