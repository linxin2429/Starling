// Package idgen 提供平台统一的 ID 生成与解析。
//
// 平台实体 ID 一律使用 UUIDv7（RFC 9562）：前 48 位为毫秒时间戳，天然按时间有序，
// 作为数据库主键时具有良好的索引局部性；对外以标准 36 位字符串表示。
// TDengine 表名等不允许连字符的场景使用 32 位十六进制紧凑形式（Compact）。
package idgen

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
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

// NewV7At 用指定时间（毫秒精度，早于 Unix 纪元时按 0 处理）生成 UUIDv7（RFC 9562 §5.7）：
// 前 48 位为 t 的毫秒时间戳，其余 74 位随机。用于 ID 时间前缀必须等于业务时间的场景
// （如审计记录的 ID 与 occur_time 取自同一次时钟读数，ADR-0028）。同一毫秒内的多个 ID 不保证有序。
func NewV7At(t time.Time) uuid.UUID {
	var id uuid.UUID
	ms := t.UnixMilli()
	if ms < 0 {
		ms = 0
	}
	var ts [8]byte
	binary.BigEndian.PutUint64(ts[:], uint64(ms))
	copy(id[:6], ts[2:])
	_, _ = rand.Read(id[6:]) // crypto/rand.Read 不会返回错误（Go 1.24 起失败时直接终止进程）
	id[6] = id[6]&0x0f | 0x70 // 版本 7
	id[8] = id[8]&0x3f | 0x80 // 变体 10
	return id
}

// Derive 由 src 与序号 seq 确定性派生 UUIDv7（MQ-28）：保留 src 的 48 位毫秒时间前缀，其余 74 位取
// SHA-256(src 16 字节 ‖ 大端 uint32 seq) 的前 74 位。同一输入总得到同一结果，因此一条消息拆出多条时，
// 重新处理得到的 mid 不变，可以去重。seq 为 0 时返回 src。
func Derive(src uuid.UUID, seq uint32) uuid.UUID {
	if seq == 0 {
		return src
	}
	var in [20]byte
	copy(in[:16], src[:])
	binary.BigEndian.PutUint32(in[16:], seq)
	sum := sha256.Sum256(in[:])
	hi, lo := binary.BigEndian.Uint64(sum[:8]), binary.BigEndian.Uint64(sum[8:16])

	id := src
	binary.BigEndian.PutUint16(id[6:8], 0x7000|uint16(hi>>52)) // 版本 7，摘要第 0～11 位
	// 变体 10，摘要第 12～73 位
	binary.BigEndian.PutUint64(id[8:], 0x8000000000000000|(hi<<12|lo>>52)>>2)
	return id
}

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
