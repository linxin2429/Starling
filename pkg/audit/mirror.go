package audit

import (
	"crypto/sha256"

	"github.com/google/uuid"
)

// mirrorDomain 是跨租户副本 ID 派生的域分隔前缀。
const mirrorDomain = "iot-audit-mirror"

// MirrorID 派生审计记录在目标租户（平台租户）中的副本 ID（ADR-0028 第 5 条）：保留源 ID 的 48 位毫秒时间前缀
// （按 ID 定位分区的规则仍然成立），其余位取 SHA-256("iot-audit-mirror" ‖ 源 ID ‖ 目标租户 ID) 并设置 UUIDv7
// 的版本与变体位。同一源记录与目标租户总是得到同一 ID，重复投递幂等。
func MirrorID(source, targetTenant uuid.UUID) uuid.UUID {
	h := sha256.New()
	h.Write([]byte(mirrorDomain))
	h.Write(source[:])
	h.Write(targetTenant[:])
	sum := h.Sum(nil)
	var id uuid.UUID
	copy(id[:6], source[:6])
	copy(id[6:], sum[:10])
	id[6] = id[6]&0x0f | 0x70 // 版本 7
	id[8] = id[8]&0x3f | 0x80 // 变体 10
	return id
}
