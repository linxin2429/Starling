package cache

import (
	"strings"
	"sync"
)

// SlotCount 是 Valkey Cluster 的哈希槽数。
const SlotCount = 16384

// Slot 计算与 CLUSTER KEYSLOT 一致的槽号。只使用第一对花括号中的非空标签，
// 没有闭合或首个标签为空时对完整的键计算 CRC16/XMODEM。
func Slot(key string) int {
	if _, rest, ok := strings.Cut(key, "{"); ok {
		if tag, _, closed := strings.Cut(rest, "}"); closed && tag != "" {
			key = tag
		}
	}
	var crc uint16
	for i := range len(key) {
		crc ^= uint16(key[i]) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return int(crc) % SlotCount
}

// SlotTag 返回指定槽的固定最短字母数字标签，不带花括号。
// 代标记与会话或离线队列共用槽时，将返回值放入键的首对花括号内。
// slot 必须在 [0, SlotCount) 范围内。
func SlotTag(slot int) string {
	return slotTags()[slot]
}

// 标签一经写入便不能变更。先按长度，再按 ASCII 码递增顺序枚举，保留每个槽的第一个标签。
// 该字符表在长度为 3 时已经覆盖全部槽。只有使用代标记的进程需要构建这张只读表。
var slotTags = sync.OnceValue(func() *[SlotCount]string {
	const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	const radix = len(alphabet)
	tags := new([SlotCount]string)
	remaining := SlotCount
	var buf [3]byte
	for size, limit := 1, radix; size <= len(buf); size, limit = size+1, limit*radix {
		for i := range limit {
			index := i
			for j := size - 1; j >= 0; j-- {
				buf[j] = alphabet[index%radix]
				index /= radix
			}
			slot := Slot(string(buf[:size]))
			if tags[slot] == "" {
				tags[slot] = string(buf[:size])
				remaining--
				if remaining == 0 {
					return tags
				}
			}
		}
	}
	return tags
})
