package coverage

import (
	"crypto/sha256"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// 各类缺口可以按位合并，只有普通历史影响汇总修复编号。
const (
	RawGap    = 1
	MirrorGap = 2
	StatusGap = 4
)

// Incident 是一次有稳定身份的覆盖异常。Stream 和 Sequence 仅用于真实写入的恢复核实。
type Incident struct {
	TenantID, ProductID, DeviceID, IncidentID uuid.UUID
	Sources                                   int
	Start, End                                time.Time
	Cause, Path                               string
	Stream                                    string
	Sequence                                  int64
}

// IncidentKey 对同代同一真实位置稳定派生编号，保留激活代 UUIDv7 时间前缀，不依赖业务载荷。
func IncidentKey(epoch uuid.UUID, stream string, seq int64) uuid.UUID {
	buf := append([]byte("data.gap/"), epoch[:]...)
	buf = append(strconv.AppendInt(buf, seq, 10), 0)
	digest := sha256.Sum256(append(buf, stream...))
	copy(epoch[6:], digest[:10])
	epoch[6] = epoch[6]&0x0f | 0x70
	epoch[8] = epoch[8]&0x3f | 0x80
	return epoch
}

// Valid 拒绝空时间区间或无法关联真实租户的内容。
func (g Incident) Valid() bool {
	return g.TenantID != uuid.Nil && g.IncidentID != uuid.Nil && g.Sources > 0 && g.Sources <= 7 &&
		g.scopeValid() && !g.Start.IsZero() && g.End.After(g.Start) &&
		(g.Stream == "" && g.Sequence == 0 || g.Stream != "" && g.Sequence > 0)
}

func (g Incident) scopeValid() bool {
	if g.DeviceID != uuid.Nil {
		return g.ProductID != uuid.Nil && g.Sources == StatusGap && g.Path == ""
	}
	return g.Path == "" || g.ProductID != uuid.Nil
}
