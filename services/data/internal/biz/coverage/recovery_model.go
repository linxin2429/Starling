package coverage

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/google/uuid"
)

// ModelWitness 同时绑定已冻结路径的两份修订、原始语义及 product 实际返回的当前语义。
// 数值路径必须在一个事务内同时核准普通列与资格镜像。
type ModelWitness struct {
	TenantID       uuid.UUID `json:"tenant_id"`
	ProductID      uuid.UUID `json:"product_id"`
	Path           string    `json:"path"`
	Version        int64     `json:"version"`
	Kind           string    `json:"kind"`
	Unit           string    `json:"unit"`
	Numeric        bool      `json:"numeric"`
	Digest         string    `json:"digest"`
	Previous       string    `json:"previous"`
	RawRevision    int64     `json:"raw_revision"`
	MirrorRevision int64     `json:"mirror_revision,omitzero"`
}

// HasTarget 仅检查离线操作的准确租户、产品和路径。其他字段由受信任来源补全。
func (m *ModelWitness) HasTarget() bool {
	return m != nil && m.TenantID.Version() == 7 && m.ProductID.Version() == 7 && m.Path != "" && len(m.Path) <= 129
}

func validModelDigest(d string) bool {
	if len(d) != sha256.Size*2 || strings.ToLower(d) != d {
		return false
	}
	_, err := hex.DecodeString(d)
	return err == nil
}

// Validate 校验签名清单的完整性。执行时另向 product、主库及消息系统重新取证。
func (m *ModelWitness) Validate() error {
	if !m.HasTarget() || m.Version <= 0 || m.Kind == "" || len(m.Kind) > 64 || len(m.Unit) > 128 ||
		m.RawRevision <= 0 || m.MirrorRevision < 0 || m.Numeric != (m.MirrorRevision > 0) ||
		!validModelDigest(m.Digest) || !validModelDigest(m.Previous) {
		return ErrEvidence
	}
	return nil
}
