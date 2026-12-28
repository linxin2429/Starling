package rollup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// ErrIntegrity 表示批次、内容或清单不可核实。不能把该候选代暴露为已发布。
var ErrIntegrity = errors.New("汇总代次、批次或名册无法核实")

// Step 返回固定 UTC 粒度宽度。未知粒度返回零。
func Step(grain string) time.Duration {
	switch grain {
	case "hour":
		return time.Hour
	case "day":
		return 24 * time.Hour
	}
	return 0
}

// Window 是一个策略当前修订下的唯一计算租约。
type Window struct {
	ID, GenerationID uuid.UUID
	Plan             Plan
	Target
	RepairSeq, LeaseVersion, PageCount, ExpectedRows, Attempts int64
	PageToken                                                  string
	Proof                                                      []byte
	Sealed                                                     bool
}

// Request 精确约束到窗口与当前路径。
func (w Window) Request(path string) coverage.Request {
	return coverage.Request{
		TenantID: w.Plan.Grant.TenantID, ProductID: w.Plan.ProductID, Source: coverage.Raw, Path: path,
		Start: w.Start, End: w.Start.Add(Step(w.Granularity)),
	}
}

// ProofDigest 绑定所有路径的来源、路由、修订、语义版本及修复号。滚动 KEEP 下界由每次读取再比较。
func ProofDigest(proofs []coverage.Snapshot) [32]byte {
	data := make([]byte, 0, 48*len(proofs))
	for i := range proofs {
		p := &proofs[i]
		data = append(data, p.Epoch[:]...)
		for _, v := range []int64{p.Revision, p.RouteRevision, p.ModelVersion, p.RepairSeq} {
			data = binary.BigEndian.AppendUint64(data, uint64(v)) //nolint:gosec // 固定宽度保留二进制位
		}
	}
	return sha256.Sum256(data)
}

// Batch 是单设备页的不可变引用。读写两端共用相同的排序和完整性约束。
type Batch struct {
	ID, TenantID, ProductID, GenerationID, WindowID uuid.UUID
	Start                                           time.Time
	Granularity                                     string
	Page, LeaseVersion, Size, Attempts              int64
	Devices                                         []uuid.UUID
	Paths                                           []string
	Digest                                          [32]byte
}

// Rows 按设备、路径的稠密笛卡尔积计算计划写入条数。
func (b Batch) Rows() int { return len(b.Devices) * len(b.Paths) }

// Validate 验证对象不跨租户、不重复设备路径、时间固定、页大小有界。
func (b Batch) Validate() error {
	for _, id := range []uuid.UUID{b.ID, b.TenantID, b.ProductID, b.GenerationID, b.WindowID} {
		if id.Version() != 7 || id.Variant() != uuid.RFC4122 {
			return ErrIntegrity
		}
	}
	step := Step(b.Granularity)
	if b.Page < 1 || step == 0 || b.Start.IsZero() || !b.Start.Equal(b.Start.UTC().Truncate(step)) ||
		analytics.ValidateKeys(b.Devices, 100) != nil || analytics.ValidateKeys(b.Paths, 10) != nil ||
		!slices.IsSorted(b.Paths) || !sorted(b.Devices) {
		return ErrIntegrity
	}
	return nil
}

func sorted(ids []uuid.UUID) bool {
	for i, id := range ids {
		if id == uuid.Nil || i > 0 && bytes.Compare(ids[i-1][:], id[:]) >= 0 {
			return false
		}
	}
	return true
}

// ValidMetric 核实统计量的完整性、路径列类型和采样时刻。
func ValidMetric(m analytics.Metric, kind tsl.Type, start, end time.Time) bool {
	if !m.Consistent() || math.IsNaN(m.Total()) || math.IsInf(m.Total(), 0) {
		return false
	}
	if m.Count == 0 {
		return true
	}
	_, integer := m.First.(int64)
	return integer == (kind == tsl.TypeInt || kind == tsl.TypeLong) && m.FirstTS >= start.UnixMilli() &&
		m.LastTS < end.UnixMilli()
}

// Check 用独立解析的目录复核待写全量数据。
func (b Batch) Check(fields []schema.Field, metrics []analytics.Metric) error {
	if b.Validate() != nil || len(fields) != len(b.Paths) || len(metrics) != b.Rows() {
		return ErrIntegrity
	}
	end := b.Start.Add(Step(b.Granularity))
	for i, m := range metrics {
		if !ValidMetric(m, fields[i%len(fields)].Type, b.Start, end) {
			return ErrIntegrity
		}
	}
	return nil
}

// PackIDs 将已排序的原始 UUID 值紧密串接，不保存文本或可选字段。
func PackIDs(ids []uuid.UUID) []byte {
	out := make([]byte, 0, len(ids)*16)
	for _, id := range ids {
		out = append(out, id[:]...)
	}
	return out
}

// UnpackIDs 校验清单长度与严格顺序。
func UnpackIDs(raw []byte) ([]uuid.UUID, error) {
	if len(raw)%16 != 0 || len(raw) > 16000 {
		return nil, ErrIntegrity
	}
	ids := make([]uuid.UUID, len(raw)/16)
	for i := range ids {
		ids[i] = uuid.UUID(raw[16*i : 16*(i+1)])
	}
	if !sorted(ids) {
		return nil, ErrIntegrity
	}
	return ids, nil
}

// Roster 的摘要覆盖完整设备集合，设备为空时也有 SHA-256。
type Roster struct {
	Digest [32]byte
	IDs    []uuid.UUID
}

// NewRoster 在所有写批均确认之后做跨页查重；设备清单取得所有权并原地排序。
func NewRoster(ids []uuid.UUID, rows int64, npaths int) (Roster, error) {
	if len(ids) > 100000 || npaths < 1 || npaths > 10 || int64(len(ids)*npaths) != rows {
		return Roster{}, ErrIntegrity
	}
	SortIDs(ids)
	if !sorted(ids) {
		return Roster{}, ErrIntegrity
	}
	return Roster{Digest: sha256.Sum256(PackIDs(ids)), IDs: ids}, nil
}

// Pages 以 1000 个 UUID 为一个独立清单页。
func (r Roster) Pages() int { return (len(r.IDs) + 999) / 1000 }

// Staging 是读端存入和写端只读载入私有对象的接口。
type Staging interface {
	Put(context.Context, Batch, []analytics.Metric) (Batch, error)
	Get(context.Context, Batch) ([]analytics.Metric, error)
	Delete(context.Context, Batch) error
}
