package latest

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// RuleProof 是单个已核实属性的来源。调用方还需检查授权、产品、模型兼容性和新鲜度。
type RuleProof struct {
	ProductID, MID          uuid.UUID
	ModelVersion            int64
	SampleTime, ReceiveTime time.Time
	Fingerprint             [sha256.Size]byte
}

const (
	proofBodySize = 65
	proofSize     = proofBodySize + sha256.Size
	maxFieldSize  = 4608
)

// ProofKey 的设备哈希标签与普通字段相同，便于在一个脚本中原子处理。
func ProofKey(tenantID, deviceID uuid.UUID) string {
	return "iot:dp-proof:" + suffix(tenantID, deviceID)
}

// 一旦观察到回拨或无法核实与主节点的时差，该句柄在换代前不会重新信任原有证明。
type proofClock struct {
	clock.Clock
	blocked atomic.Bool
}

func proofEpoch(c *cache.Client, id uuid.UUID, clocks []clock.Clock) (string, *proofClock, error) {
	if len(clocks) > 1 || (len(clocks) == 1 && clocks[0] == nil) {
		return "", nil, errorx.InvalidArgument("LATEST_INVALID_CLOCK", "仅允许指定一个可信时钟")
	}
	source := &proofClock{Clock: clock.Real()}
	if len(clocks) == 1 {
		source.Clock = clocks[0]
	}
	if id.Version() != 7 || id.Variant() != uuid.RFC4122 || c == nil || c.UniversalClient == nil {
		return "", nil, errorx.InvalidArgument("LATEST_INVALID_EPOCH", "须指定主节点连接及当前证明代")
	}
	if cluster, ok := c.UniversalClient.(*redis.ClusterClient); ok {
		o := cluster.Options()
		if o.ReadOnly || o.RouteByLatency || o.RouteRandomly {
			return "", nil, errorx.InvalidArgument("LATEST_REPLICA_FORBIDDEN", "来源证明仅允许访问主节点")
		}
	}
	return "p3/" + idgen.Compact(id), source, nil
}

// NewProofWriter 创建写入普通值和规则证明的专用句柄，epoch 在可信切换后由所有副本共用。
func NewProofWriter(c *cache.Client, epoch uuid.UUID, clocks ...clock.Clock) (*Writer, error) {
	name, source, err := proofEpoch(c, epoch, clocks)
	if err != nil {
		return nil, err
	}
	return &Writer{client: c, merge: redis.NewScript(proofMergeScript), epoch: name, clock: source}, nil
}

// NewRuleReader 创建只读取已核实字段的规则句柄。Get 和 GetMany 仍只供普通展示查询使用。
func NewRuleReader(c *cache.Client, epoch uuid.UUID, clocks ...clock.Clock) (*Reader, error) {
	name, source, err := proofEpoch(c, epoch, clocks)
	if err != nil {
		return nil, err
	}
	return &Reader{client: c, projection: redis.NewScript(projectionScript), epoch: name, clock: source}, nil
}

// 指纹绑定写入时的原始字节，不能经反序列化、重排或再编码。
func fingerprint(epoch, key, field string, body, value []byte) [sha256.Size]byte {
	h := sha256.New()
	var size [4]byte
	for _, part := range [][]byte{[]byte(epoch), []byte(key), []byte(field), body, value} {
		// 键和字段均受协议长度限制，值最多为单条属性的编码长度。
		binary.BigEndian.PutUint32(size[:], uint32(min(len(part), math.MaxUint32)))
		h.Write(size[:])
		h.Write(part)
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum
}

func (p RuleProof) valid() bool {
	return p.ProductID.Version() == 7 && p.ProductID.Variant() == uuid.RFC4122 &&
		p.MID.Version() == 7 && p.MID.Variant() == uuid.RFC4122 && p.ModelVersion > 0 &&
		!p.ReceiveTime.IsZero() && timestamppb.New(p.ReceiveTime).IsValid() &&
		timestamppb.New(p.SampleTime).IsValid() && p.SampleTime.UnixMilli() <= p.ReceiveTime.UnixMilli()
}

func (p RuleProof) encode(epoch, key, field string, value []byte) []byte {
	if !p.valid() {
		return nil
	}
	proof := make([]byte, proofSize)
	proof[0] = 1
	copy(proof[1:17], p.ProductID[:])
	copy(proof[17:33], p.MID[:])
	binary.BigEndian.PutUint64(proof[33:41], uint64(max(p.ModelVersion, 0)))
	putTime(proof[41:53], p.SampleTime)
	putTime(proof[53:65], p.ReceiveTime)
	sum := fingerprint(epoch, key, field, proof[:proofBodySize], value)
	copy(proof[proofBodySize:], sum[:])
	return proof
}

func putTime(dst []byte, t time.Time) {
	binary.BigEndian.PutUint64(dst[:8], uint64(t.Unix()))       //nolint:gosec // 负秒数按二补码保存。
	binary.BigEndian.PutUint32(dst[8:], uint32(t.Nanosecond())) //nolint:gosec // 归一化时间的纳秒始终在 [0,10^9) 内。
}

func proofTime(data []byte) time.Time {
	seconds := int64(binary.BigEndian.Uint64(data[:8])) //nolint:gosec // 还原有符号秒数。
	nanos := binary.BigEndian.Uint32(data[8:])
	if nanos >= 1_000_000_000 {
		return time.Time{}
	}
	return time.Unix(seconds, int64(nanos)).UTC()
}

func decodeProof(epoch, key, field, value, raw string) (RuleProof, bool) {
	if len(raw) != proofSize || raw[0] != 1 {
		return RuleProof{}, false
	}
	b := []byte(raw)
	sum := fingerprint(epoch, key, field, b[:proofBodySize], []byte(value))
	if [sha256.Size]byte(b[proofBodySize:]) != sum {
		return RuleProof{}, false
	}
	version := binary.BigEndian.Uint64(b[33:41])
	if version > math.MaxInt64 {
		return RuleProof{}, false
	}
	p := RuleProof{
		ProductID: uuid.UUID(b[1:17]), MID: uuid.UUID(b[17:33]), ModelVersion: int64(version),
		SampleTime: proofTime(b[41:53]), ReceiveTime: proofTime(b[53:65]), Fingerprint: sum,
	}
	return p, p.valid() && !p.SampleTime.IsZero()
}
