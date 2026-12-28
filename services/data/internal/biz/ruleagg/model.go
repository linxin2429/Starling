// Package ruleagg 在固定的可信上行前缀内按列和采样毫秒去重，不使用普通属性或已发布的汇总。
package ruleagg

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// 单批、单片及 RPC 预算均按物理候选计算。
const (
	MaxCandidates = 50000000
	MaxPart       = 48000
	MaxStatements = 64
	MaxRows       = 200000
)

// ErrMissing 表示已登记的暂存确实不存在，必须从固定前缀的第一行开始。
var ErrMissing = errors.New("聚合暂存不存在")

// Request 固定读取轮次、设备顺序和函数。范围每次调用都须重验。
type Request struct {
	coverage.Read
	Scope                query.Scope
	RequestID, ProductID uuid.UUID
	Devices              []uuid.UUID
	Path                 string
	ModelVersion         int64
	Function             query.Function
}

// Result 保留请求顺序，Count 为去重后非空采样毫秒数。
type Result struct {
	DeviceID uuid.UUID
	Count    int64
	Value    any
}

// Evidence 核对租户、模型、路由和前缀，发现矛盾时登记缺口。
type Evidence interface {
	analytics.Proofs
	Pin(ctx context.Context, read coverage.Read) (coverage.Boundary, error)
	RecordGap(ctx context.Context, g coverage.Incident) error
}

// MirrorRead 只允许经过验证的数值列、目标和固定的 UPLINK 序号上界。
type MirrorRead struct {
	TenantID, ProductID uuid.UUID
	Devices             []uuid.UUID
	Upper               []int64
	Database            route.Database
	Field               schema.Field
	query.Page
}

// Candidate 为非空镜像行，主键以外的字段也用于核对跨库重复内容。
type Candidate struct {
	query.Cursor
	DeviceID            uuid.UUID
	Received            time.Time
	Partition, Sequence int64
	Value               any
}

// Store 中的计数和原始扫描使用完全相同的主谓词。
type Store interface {
	Counts(ctx context.Context, r MirrorRead, p query.Pending) (map[uuid.UUID]int64, error)
	Candidates(ctx context.Context, r MirrorRead, p query.Pending) ([]Candidate, error)
}

// Identity 是事务条件所需的不可变批次信息，包含原始请求、设备集合和证据摘要。
type Identity struct {
	ReadID, RequestID                       uuid.UUID
	ParamsDigest, DeviceDigest, ProofDigest [32]byte
	Request                                 coverage.Request
	Proof                                   coverage.Snapshot
}

// Lease 标识一次可提交的领取。Version 与上一个 Part 都需要匹配。
type Lease struct {
	Identity
	ID            uuid.UUID
	Version, Part int64
	Plan          Plan
	Ref           Ref
}

// Ledger 在短事务内固化分页计划，保存恢复指针或释放已计算完毕的批次。
type Ledger interface {
	Acquire(ctx context.Context, id *Identity) (Lease, error)
	Prepare(ctx context.Context, lease *Lease) error
	Save(ctx context.Context, lease *Lease, ref Ref, complete bool) error
}

// Ref 只能定位本次读取的私有对象，不能保存或接收任意 S3 路径。
type Ref struct {
	TenantID, ReadID, AttemptID uuid.UUID
	Digest                      [32]byte
}

// Stage 以不可变私有对象保存阶段值，PG 只切换摘要引用。
type Stage interface {
	Get(ctx context.Context, ref Ref, digest [32]byte) (State, error)
	Put(ctx context.Context, ref Ref, digest [32]byte, state State) (Ref, error)
	Delete(ctx context.Context, ref Ref) error
}

// Service 始终在 rule 重新授权的调用内读数，后台不延续查询本身。
type Service struct {
	Query    *query.Service
	Evidence Evidence
	Ledger   Ledger
	Stage    Stage
	Store    Store
	Observe  func(context.Context, string)
	Scanned  func(context.Context, string, int64)
}

func digest(v any) ([32]byte, error) {
	data, err := json.Marshal(v, json.Deterministic(true))
	if err != nil {
		return [32]byte{}, biz.ErrUnavailable.WithCause(err)
	}
	return sha256.Sum256(data), nil
}

func identity(r *Request, req coverage.Request, snapshot coverage.Snapshot, boundary coverage.Boundary,
) (Identity, error) {
	id := Identity{ReadID: r.ReadID, RequestID: r.RequestID, Request: req, Proof: snapshot}
	var err error
	id.DeviceDigest, err = digest(r.Devices)
	if err != nil {
		return id, err
	}
	id.ParamsDigest, err = digest([]any{r.Read, r.ProductID, r.Devices, r.Path, r.ModelVersion, r.Function})
	if err != nil {
		return id, err
	}
	// complete_from 随时间推进，实际交集由每次 Coverage 核实，不能因此丢弃所有进度。
	snapshot.CompleteFrom = time.Time{}
	id.ProofDigest, err = digest([]any{snapshot, boundary})
	return id, err
}

func (l *Lease) progress() ([32]byte, error) {
	return digest([]any{l.ParamsDigest, l.ProofDigest, l.Plan})
}

func pending() error { return biz.ErrIngestPending.WithMetadata("retry_after", "1s") }
