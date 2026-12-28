package export

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
)

// File 通过内部任务 ID 而非外部路径唯一寻址。
type File struct {
	Tenant, Task uuid.UUID
	Format       string
}

// Part 为已经上传的成品片段，保留原始 ETag、顺序、长度与摘要。
type Part struct {
	Number, Bytes int
	ETag          string
	Digest        [32]byte
}

// Objects 不暴露任意键操作。最终对象与所有尝试暂存对象使用不同前缀。
type Objects interface {
	Ready(context.Context, uuid.UUID) error
	Begin(context.Context, File) (string, error)
	Put(context.Context, File, uuid.UUID, []byte) error
	Get(context.Context, File, uuid.UUID, int) ([]byte, error)
	Remove(context.Context, File, uuid.UUID) error
	Upload(context.Context, File, string, int, []byte) (string, error)
	Complete(context.Context, File, string, []Part, int64) error
	Abort(context.Context, File, string) error
	Head(context.Context, File, int64) error
	Sign(context.Context, File, time.Duration) (Download, error)
}

// ErrCheckpoint 表示提交的检查点、实际暂存数据或对象长度不一致，不能重新计算替代。
var ErrCheckpoint = errors.New("导出检查点或暂存片不完整")

type block struct {
	ID     uuid.UUID
	Bytes  int
	Digest [32]byte
}

type run struct {
	Blocks []block
	Offset int
}

const (
	reading    = "read"
	packing    = "pack"
	uploading  = "upload"
	completing = "finish"
)

type checkpoint struct {
	Version            int
	Phase, UploadID    string
	ReadStart, ReadEnd time.Time
	Position
	Rows, RawBytes            int
	Series                    []run
	PendingRows, PendingBytes int
	Staged, Compressed        []block
	Retired                   []uuid.UUID
	Size, Uploaded            int
	Parts                     []Part
}

func (c *checkpoint) blocks(format string) []block {
	if format == XLSX {
		return c.Compressed
	}
	return c.Staged
}

func (c *checkpoint) refs() []block {
	n := len(c.Staged) + len(c.Compressed)
	for _, r := range c.Series {
		n += len(r.Blocks)
	}
	out := make([]block, 0, n)
	out = append(out, c.Staged...)
	out = append(out, c.Compressed...)
	for _, r := range c.Series {
		out = append(out, r.Blocks...)
	}
	return out
}

func (c *checkpoint) verifyRefs() error {
	refs := c.refs()
	if len(refs)+len(c.Retired) > maxRefs {
		return limit("stage_refs", maxRefs)
	}
	seen := make(map[uuid.UUID]bool, len(refs)+len(c.Retired))
	for _, b := range refs {
		if b.ID.Version() != 7 || b.Bytes < 1 || b.Bytes > partSize+maxRow || seen[b.ID] ||
			b.Digest == ([32]byte{}) {
			return ErrCheckpoint
		}
		seen[b.ID] = true
	}
	for _, id := range c.Retired {
		if id.Version() != 7 || seen[id] {
			return ErrCheckpoint
		}
		seen[id] = true
	}
	return c.verifyOffsets()
}

func (c *checkpoint) verifyOffsets() error {
	for _, r := range c.Series {
		if r.Offset < 0 || r.Offset > 0 && (len(r.Blocks) == 0 || r.Offset >= r.Blocks[0].Bytes) {
			return ErrCheckpoint
		}
	}
	return nil
}

func (c *checkpoint) verify(s Selection) error {
	if c.Version != 1 || c.UploadID == "" || c.Device < 0 || c.Device > len(s.Devices) ||
		len(c.Series) > s.seriesCount() ||
		min(c.Rows, c.RawBytes, c.Size, c.Uploaded, c.PendingBytes, c.PendingRows) < 0 {
		return ErrCheckpoint
	}
	maxRows, maxBytes := limits(s.Format)
	if c.Rows > maxRows || c.PendingRows > maxRows-c.Rows {
		return limit("rows", maxRows)
	}
	if c.RawBytes > maxBytes || c.PendingBytes > maxBytes-c.RawBytes-overhead(s.Format) {
		return limit("raw_bytes", maxBytes)
	}
	if c.Size > maxBytes {
		return limit("file_bytes", maxBytes)
	}
	if err := c.verifyRefs(); err != nil {
		return err
	}
	if c.RawBytes != sizeOf(c.Staged) {
		return ErrCheckpoint
	}
	return c.verifyPhase(s)
}

func (c *checkpoint) verifyStage(s Selection) error {
	// 取数阶段不可携带已完成分片，打包前也不得登记压缩结果。
	if c.Phase == reading || c.Phase == packing {
		if len(c.Parts) > 0 || len(c.Compressed) > 0 || c.Size != 0 || c.Uploaded != 0 {
			return ErrCheckpoint
		}
	}
	if s.Format == CSV && len(c.Compressed) > 0 || (len(c.Staged) == 0) != c.ReadStart.IsZero() {
		return ErrCheckpoint
	}
	return nil
}

func (c *checkpoint) verifyPhase(s Selection) error {
	if err := c.verifyStage(s); err != nil {
		return err
	}
	switch c.Phase {
	case reading:
		if c.Device >= len(s.Devices) || !c.ReadEnd.IsZero() {
			return ErrCheckpoint
		}
	case packing, uploading, completing:
		if c.ReadEnd.IsZero() || c.Device != len(s.Devices) || len(c.Staged) == 0 || len(c.Series) > 0 ||
			c.PendingBytes != 0 ||
			c.PendingRows != 0 {
			return ErrCheckpoint
		}
	default:
		return ErrCheckpoint
	}
	if c.Phase == uploading || c.Phase == completing {
		return c.verifyParts(s.Format)
	}
	return nil
}

func sizeOf(refs []block) int {
	n := 0
	for _, b := range refs {
		n += b.Bytes
	}
	return n
}

func (c *checkpoint) verifyParts(format string) error {
	if c.Size <= 0 || c.Size != sizeOf(c.blocks(format)) || c.Uploaded > c.Size {
		return ErrCheckpoint
	}
	n := 0
	for i, p := range c.Parts {
		if p.Number != i+1 || p.ETag == "" || p.Bytes != min(partSize, c.Size-n) || p.Bytes <= 0 ||
			p.Digest == ([32]byte{}) {
			return ErrCheckpoint
		}
		n += p.Bytes
	}
	if c.Uploaded != n || (c.Phase == completing) != (n == c.Size) {
		return ErrCheckpoint
	}
	return nil
}

// Work 由任务执行器从已提交的一步构造。
type Work struct {
	File
	Creator      string
	Created      time.Time
	Checkpoint   []byte
	Progress     int
	First, Retry bool
}

// Outcome 只在锁行复核同一任务与步骤后采用。Lease 在事务内再次检查。
type Outcome struct {
	Progress   int
	Checkpoint []byte
	Result     *Result
	Lease      func() bool
}

type attempt struct {
	*Service
	Work
	spec    Spec
	current grant.Snapshot
	cp      checkpoint
}

func (a *attempt) permit(ctx context.Context) error {
	if !a.Admitted(a.Tenant) {
		return biz.ErrPermissionDenied
	}
	if live(a.current) {
		return nil
	}
	current, err := a.Confirm(ctx, a.spec, a.File, a.Creator, "export")
	if err != nil {
		return err
	}
	if !live(current) {
		return biz.ErrUnavailable
	}
	a.current = current
	return nil
}

func (a *attempt) stage(ctx context.Context, body []byte) (block, error) {
	if err := a.permit(ctx); err != nil {
		return block{}, err
	}
	if len(a.cp.refs())+len(a.cp.Retired) >= maxRefs {
		return block{}, limit("stage_refs", maxRefs)
	}
	b := block{ID: idgen.New(), Bytes: len(body), Digest: sha256.Sum256(body)}
	if err := a.Files.Put(ctx, a.File, b.ID, body); err != nil {
		return block{}, err
	}
	a.measure(ctx, "stage", len(body))
	return b, nil
}

func (a *attempt) measure(ctx context.Context, stage string, n int) {
	if a.Observe != nil {
		if a.Retry {
			stage = "retry"
		}
		a.Observe(ctx, stage, int64(n))
	}
}

func (a *attempt) load(ctx context.Context, b block) ([]byte, error) {
	data, err := a.Files.Get(ctx, a.File, b.ID, b.Bytes)
	if err != nil {
		return nil, err
	}
	if len(data) != b.Bytes || sha256.Sum256(data) != b.Digest {
		return nil, ErrCheckpoint
	}
	return data, nil
}

func (a *attempt) marshal() (Outcome, error) {
	if err := a.cp.verify(a.spec.Selection); err != nil {
		return Outcome{}, err
	}
	data, err := json.Marshal(a.cp)
	if err != nil {
		return Outcome{}, ErrCheckpoint
	}
	if len(data) > 256<<10 {
		return Outcome{}, limit("checkpoint_bytes", 256<<10)
	}
	return Outcome{Checkpoint: data, Progress: a.Progress, Lease: a.current.CanDispatch}, nil
}
