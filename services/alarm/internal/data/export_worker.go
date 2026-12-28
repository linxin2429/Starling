package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding"
	"errors"
	"fmt"
	"hash"
	"slices"
	"time"

	"go.opentelemetry.io/otel"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

const (
	targetSize = 8 << 20
	batchSize  = 1000
)

type progress struct {
	Upload        string
	NextPart      int32
	Parts         []oss.Part
	Rows, NextRow int
	Cursor        biz.RecordCursor
	Size, Pending int64
	Hash          []byte
	Sealed, Done  bool
	Expires       time.Time
}

type prepared struct {
	progress
	rows []map[string]any
	spec biz.ExportSpec
	file *biz.File
	key  oss.Key
}

func permanent(err error) error {
	switch {
	case errors.Is(err, biz.ErrFile), errors.Is(err, biz.ErrDenied), errors.Is(err, biz.ErrRange),
		errors.Is(err, biz.ErrExportLimit), errors.Is(err, biz.ErrInvalid), errors.Is(err,
			biz.ErrHistory), errors.Is(err, biz.ErrQuota):
		return mq.Permanent(err)
	}
	return err
}

// Prepare 核实原授权和不可变的查询，再准备下一批冻结行、上传或收尾。
func (e *Exports) Prepare(ctx context.Context, t *lro.Task) (any, error) {
	ctx, span := otel.Tracer("alarm").Start(ctx, "alarm.export_step")
	defer span.End()
	p, err := e.prepare(ctx, t)
	if err != nil {
		return nil, permanent(err)
	}
	return p, nil
}

func (e *Exports) prepare(ctx context.Context, t *lro.Task) (*prepared, error) {
	p := &prepared{}
	key, err := exportKey(t.TenantID, t.ID.String())
	if err != nil {
		return nil, err
	}
	p.key = key
	if err := decode(t.Checkpoint, &p.progress); err != nil {
		return nil, err
	}
	tenant := t.TenantID.String()
	err = e.Repo.InTx(ctx, tenant, func(ctx context.Context) error {
		v, err := e.Task(ctx, t.ID.String())
		if err != nil {
			return err
		}
		if !validOwner(v, t) {
			return biz.ErrFile
		}
		p.spec = v.Spec
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := e.Verify(ctx, tenant, p.spec); err != nil {
		return nil, err
	}
	switch {
	case p.Upload == "":
		p.NextPart = 1
		p.Upload, err = e.Bucket.CreateMultipartUpload(ctx, key, csvType)
		if err == nil && p.Upload == "" {
			return nil, biz.ErrFile
		}
	case p.Sealed:
		err = e.sendPart(ctx, t, p)
	case p.Pending > 0 && p.NextRow == 0:
		return nil, biz.ErrFile
	case p.Done:
		err = e.complete(ctx, p)
	default:
		err = e.capture(ctx, t, p)
	}
	return p, err
}

// Apply 在通用步骤的事务中写入至多 1000 条业务行。所有外部访问已完成。
func (e *Exports) Apply(ctx context.Context, tx *gorm.DB, t *lro.Task, v any, sc lro.StepContext) error {
	p, ok := v.(*prepared)
	key, keyErr := exportKey(t.TenantID, t.ID.String())
	if !ok || p == nil || keyErr != nil || key != p.key || tenantID(ctx) != t.TenantID.String() {
		return lro.ErrInvalidTask
	}
	if p.file != nil {
		body, err := encode(p.file)
		if err != nil {
			return err
		}
		return sc.Succeed(body)
	}
	for chunk := range slices.Chunk(p.rows, batchSize) {
		if err := tx.Table("alarm_export_row").Create(chunk).Error; err != nil {
			return err
		}
	}
	cp, err := encode(p.progress)
	if err != nil {
		return err
	}
	return sc.Advance(cp, nil, min(95, p.Rows*95/p.spec.MaxRows))
}

func (e *Exports) capture(ctx context.Context, t *lro.Task, p *prepared) error {
	return e.Repo.InTx(ctx, t.TenantID.String(), func(ctx context.Context) error {
		if p.Rows == 0 && len(p.Parts) == 0 {
			if err := e.freeze(ctx, t, p, csvHeader(p.spec.Kind)); err != nil {
				return err
			}
		}
		if p.spec.Kind == biz.Stats {
			return e.captureStats(ctx, t, p)
		}
		return e.captureRecords(ctx, t, p)
	})
}

func (e *Exports) captureStats(ctx context.Context, t *lro.Task, p *prepared) error {
	result, err := e.Repo.Statistics(ctx, p.spec.Query)
	if err != nil {
		return err
	}
	if err := e.freeze(ctx, t, p, summaryFields(result.Total)); err != nil {
		return err
	}
	for _, s := range result.Groups {
		if err := e.freeze(ctx, t, p, summaryFields(s)); err != nil {
			return err
		}
	}
	p.Rows = 1 + len(result.Groups)
	if p.Rows > min(batchSize, p.spec.MaxRows) {
		return biz.ErrExportLimit
	}
	p.Sealed, p.Done = true, true
	return nil
}

func (e *Exports) captureRecords(ctx context.Context, t *lro.Task, p *prepared) error {
	rows, err := e.Repo.Records(ctx, p.spec.Query, p.Cursor, batchSize, true)
	if err != nil {
		return err
	}
	for idx := range rows {
		r := rows[idx]
		p.Rows++
		if p.Rows > p.spec.MaxRows {
			return biz.ErrExportLimit
		}
		p.Cursor = biz.RecordCursor{At: r.CreatedAt, ID: r.ID}
		if err := e.freeze(ctx, t, p, recordCSV(r)); err != nil {
			return err
		}
		if p.Pending >= targetSize {
			p.Sealed = true
			return nil
		}
	}
	if len(rows) < batchSize {
		p.Sealed, p.Done = p.Pending > 0, true
		if !p.Sealed {
			p.Expires = e.Repo.now().Add(7 * 24 * time.Hour)
		}
	}
	return nil
}

func (e *Exports) freeze(ctx context.Context, t *lro.Task, p *prepared, fields []string) error {
	b, err := line(fields)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(b)
	row := e.Repo.fields(ctx, system)
	row["record_id"], row["record_created_at"] = optional(p.Cursor.ID), stamp(p.Cursor.At)
	row["task_id"], row["part_no"], row["row_no"] = t.ID, p.NextPart, p.NextRow
	row["body"], row["digest"] = b, sum[:]
	p.rows = append(p.rows, row)
	p.Pending += int64(len(b))
	p.NextRow++
	return nil
}

func readFrozen(tx *gorm.DB, t *lro.Task, p *prepared) (b []byte, err error) {
	if p.Pending <= 0 || p.Pending > targetSize+(64<<10) || p.NextRow < 1 {
		return nil, biz.ErrFile
	}
	rows, err := tx.Raw(`SELECT row_no,body,digest FROM alarm_export_row
  WHERE tenant_id=? AND task_id=? AND part_no=? ORDER BY row_no LIMIT ?`,
		t.TenantID, t.ID, p.NextPart, p.NextRow+1).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	b = make([]byte, 0, p.Pending)
	var n int
	for rows.Next() {
		var i int
		var body, digest []byte
		if err := rows.Scan(&i, &body, &digest); err != nil {
			return nil, err
		}
		h := sha256.Sum256(body)
		if n != i || !bytes.Equal(h[:], digest) || int64(len(b)+len(body)) > p.Pending {
			return nil, biz.ErrFile
		}
		b = append(b, body...)
		n++
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if n != p.NextRow || int64(len(b)) != p.Pending {
		return nil, biz.ErrFile
	}
	return b, nil
}

func validOwner(v biz.Task, t *lro.Task) bool {
	return v.ID == t.ID.String() && v.TenantID == t.TenantID.String() && t.CreatedBy != "" &&
		v.Creator == t.CreatedBy && t.Kind == "export" && v.Spec.MaxRows > 0 && v.Spec.MaxRows <= 100000
}

type runningDigest interface {
	hash.Hash
	encoding.BinaryMarshaler
	encoding.BinaryUnmarshaler
}

func restoreHash(state []byte) (runningDigest, error) {
	h, ok := sha256.New().(runningDigest)
	if !ok {
		return nil, biz.ErrFile
	}
	if len(state) > 0 {
		if err := h.UnmarshalBinary(state); err != nil {
			return nil, biz.ErrFile
		}
	}
	return h, nil
}

func (e *Exports) sendPart(ctx context.Context, t *lro.Task, p *prepared) error {
	var body []byte
	err := e.Repo.InTx(ctx, t.TenantID.String(), func(ctx context.Context) error {
		var err error
		body, err = readFrozen(e.Repo.tx(ctx), t, p)
		return err
	})
	if err != nil {
		return err
	}
	h, err := restoreHash(p.Hash)
	if err != nil {
		return err
	}
	if _, err := h.Write(body); err != nil {
		return fmt.Errorf("alarm: 计算分片摘要: %w", err)
	}
	p.Hash, err = h.MarshalBinary()
	if err != nil {
		return fmt.Errorf("alarm: 固化分片摘要: %w", err)
	}
	part, err := e.Bucket.UploadPart(ctx, p.key, p.Upload, p.NextPart, body)
	if err != nil {
		return err
	}
	if part.Number != p.NextPart || part.ETag == "" {
		return biz.ErrFile
	}
	p.Parts = append(p.Parts, part)
	if p.Done {
		p.Expires = e.Repo.now().Add(7 * 24 * time.Hour)
	}
	p.NextPart++
	p.Size += p.Pending
	p.Sealed, p.Pending, p.NextRow = false, 0, 0
	return nil
}

func (e *Exports) complete(ctx context.Context, p *prepared) error {
	if len(p.Parts) == 0 || len(p.Hash) == 0 || p.Rows < 0 || p.Rows > 100000 {
		return biz.ErrFile
	}
	h, err := restoreHash(p.Hash)
	if err != nil {
		return err
	}
	file := &biz.File{
		Key: p.key.String(), RowCount: int32(p.Rows), Size: p.Size, SHA256: h.Sum(nil), Snapshot: p.spec.Query.Snapshot,
		Expires: p.Expires,
	}
	// 完成回包可能丢失，按既定键、长度和内容摘要独立验证。重做时不延长对象寿命。
	completion := e.Bucket.CompleteMultipartUpload(ctx, p.key, p.Upload, p.Parts)
	if err := e.checkFile(ctx, p.key, file); err != nil {
		if completion != nil {
			return errors.Join(completion, err)
		}
		return err
	}
	p.file = file
	return nil
}
