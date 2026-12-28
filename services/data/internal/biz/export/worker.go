package export

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"io"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// Prepare 只执行可重做的事务外工作。检查点是下一步唯一允许使用的暂存清单。
func (s *Service) Prepare(ctx context.Context, w Work) (Outcome, error) {
	now := s.Clock.Now()
	if !now.Before(w.Created.Add(12 * time.Hour)) {
		return Outcome{}, limit("duration_hours", 12)
	}
	if !s.Admitted(w.Tenant) {
		return Outcome{}, biz.ErrPermissionDenied
	}
	ctx, cancel := context.WithTimeout(ctx, min(60*time.Second, w.Created.Add(12*time.Hour).Sub(now)))
	defer cancel()
	spec, err := s.Repo.LoadSpec(ctx, w.Tenant, w.Task)
	if err != nil {
		return Outcome{}, err
	}
	if err := spec.validate(now); err != nil {
		return Outcome{}, err
	}
	a := attempt{Service: s, Work: w, spec: spec}
	if err := a.permit(ctx); err != nil {
		return Outcome{}, err
	}
	if w.First {
		return a.initialize(ctx)
	}
	return a.advance(ctx)
}

func (a *attempt) advance(ctx context.Context) (Outcome, error) {
	var err error
	if err := json.Unmarshal(a.Checkpoint, &a.cp); err != nil {
		return Outcome{}, ErrCheckpoint
	}
	if err := a.cp.verify(a.spec.Selection); err != nil {
		return Outcome{}, err
	}
	if err := a.retire(ctx); err != nil {
		return Outcome{}, err
	}
	switch a.cp.Phase {
	case reading:
		err = a.read(ctx)
	case packing:
		err = a.pack(ctx)
	case uploading:
		err = a.upload(ctx)
	case completing:
		return a.complete(ctx)
	}
	if err != nil {
		return Outcome{}, err
	}
	if err := a.permit(ctx); err != nil {
		return Outcome{}, err
	}
	return a.marshal()
}

func (a *attempt) initialize(ctx context.Context) (Outcome, error) {
	if err := a.checkSource(ctx, a.spec.Selection); err != nil {
		return Outcome{}, err
	}
	if err := a.permit(ctx); err != nil {
		return Outcome{}, err
	}
	id, err := a.Files.Begin(ctx, a.File)
	if err != nil {
		return Outcome{}, err
	}
	a.cp = checkpoint{Version: 1, Phase: reading, UploadID: id}
	a.Progress = 1
	if err := a.permit(ctx); err != nil {
		return Outcome{}, err
	}
	return a.marshal()
}

// retire 仅清理上一步已完成归并且事务确认退休的输入分片。
func (a *attempt) retire(ctx context.Context) error {
	for _, id := range a.cp.Retired {
		if err := a.Files.Remove(ctx, a.File, id); err != nil {
			return err
		}
	}
	a.cp.Retired = nil
	return nil
}

func (a *attempt) pack(ctx context.Context) error {
	c := &a.cp
	if a.Format == XLSX {
		z := &zipBlocks{stage: func(data []byte) error {
			if _, maxBytes := limits(a.Format); c.Size+len(data) > maxBytes {
				return limit("file_bytes", maxBytes)
			}
			ref, err := a.stage(ctx, data)
			if err != nil {
				return err
			}
			c.Compressed = append(c.Compressed, ref)
			c.Size += len(data)
			return nil
		}}
		err := buildWorkbook(z, func(dst io.Writer) error {
			return a.writeSheet(ctx, dst)
		})
		if err != nil {
			return err
		}
	} else {
		c.Size = c.RawBytes
	}
	c.Phase = uploading
	a.Progress = 75
	return nil
}

func (a *attempt) part(ctx context.Context) ([]byte, error) {
	c := &a.cp
	var out bytes.Buffer
	need := min(partSize, c.Size-c.Uploaded)
	out.Grow(need)
	offset := c.Uploaded
	for _, b := range c.blocks(a.Format) {
		if offset >= b.Bytes {
			offset -= b.Bytes
			continue
		}
		data, err := a.load(ctx, b)
		if err != nil {
			return nil, err
		}
		out.Write(data[offset:min(len(data), offset+need-out.Len())])
		offset = 0
		if out.Len() == need {
			return out.Bytes(), nil
		}
	}
	return nil, ErrCheckpoint
}

func (a *attempt) upload(ctx context.Context) error {
	data, err := a.part(ctx)
	if err != nil {
		return err
	}
	if err := a.permit(ctx); err != nil {
		return err
	}
	c := &a.cp
	p := Part{Number: len(c.Parts) + 1, Bytes: len(data), Digest: sha256.Sum256(data)}
	p.ETag, err = a.Files.Upload(ctx, a.File, c.UploadID, p.Number, data)
	if err != nil {
		return err
	}
	a.measure(ctx, "final", len(data))
	c.Parts = append(c.Parts, p)
	c.Uploaded += len(data)
	a.Progress = 75 + int(24*int64(c.Uploaded)/int64(c.Size))
	if c.Uploaded == c.Size {
		c.Phase = completing
	}
	return nil
}

// 完成上传前及收到应答后均须复核原范围，租约检查紧邻外部操作和结果交付。
func (a *attempt) readyToComplete(ctx context.Context) error {
	if err := a.checkSource(ctx, a.spec.Selection); err != nil {
		return err
	}
	return a.permit(ctx)
}

func (a *attempt) complete(ctx context.Context) (Outcome, error) {
	c := &a.cp
	if err := a.readyToComplete(ctx); err != nil {
		return Outcome{}, err
	}
	if err := a.Files.Complete(ctx, a.File, c.UploadID, c.Parts, int64(c.Size)); err != nil {
		return Outcome{}, err
	}
	if err := a.readyToComplete(ctx); err != nil {
		return Outcome{}, err
	}
	return Outcome{Progress: 100, Result: &Result{
		Rows: int64(c.Rows), Size: int64(c.Size), ReadStart: c.ReadStart, ReadEnd: c.ReadEnd,
		Expires: a.Clock.Now().UTC().Add(7 * 24 * time.Hour),
	}, Lease: a.current.CanDispatch}, nil
}

// Cleanup 只处理已提交且与本任务绑定的引用。失败由任务钩子计数，未提交尝试由存储生命周期兜底。
func (s *Service) Cleanup(ctx context.Context, f File, raw []byte, success bool) error {
	var c checkpoint
	if err := json.Unmarshal(raw, &c); err != nil {
		return ErrCheckpoint
	}
	if c.UploadID == "" {
		return nil
	}
	var first error
	if !success {
		first = s.Files.Abort(ctx, f, c.UploadID)
	}
	if err := c.verifyRefs(); err != nil {
		return errors.Join(first, err)
	}
	ids := make([]uuid.UUID, 0, maxRefs)
	ids = append(ids, c.Retired...)
	for _, b := range c.refs() {
		ids = append(ids, b.ID)
	}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return errors.Join(first, err)
		}
		if err := s.Files.Remove(ctx, f, id); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (a *attempt) writeSheet(ctx context.Context, dst io.Writer) error {
	for _, b := range a.cp.Staged {
		body, err := a.load(ctx, b)
		if err != nil {
			return err
		}
		if _, err := dst.Write(body); err != nil {
			return err
		}
	}
	return nil
}
