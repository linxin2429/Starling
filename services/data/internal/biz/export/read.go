package export

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"time"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

type batch struct {
	bytes.Buffer
	rows, encoded, observations int
}

func (b *batch) full() bool {
	return b.rows >= stepRows || b.Len() >= partSize
}

var errFull = errors.New("本批次已满")

func (a *attempt) checkSource(ctx context.Context, s Selection) error {
	digest, err := a.Source.Validate(ctx, a.current.Actor(), s)
	if err != nil {
		return err
	}
	if digest != a.spec.Directory {
		return biz.ErrCoverageIncomplete
	}
	return nil
}

func (a *attempt) read(ctx context.Context) error {
	ctx = query.WithWorkload(ctx, query.Export)
	c, s := &a.cp, a.spec.Selection
	page := s.Source == Raw || s.Source == Status || s.Source == Event
	// 游标仅限制本次读数，完整性仍须覆盖已暂存的全部时间段。

	if err := a.checkSource(ctx, s); err != nil {
		return err
	}
	b := &batch{}
	if len(c.Staged) == 0 {
		if c.ReadStart.IsZero() {
			c.ReadStart = a.Clock.Now().UTC()
		}
		header, err := encodeCells(a.Format, s.header())
		if err != nil {
			return err
		}
		if err := appendRow(&b.Buffer, a.Format, 1, header); err != nil {
			return err
		}
	}
	if err := a.fill(ctx, b, page); err != nil {
		return err
	}
	if err := a.checkSource(ctx, s); err != nil {
		return err
	}
	return a.flush(ctx, b)
}

func (a *attempt) flush(ctx context.Context, b *batch) error {
	c, s := &a.cp, a.spec.Selection
	if b.Len() > 0 {
		ref, err := a.stage(ctx, b.Bytes())
		if err != nil {
			return err
		}
		c.Staged = append(c.Staged, ref)
		c.Rows += b.rows
		c.RawBytes += b.Len()
	}
	if c.Device == len(s.Devices) {
		c.Phase = packing
		c.ReadEnd = a.Clock.Now().UTC()
		a.Progress = 70
	} else {
		partial := float64(0)
		if !c.After.TS.IsZero() {
			partial = float64(c.After.TS.Sub(s.Start)) / float64(s.End.Sub(s.Start))
		}
		fraction := (float64(c.Device) + partial) / float64(len(s.Devices))
		a.Progress = max(a.Progress, 1+int(69*fraction))
	}
	return nil
}

func (a *attempt) page(ctx context.Context, b *batch) error {
	c := &a.cp
	before := b.rows
	more, err := a.Source.Page(ctx, a.current.Actor(), a.spec.Selection, c.Position, min(1000, stepRows-b.rows),
		func(cursor query.Cursor, row []string) error {
			if b.full() {
				return errFull
			}
			cells, err := encodeCells(a.Format, row)
			if err != nil {
				return err
			}
			if err := appendRow(&b.Buffer, a.Format, c.Rows+b.rows+2, cells); err != nil {
				return err
			}
			b.rows++
			c.After = cursor
			return nil
		})
	if err != nil {
		return err
	}
	if !more {
		c.Position = Position{Device: c.Device + 1}
	} else if b.rows == before {
		return biz.ErrUnavailable
	}
	return nil
}

// fetchRuns 先对单条序列完整计算，将未消费的有序行和下一步游标一起登记。
// 每个归并输入只驻留一个块，按同时参与归并的流数分配内存。
func (a *attempt) fetchRuns(ctx context.Context, b *batch) error {
	c, s := &a.cp, a.spec.Selection
	n := s.seriesCount()
	for len(c.Series) < n && b.encoded < partSize && b.observations < stepRows {
		i := len(c.Series)
		c.Series = append(c.Series, run{})
		if err := a.fetchSeries(ctx, b, i, min(partSize, (40<<20)/n)); err != nil {
			return err
		}
	}
	return nil
}

func (a *attempt) fetchSeries(ctx context.Context, b *batch, index, width int) error {
	c := &a.cp
	var buf bytes.Buffer
	flush := func() error {
		if buf.Len() == 0 {
			return nil
		}
		ref, err := a.stage(ctx, buf.Bytes())
		if err != nil {
			return err
		}
		c.Series[index].Blocks = append(c.Series[index].Blocks, ref)
		buf.Reset()
		return nil
	}
	bytesRead := 0
	err := a.Source.Series(ctx, a.current.Actor(), a.spec.Selection, c.Position, index, func(ts int64,
		row []string,
	) error {
		cells, err := encodeCells(a.Format, row)
		if err != nil {
			return err
		}
		bytesRead += len(cells)
		if bytesRead > maxSequence {
			return limit("sequence_bytes", maxSequence)
		}
		if buf.Len()+len(cells)+16 > width {
			if err := flush(); err != nil {
				return err
			}
		}
		var key [16]byte
		if _, err := binary.Encode(key[:], binary.BigEndian, [2]int64{ts, int64(len(cells))}); err != nil {
			return err
		}
		buf.Write(key[:])
		buf.Write(cells)
		c.PendingBytes += len(cells)
		c.PendingRows++
		b.encoded += len(cells)
		b.observations++
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
}

type head struct {
	data, cells []byte
	ts          int64
}

func (a *attempt) front(ctx context.Context, r *run, h *head) error {
	if len(r.Blocks) == 0 || h.cells != nil {
		return nil
	}
	if h.data == nil {
		data, err := a.load(ctx, r.Blocks[0])
		if err != nil {
			return err
		}
		h.data = data
	}
	if r.Offset < 0 || len(h.data)-r.Offset < 16 {
		return ErrCheckpoint
	}
	body := h.data[r.Offset:]
	var key [2]int64
	if _, err := binary.Decode(body[:16], binary.BigEndian, &key); err != nil {
		return ErrCheckpoint
	}
	h.ts = key[0]
	n := int(key[1])
	if n <= 0 || n > maxRow || n > len(body)-16 {
		return ErrCheckpoint
	}
	h.cells = body[16 : 16+n]
	return nil
}

func (a *attempt) merge(ctx context.Context, b *batch) error {
	c := &a.cp
	heads := make([]head, len(c.Series))
	for !b.full() {
		k := -1
		for i := range heads {
			if err := a.front(ctx, &c.Series[i], &heads[i]); err != nil {
				return err
			}
			if heads[i].cells != nil && (k < 0 || heads[i].ts < heads[k].ts) {
				k = i
			}
		}
		if k < 0 {
			c.Series = nil
			c.Position = Position{Device: c.Device + 1}
			break
		}
		h, r := &heads[k], &c.Series[k]
		if err := appendRow(&b.Buffer, a.Format, c.Rows+b.rows+2, h.cells); err != nil {
			return err
		}
		b.rows++
		c.PendingRows--
		c.PendingBytes -= len(h.cells)
		c.After.TS = time.UnixMilli(h.ts).UTC()
		r.Offset += 16 + len(h.cells)
		h.cells = nil
		if r.Offset == len(h.data) {
			c.Retired = append(c.Retired, r.Blocks[0].ID)
			h.data = nil
			r.Blocks = r.Blocks[1:]
			r.Offset = 0
		}
	}
	return nil
}

func (a *attempt) fill(ctx context.Context, b *batch, page bool) error {
	c, s := &a.cp, a.spec.Selection
	for !b.full() && c.Device < len(s.Devices) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if page {
			err := a.page(ctx, b)
			if errors.Is(err, errFull) {
				break
			}
			if err != nil {
				return err
			}
			continue
		}
		if err := a.fetchRuns(ctx, b); err != nil {
			return err
		}
		if len(c.Series) < s.seriesCount() {
			break
		}
		if err := a.merge(ctx, b); err != nil {
			return err
		}
		if b.enough(c) {
			break
		}
	}
	return nil
}

func (b *batch) enough(c *checkpoint) bool {
	return b.observations >= stepRows || b.encoded >= partSize || len(c.Retired) >= 64
}
