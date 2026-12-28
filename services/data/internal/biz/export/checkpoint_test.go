package export

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

func TestMultipartBoundary(t *testing.T) {
	ctx, f := newTestExport(t, CSV)
	w := f.start(ctx, t)
	require.False(t, f.advance(ctx, t, &w))
	a := attempt{Service: f.api, Work: w, spec: f.spec}
	require.NoError(t, json.Unmarshal(w.Checkpoint, &a.cp))
	// 第一片需跨越暂存边界，末片只有三个字节。上传应答丢失后重做第一个片号。
	for _, data := range [][]byte{bytes.Repeat([]byte("a"), partSize-2), []byte("bcdef")} {
		ref, err := a.stage(ctx, data)
		require.NoError(t, err)
		a.cp.Staged = append(a.cp.Staged, ref)
	}
	a.cp.ReadStart, a.cp.ReadEnd = f.clock.Now(), f.clock.Now()
	a.cp.Device, a.cp.Rows, a.cp.RawBytes, a.cp.Phase = 1, 1, partSize+3, packing
	out, err := a.marshal()
	require.NoError(t, err)
	w.Checkpoint = out.Checkpoint
	require.False(t, f.advance(ctx, t, &w))
	prior := w
	require.False(t, f.advance(ctx, t, &w))
	require.Len(t, f.parts[1], partSize)
	require.Equal(t, "bc", string(f.parts[1][partSize-2:]))
	require.False(t, f.advance(ctx, t, &prior))
	require.Equal(t, w.Checkpoint, prior.Checkpoint)
	require.False(t, f.advance(ctx, t, &w))
	require.Equal(t, []byte("def"), f.parts[2])
	require.Equal(t, 99, w.Progress)
	require.True(t, f.advance(ctx, t, &w))
	require.Len(t, f.result, partSize+3)
	require.Equal(t, "bcdef", string(f.result[partSize-2:]))
	require.NoError(t, f.api.Cleanup(ctx, w.File, w.Checkpoint, true))
	require.Empty(t, f.objects)
}

func TestCheckpointRejectsInconsistentState(t *testing.T) {
	ctx, f := newTestExport(t, CSV)
	w := f.start(ctx, t)
	for range 4 {
		require.False(t, f.advance(ctx, t, &w))
	}
	for name, modify := range map[string]func(*checkpoint){
		"unknown_phase":    func(c *checkpoint) { c.Phase = "other" },
		"phase_rewind":     func(c *checkpoint) { c.Phase = packing },
		"lost_device":      func(c *checkpoint) { c.Device-- },
		"invalid_version":  func(c *checkpoint) { c.Version++ },
		"duplicate":        func(c *checkpoint) { c.Retired = []uuid.UUID{c.Staged[0].ID} },
		"too_many_refs":    func(c *checkpoint) { c.Retired = make([]uuid.UUID, maxRefs) },
		"lost_part":        func(c *checkpoint) { c.Parts = nil },
		"part_number":      func(c *checkpoint) { c.Parts[0].Number++ },
		"wrong_total":      func(c *checkpoint) { c.Size++ },
		"wrong_digest":     func(c *checkpoint) { c.Parts[0].Digest = [32]byte{} },
		"empty_tag":        func(c *checkpoint) { c.Parts[0].ETag = "" },
		"raw_length":       func(c *checkpoint) { c.RawBytes++ },
		"raw_limit":        func(c *checkpoint) { c.RawBytes = math.MaxInt; c.PendingBytes = 1 },
		"row_limit":        func(c *checkpoint) { c.Rows = math.MaxInt; c.PendingRows = 1 },
		"file_limit":       func(c *checkpoint) { c.Size = math.MaxInt },
		"ambiguous_stream": func(c *checkpoint) { c.Compressed = []block{c.Staged[0]} },
		"invalid_ref":      func(c *checkpoint) { c.Staged[0].ID = uuid.Nil },
		"invalid_offset":   func(c *checkpoint) { c.Series = []run{{Offset: 1}} },
	} {
		t.Run(name, func(t *testing.T) {
			var c checkpoint
			require.NoError(t, json.Unmarshal(w.Checkpoint, &c))
			modify(&c)
			require.Error(t, c.verify(f.selection))
		})
	}
	_, err := f.api.Prepare(ctx, Work{
		File: w.File, Creator: w.Creator, Created: w.Created,
		Checkpoint: []byte("bad"),
	})
	require.ErrorIs(t, err, ErrCheckpoint)
	require.ErrorIs(t, f.api.Cleanup(ctx, w.File, []byte("bad"), false), ErrCheckpoint)
}

type issueStore struct {
	Objects
	head, sign error
	after      func()
}

func (s issueStore) Head(context.Context, File, int64) error { return s.head }
func (s issueStore) Sign(ctx context.Context, f File, ttl time.Duration) (Download, error) {
	if s.sign != nil {
		return Download{}, s.sign
	}
	d, err := s.Objects.Sign(ctx, f, ttl)
	s.after()
	return d, err
}

func TestDownloadOperationalFailure(t *testing.T) {
	ctx, f := newTestExport(t, CSV)
	w := f.start(ctx, t)
	for range 5 {
		f.advance(ctx, t, &w)
	}
	transient := errors.New("短时服务不可用")
	for _, tt := range []struct{ head, sign, want error }{
		{head: ErrCheckpoint, want: biz.ErrExportFileUnavailable},
		{head: transient, want: biz.ErrUnavailable},
		{sign: transient, want: biz.ErrUnavailable},
		{want: biz.ErrUnavailable},
	} {
		f.api.Files = issueStore{Objects: f, head: tt.head, sign: tt.sign, after: func() { f.expired = true }}
		got, err := f.api.Issue(ctx, w.Task, uuid.New())
		require.ErrorIs(t, err, tt.want)
		require.Empty(t, got.URL)
	}
}

func TestCorruptMergeHeader(t *testing.T) {
	ctx, f := newTestExport(t, CSV)
	w := f.start(ctx, t)
	a := attempt{Service: f.api, Work: w, spec: f.spec}
	for _, body := range [][]byte{[]byte("truncated"), make([]byte, 16), bytes.Repeat([]byte{255}, 19)} {
		id := idgen.New()
		f.objects[id] = body
		r := &run{Blocks: []block{{ID: id, Bytes: len(body), Digest: sha256.Sum256(body)}}}
		require.ErrorIs(t, a.front(ctx, r, &head{}), ErrCheckpoint)
	}
}
