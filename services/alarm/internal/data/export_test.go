package data

import (
	"context"
	"crypto/sha256"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

func TestExportOwnership(t *testing.T) {
	e := &Exports{}
	task := &lro.Task{TenantID: idgen.New(), ID: idgen.New(), CreatedBy: "user:" + idgen.NewString(), Kind: "export"}
	tenant, id := task.TenantID.String(), task.ID.String()
	ctx := db.WithTenant(t.Context(), tenant)
	key, err := exportKey(task.TenantID, id)
	require.NoError(t, err)
	preparedItem := &prepared{key: key}
	require.ErrorIs(t, e.Apply(ctx, nil, task, nil, nil), lro.ErrInvalidTask)
	require.ErrorIs(t, e.Apply(ctx, nil, task, (*prepared)(nil), nil), lro.ErrInvalidTask)
	require.ErrorIs(t, e.Apply(t.Context(), nil, task, preparedItem, nil), lro.ErrInvalidTask)
	other := *task
	other.ID = idgen.New()
	require.ErrorIs(t, e.Apply(ctx, nil, &other, preparedItem, nil), lro.ErrInvalidTask)
	require.ErrorIs(t, e.OnTerminal(t.Context(), nil, task, lro.StateSucceeded), biz.ErrDenied)
	require.ErrorIs(t, e.OnDeleteExpired(t.Context(), nil, task.TenantID, nil), biz.ErrDenied)
	require.NoError(t, e.OnDeleteExpired(ctx, nil, task.TenantID, []lro.ExpiredTask{{Kind: "another"}}))
	spec := biz.ExportSpec{Kind: biz.Records, MaxRows: 100000}
	v := biz.Task{Creator: task.CreatedBy, ID: id, TenantID: tenant, Spec: spec}
	require.True(t, validOwner(v, task))
	require.False(t, validOwner(v, &other))
	_, _, err = e.CreateTask(t.Context(), v)
	require.ErrorIs(t, err, biz.ErrDenied)
	_, _, err = e.CancelTask(ctx, "bad", v.Creator)
	require.ErrorIs(t, err, biz.ErrTaskNotFound)
	v.Spec.Query.Filter = strings.Repeat("f", 64<<10)
	_, _, err = e.CreateTask(ctx, v)
	require.ErrorIs(t, err, biz.ErrExportLimit)
}

func TestExportRef(t *testing.T) {
	task := biz.Task{ID: idgen.NewString(), Spec: biz.ExportSpec{Kind: biz.Stats, MaxRows: 250}}
	sum, err := biz.Digest(task.Spec)
	require.NoError(t, err)
	params, err := encode(specRef{TaskID: task.ID, Digest: sum})
	require.NoError(t, err)
	require.NoError(t, checkSpec(task, params, sum))
	require.Error(t, checkSpec(task, []byte("bad"), sum))
	require.ErrorIs(t, checkSpec(task, params, sum[:5]), biz.ErrFile)
	task.Spec.MaxRows++
	require.ErrorIs(t, checkSpec(task, params, sum), biz.ErrFile)
	task.Spec.MaxRows--
	task.ID = idgen.NewString()
	require.ErrorIs(t, checkSpec(task, params, sum), biz.ErrFile)
}

type exportFailure struct {
	ExportBucket
	stage string
}

func (s exportFailure) Head(context.Context, oss.Key) (oss.ObjectInfo, error) {
	if s.stage == "head" {
		return oss.ObjectInfo{}, io.EOF
	}
	return oss.ObjectInfo{Size: 5, ContentType: csvType}, nil
}

func (s exportFailure) CompleteMultipartUpload(context.Context, oss.Key, string, []oss.Part) error {
	if s.stage == "missing" {
		return oss.ErrNotFound
	}
	return nil
}

func (s exportFailure) Digest(context.Context, oss.Key, int64) ([sha256.Size]byte, error) {
	if s.stage == "digest" {
		return [sha256.Size]byte{}, io.ErrUnexpectedEOF
	}
	if s.stage == "missing" {
		return [sha256.Size]byte{}, oss.ErrNotFound
	}
	return sha256.Sum256([]byte("alarm")), nil
}

func (s exportFailure) PresignGet(context.Context, oss.Key, time.Duration) (oss.PresignedRequest, error) {
	if s.stage == "invalid" {
		return oss.PresignedRequest{}, nil
	}
	return oss.PresignedRequest{}, io.EOF
}

func TestExportCompletion(t *testing.T) {
	ctx := t.Context()
	c := clock.NewFake(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	e := &Exports{Repo: &Repository{Clock: c}}
	tenant, id := idgen.New(), idgen.NewString()
	key, err := exportKey(tenant, id)
	require.NoError(t, err)
	p := &prepared{key: key}
	require.ErrorIs(t, e.complete(ctx, p), biz.ErrFile)
	p.Parts = []oss.Part{{Number: 1, ETag: "1"}}
	p.Hash = []byte("invalid")
	require.ErrorIs(t, e.complete(ctx, p), biz.ErrFile)
	h, err := restoreHash(nil)
	require.NoError(t, err)
	_, err = h.Write([]byte("alarm"))
	require.NoError(t, err)
	p.Hash, err = h.MarshalBinary()
	require.NoError(t, err)
	p.Rows, p.Size, p.Expires = 1, 5, c.Now().Add(7*24*time.Hour)
	for stage, want := range map[string]error{"head": io.EOF, "digest": io.ErrUnexpectedEOF, "missing": oss.ErrNotFound} {
		e.Bucket = exportFailure{stage: stage}
		require.ErrorIs(t, e.complete(ctx, p), want)
		require.Nil(t, p.file)
	}
	e.Bucket = exportFailure{}
	require.NoError(t, e.complete(ctx, p))
	require.Equal(t, int32(1), p.file.RowCount)
	v := biz.Task{ID: id, TenantID: tenant.String(), Result: p.file, State: "succeeded"}
	permit := func(context.Context) error { return nil }
	_, err = e.Sign(ctx, v, time.Minute, permit)
	require.ErrorIs(t, err, io.EOF)
	e.Bucket = exportFailure{stage: "invalid"}
	_, err = e.Sign(ctx, v, time.Minute, permit)
	require.ErrorIs(t, err, biz.ErrFile)
	v.ID = "malformed"
	_, err = e.Sign(ctx, v, time.Minute, permit)
	require.ErrorIs(t, err, biz.ErrFile)
	v.State = "canceled"
	_, err = e.Sign(ctx, v, time.Minute, permit)
	require.ErrorIs(t, err, biz.ErrFile)
}

func TestInvalidCheckpoint(t *testing.T) {
	ctx := t.Context()
	e := &Exports{}
	task := &lro.Task{TenantID: idgen.New(), ID: idgen.New(), Checkpoint: []byte("bad")}
	_, err := e.Prepare(ctx, task)
	require.Error(t, err)
	require.Error(t, e.AfterTerminal(ctx, task, lro.StateCanceled))
	task.Checkpoint = []byte("{}")
	require.NoError(t, e.AfterTerminal(ctx, task, lro.StateCanceled))
	for _, p := range []progress{{Pending: -1}, {Pending: 1}, {Pending: targetSize + (64 << 10) + 1, NextRow: 2}} {
		_, err = readFrozen(nil, task, &prepared{progress: p})
		require.ErrorIs(t, err, biz.ErrFile)
	}
}
