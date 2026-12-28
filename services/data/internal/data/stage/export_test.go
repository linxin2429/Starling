package stage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/export"
)

type exportBucket struct {
	memoryBucket
	final       string
	size        int64
	completeErr error
}

func (b *exportBucket) Put(ctx context.Context, key oss.Key, body []byte, mime string) error {
	if err := b.memoryBucket.Put(ctx, key, body, mime); err != nil {
		return err
	}
	return b.completeErr
}

func (b *exportBucket) CreateMultipartUpload(_ context.Context, key oss.Key, _ string) (string, error) {
	b.final = key.String()
	return "upload", nil
}

func (b *exportBucket) UploadPart(_ context.Context, _ oss.Key, _ string, i int32, data []byte) (oss.Part, error) {
	b.size += int64(len(data))
	return oss.Part{Number: i, ETag: "part"}, nil
}

func (b *exportBucket) CompleteMultipartUpload(context.Context, oss.Key, string, []oss.Part) error {
	return b.completeErr
}

func (b *exportBucket) AbortMultipartUpload(context.Context, oss.Key, string) error {
	return b.completeErr
}

func (b *exportBucket) Head(_ context.Context, k oss.Key) (oss.ObjectInfo, error) {
	if k.String() != b.final {
		return oss.ObjectInfo{}, oss.ErrNotFound
	}
	return oss.ObjectInfo{Size: b.size}, nil
}

func (b *exportBucket) PresignGet(_ context.Context, k oss.Key, d time.Duration) (oss.PresignedRequest, error) {
	return oss.PresignedRequest{URL: k.String(), Expires: time.Unix(1000, 0).Add(d)}, nil
}

func TestExportsBoundToFinalKey(t *testing.T) {
	ctx := t.Context()
	bucket := &exportBucket{memoryBucket: memoryBucket{}}
	store := Exports{Bucket: bucket}
	f := export.File{Tenant: idgen.New(), Task: idgen.New(), Format: export.XLSX}
	require.NoError(t, store.Ready(ctx, f.Tenant))
	require.Empty(t, bucket.memoryBucket)
	require.ErrorIs(t, Exports{}.Ready(ctx, f.Tenant), biz.ErrUnavailable)
	id, err := store.Begin(ctx, f)
	require.NoError(t, err)
	expected := f.Tenant.String() + "/data/export/" + f.Task.String() + "/result.xlsx"
	require.Equal(t, expected, bucket.final)
	attempt := idgen.New()
	require.NoError(t, store.Put(ctx, f, attempt, []byte("data")))
	stage := f.Tenant.String() + "/data/export-stage/" + f.Task.String() + "/" + attempt.String()
	require.Contains(t, bucket.memoryBucket, stage)
	data, err := store.Get(ctx, f, attempt, 4)
	require.NoError(t, err)
	require.Equal(t, []byte("data"), data)
	other := f
	other.Tenant = idgen.New()
	_, err = store.Get(ctx, other, attempt, 4)
	require.ErrorIs(t, err, export.ErrCheckpoint)
	_, err = store.Upload(ctx, f, id, 0, data)
	require.ErrorIs(t, err, export.ErrCheckpoint)
	tag, err := store.Upload(ctx, f, id, 1, data)
	require.NoError(t, err)
	parts := []export.Part{{Number: 1, Bytes: 4, ETag: tag}}
	require.NoError(t, store.Complete(ctx, f, id, parts, 4))
	bucket.completeErr = oss.ErrNotFound
	require.NoError(t, store.Complete(ctx, f, id, parts, 4))
	require.ErrorIs(t, store.Complete(ctx, f, id, parts, 3), export.ErrCheckpoint)
	require.ErrorIs(t, store.Complete(ctx, other, id, parts, 4), export.ErrCheckpoint)
	require.NoError(t, store.Abort(ctx, f, id))
	require.NoError(t, store.Remove(ctx, f, attempt))
	require.NotContains(t, bucket.memoryBucket, stage)
	url, err := store.Sign(ctx, f, time.Minute)
	require.NoError(t, err)
	require.Equal(t, expected, url.URL)
	_, err = store.Sign(ctx, f, time.Hour)
	require.ErrorIs(t, err, biz.ErrExportFileUnavailable)
	bucket.completeErr = errors.New("存储离线")
	require.ErrorIs(t, store.Ready(ctx, f.Tenant), biz.ErrUnavailable)
	require.Empty(t, bucket.memoryBucket)
	require.ErrorIs(t, store.Complete(ctx, f, id, parts, 4), biz.ErrUnavailable)
	require.ErrorIs(t, store.Abort(ctx, f, id), biz.ErrUnavailable)
	require.ErrorIs(t, store.Remove(ctx, f, uuid.Nil), export.ErrCheckpoint)
	require.ErrorIs(t, store.Remove(ctx, f, uuid.New()), export.ErrCheckpoint)
}

func TestExportInvalidIdentity(t *testing.T) {
	ctx := t.Context()
	store := Exports{Bucket: &exportBucket{memoryBucket: memoryBucket{}}}
	for _, f := range []export.File{
		{Task: idgen.New(), Format: export.CSV},
		{Tenant: idgen.New(), Task: uuid.New(), Format: export.XLSX},
		{Tenant: idgen.New(), Task: idgen.New(), Format: "../../private"},
	} {
		_, err := store.Begin(ctx, f)
		require.ErrorIs(t, err, export.ErrCheckpoint)
		require.ErrorIs(t, store.Put(ctx, f, idgen.New(), nil), export.ErrCheckpoint)
		require.ErrorIs(t, store.Remove(ctx, f, idgen.New()), export.ErrCheckpoint)
		_, err = store.Get(ctx, f, idgen.New(), 100)
		require.ErrorIs(t, err, export.ErrCheckpoint)
		_, err = store.Upload(ctx, f, "upload", 1, nil)
		require.ErrorIs(t, err, export.ErrCheckpoint)
		require.ErrorIs(t, store.Complete(ctx, f, "upload", nil, 1), export.ErrCheckpoint)
		require.ErrorIs(t, store.Abort(ctx, f, "upload"), export.ErrCheckpoint)
		require.ErrorIs(t, store.Head(ctx, f, 2), export.ErrCheckpoint)
		_, err = store.Sign(ctx, f, time.Minute)
		require.ErrorIs(t, err, export.ErrCheckpoint)
	}
	_, err := Exports{}.Begin(ctx, export.File{})
	require.ErrorIs(t, err, biz.ErrUnavailable)
}
