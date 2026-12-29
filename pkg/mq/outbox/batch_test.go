package outbox

import (
	"context"
	"errors"
	"iter"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

func TestWriterAddBatch(t *testing.T) {
	t.Parallel()
	fake := dbtest.New()
	tx := fakeGorm(t, fake)
	first, second := idgen.New(), idgen.New()
	w := NewWriter(WriterOptions{Service: "device", Clock: clock.NewFake(now), IDs: idgen.NewSequence(first)})
	fake.On("INSERT INTO mq_outbox").Affect(2)
	ev := deletedEvent()
	ev.Payload, ev.Data = nil, []byte{1}
	err := w.AddBatch(t.Context(), tx, func(yield func(context.Context, mq.Event) bool) {
		if !yield(t.Context(), ev) {
			return
		}
		platform := ev
		platform.Tenant, platform.ID, platform.Data[0] = uuid.Nil, second, 2
		yield(t.Context(), platform)
	})
	require.NoError(t, err)
	require.Equal(t, uuid.Nil, ev.ID)
	require.Len(t, fake.Calls(), 1)
	args := fake.Calls()[0].Args
	require.Len(t, args, 7)
	require.Equal(t, db.Array([]uuid.UUID{first, second}), args[0])
	require.Equal(t, db.Array([]*uuid.UUID{&tenant, nil}), args[1])
	require.Equal(t, db.Array([][]byte{{1}, {2}}), args[5])
}

func TestWriterAddBatchFailures(t *testing.T) {
	t.Parallel()
	fake := dbtest.New()
	tx := fakeGorm(t, fake)
	w := NewWriter(WriterOptions{Service: "device"})
	repeat := func(n int, event mq.Event) iter.Seq2[context.Context, mq.Event] {
		return func(yield func(context.Context, mq.Event) bool) {
			for range n {
				if !yield(t.Context(), event) {
					return
				}
			}
		}
	}
	ev := deletedEvent()
	ev.ID = idgen.New()
	require.NoError(t, w.AddBatch(t.Context(), tx, repeat(0, ev)))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, w.AddBatch(ctx, tx, repeat(1, ev)), context.Canceled)
	require.ErrorContains(t, w.AddBatch(t.Context(), tx, repeat(1001, ev)), "1000")
	large := ev
	large.Data, large.Payload = make([]byte, 8<<20), nil
	require.ErrorContains(t, w.AddBatch(t.Context(), tx, repeat(1, large)), "8 MiB")
	err := w.AddBatch(t.Context(), tx, func(yield func(context.Context, mq.Event) bool) {
		if yield(t.Context(), ev) {
			yield(t.Context(), mq.Event{})
		}
	})
	require.ErrorIs(t, err, mq.ErrInvalidEvent)
	require.Empty(t, fake.Calls())
	fail := errors.New("写入失败")
	fake.On("INSERT INTO mq_outbox").Fail(fail).Times(1)
	require.ErrorIs(t, w.AddBatch(t.Context(), tx, repeat(1, ev)), fail)
	require.ErrorContains(t, w.AddBatch(t.Context(), tx, repeat(1, ev)), "0/1")
}

func TestWriterAddBatchChunks(t *testing.T) {
	t.Parallel()
	fake := dbtest.New()
	tx := fakeGorm(t, fake)
	w := NewWriter(WriterOptions{Service: "device"})
	ev := deletedEvent()
	ev.Data, ev.Payload = make([]byte, 4<<20), nil
	pair := func(yield func(context.Context, mq.Event) bool) {
		if yield(t.Context(), ev) {
			yield(t.Context(), ev)
		}
	}
	fail := errors.New("首批失败")
	fake.On("INSERT INTO mq_outbox").Fail(fail).Times(1)
	fake.On("INSERT INTO mq_outbox").Affect(1)
	require.ErrorIs(t, w.AddBatch(t.Context(), tx, pair), fail)
	require.Len(t, fake.Calls(), 1)
	require.NoError(t, w.AddBatch(t.Context(), tx, pair))
	require.Len(t, fake.Calls(), 3)
}
