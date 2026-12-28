package audit_test

import (
	"context"
	"database/sql/driver"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestRoundRequiresIndependentAppTransaction(t *testing.T) {
	f := newScan(t, 0)
	ctx := t.Context()
	calls := 0
	scan := func(context.Context) (int64, error) { calls++; return 1, nil }
	cause := errors.New("outbox unavailable")
	f.driver.On("INSERT INTO mq_outbox").Fail(cause).Times(1)
	require.ErrorIs(t, f.Run(ctx, scan), cause)
	require.True(t, f.driver.Txs()[0].RolledBack)
	require.NoError(t, f.Flush(ctx))
	require.Error(t, f.Run(db.AsPlatform(ctx), scan))
	err := f.opts.App.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(ctx context.Context) error {
		return f.Run(ctx, scan)
	})
	require.Error(t, err)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, f.Run(canceled, scan), context.Canceled)
	require.Zero(t, calls)
	require.NoError(t, f.Run(ctx, scan))
	require.Equal(t, 1, calls)
}

func TestRoundRejectsInvalidSetup(t *testing.T) {
	f := newScan(t, 0)
	for _, invalid := range []func(*audit.RoundOptions){
		func(o *audit.RoundOptions) { o.Recorder = nil },
		func(o *audit.RoundOptions) { o.App = nil },
		func(o *audit.RoundOptions) { o.Scope = "arbitrary.scope" },
		func(o *audit.RoundOptions) { o.Period = -time.Second },
		func(o *audit.RoundOptions) { o.Instance = " " },
		func(o *audit.RoundOptions) { o.Instance = "worker\nforged" },
	} {
		o := f.opts
		invalid(&o)
		_, err := audit.NewRound(o)
		require.Error(t, err)
	}
	ctx := t.Context()
	require.Error(t, f.Run(ctx, nil))
	require.Error(t, f.RunStats(ctx, nil))
	require.Error(t, f.RunPages(ctx, nil))
	o := f.opts
	missing, err := audit.NewRecorder("rule", &fakeWriter{}, audit.WithClock(nil))
	require.NoError(t, err)
	o.Recorder = missing
	_, err = audit.NewRound(o)
	require.Error(t, err)
	o = f.opts
	o.IDs = idgen.NewSequence()
	r, err := audit.NewRound(o)
	require.NoError(t, err)
	require.Error(t, r.Run(ctx, func(context.Context) (int64, error) { return 1, nil }))
	require.Empty(t, f.driver.Calls())
}

func TestRoundEndRetryFreezesEvent(t *testing.T) {
	f := newScan(t, 15*time.Second)
	ctx := t.Context()
	reads := 0
	scan := func(context.Context) (int64, error) { reads++; return int64(reads), nil }
	require.NoError(t, f.Run(ctx, scan))
	f.clk.Advance(15 * time.Second)
	errWrite := errors.New("cannot save summary")
	f.driver.On("INSERT INTO mq_outbox").Fail(errWrite).Times(2)
	require.ErrorIs(t, f.Run(ctx, scan), errWrite)
	f.clk.Advance(time.Minute)
	require.ErrorIs(t, f.Flush(ctx), errWrite)
	require.Equal(t, 1, reads)
	require.NoError(t, f.Run(ctx, scan))
	require.Equal(t, 2, reads)
	require.NoError(t, f.Close(ctx))
	records := f.events(t)
	require.Len(t, records, 6)
	require.True(t, proto.Equal(records[1], records[2]))
	require.True(t, proto.Equal(records[1], records[3]))
	require.Equal(t, records[0].GetResourceName(), records[3].GetResourceName())
	require.Equal(t, 1.0, records[3].GetNewValue().AsMap()["rows"])
	require.Equal(t, records[4].GetResourceName(), records[5].GetResourceName())
	require.Equal(t, 2.0, records[5].GetNewValue().AsMap()["rows"])
}

func TestRoundAmbiguousCommit(t *testing.T) {
	for _, tc := range []struct {
		name           string
		start, present bool
		inserts        int
	}{
		{"开始事务已落盘", true, true, 2},
		{"开始事务回滚", true, false, 1},
		{"结束事务已落盘", false, true, 2},
		{"结束事务回滚", false, false, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f := newScan(t, 0)
			lost := errors.New("commit response lost")
			if tc.start {
				f.driver.FailCommit(lost)
			} else {
				f.driver.FailCommit(nil, lost)
			}
			ran := false
			err := f.Run(ctx, func(context.Context) (int64, error) { ran = true; return 8, nil })
			require.Error(t, err)
			require.Equal(t, !tc.start, ran)
			before := f.events(t)
			pending := before[len(before)-1]
			if tc.present {
				b, e := proto.Marshal(pending)
				require.NoError(t, e)
				f.driver.On("SELECT payload FROM mq_outbox").Return([]string{"payload"}, []driver.Value{b})
			}
			require.NoError(t, f.Close(ctx))
			after := f.events(t)
			require.Len(t, after, tc.inserts)
			if tc.start && tc.present {
				require.Equal(t, "FAILED", after[1].GetNewValue().AsMap()["state"])
				require.Equal(t, 0.0, after[1].GetNewValue().AsMap()["pages"])
			}
			if !tc.start && !tc.present {
				require.True(t, proto.Equal(pending, after[2]))
			}
		})
	}
}

func TestRoundRejectsContradictoryReceipt(t *testing.T) {
	f := newScan(t, 0)
	ctx := t.Context()
	f.driver.FailCommit(nil, errors.New("commit response lost"))
	ran := 0
	read := func(context.Context) (int64, error) { ran++; return 7, nil }
	require.Error(t, f.Run(ctx, read))
	records := f.events(t)
	wrong, err := proto.Marshal(records[0])
	require.NoError(t, err)
	ok, err := proto.Marshal(records[1])
	require.NoError(t, err)
	const find = "SELECT payload FROM mq_outbox"
	f.driver.On(find).Fail(errors.New("query unavailable")).Times(1)
	f.driver.On(find).Return([]string{"payload"}, []driver.Value{[]byte{0xff}}).Times(1)
	f.driver.On(find).Return([]string{"payload"}, []driver.Value{wrong}).Times(1)
	f.driver.On(find).Return([]string{"payload"}, []driver.Value{ok})
	for range 3 {
		require.Error(t, f.Run(ctx, read))
	}
	require.Equal(t, 1, ran)
	require.NoError(t, f.Close(ctx))
	require.Len(t, f.events(t), 2)
}

func TestRoundCloseBlocksReadersAndCanRetry(t *testing.T) {
	f := newScan(t, 15*time.Second)
	ctx := t.Context()
	entered, release := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	var runErr error
	wg.Go(func() {
		runErr = f.Run(ctx, func(context.Context) (int64, error) {
			close(entered)
			<-release
			return 3, nil
		})
	})
	<-entered
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	err := f.Close(canceled)
	close(release)
	wg.Wait()
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, runErr)
	f.driver.On("INSERT INTO mq_outbox").Fail(errors.New("temporarily unavailable")).Times(1)
	require.Error(t, f.Close(ctx))
	require.Error(t, f.Run(ctx, func(context.Context) (int64, error) { return 1, nil }))
	require.NoError(t, f.Close(ctx))
	entries := f.events(t)
	require.Len(t, entries, 3)
	require.True(t, proto.Equal(entries[1], entries[2]))
	require.Equal(t, 3.0, entries[2].GetNewValue().AsMap()["rows"])
}

func TestRoundPanicCannotProduceSuccess(t *testing.T) {
	f := newScan(t, 0)
	ctx := t.Context()
	require.Panics(t, func() {
		require.NoError(t, f.Run(ctx, func(context.Context) (int64, error) {
			panic("secret")
		}))
	})
	require.NoError(t, f.Close(ctx))
	records := f.events(t)
	require.Len(t, records, 2)
	require.Equal(t, "FAILED", records[1].GetNewValue().AsMap()["state"])
	require.NotContains(t, records[1].String(), "secret")
}

func TestRoundCanceledWaiterLeavesNoPage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newScan(t, 15*time.Second)
		ctx := t.Context()
		entered, proceed := make(chan struct{}), make(chan struct{})
		first := make(chan error, 1)
		go func() {
			first <- f.Run(ctx, func(context.Context) (int64, error) {
				close(entered)
				<-proceed
				return 5, nil
			})
		}()
		<-entered
		waiter, cancel := context.WithCancel(ctx)
		defer cancel()
		second := make(chan error, 1)
		go func() {
			second <- f.Run(waiter, func(context.Context) (int64, error) {
				return 7, nil
			})
		}()
		synctest.Wait()
		cancel()
		err := <-second
		close(proceed)
		require.NoError(t, <-first)
		require.ErrorIs(t, err, context.Canceled)
		require.NoError(t, f.Close(ctx))
		entries := f.events(t)
		require.Len(t, entries, 2)
		count := entries[1].GetNewValue().AsMap()
		require.Equal(t, "SUCCEEDED", count["state"])
		require.Equal(t, 1.0, count["pages"])
		require.Equal(t, 5.0, count["rows"])
	})
}

func TestRoundUncertainStartBlocksFurtherReads(t *testing.T) {
	f := newScan(t, 0)
	f.driver.FailCommit(errors.New("unknown"))
	ctx := t.Context()
	calls := 0
	read := func(context.Context) (int64, error) {
		calls++
		return 2, nil
	}
	require.Error(t, f.Run(ctx, read))
	f.driver.On("SELECT payload FROM mq_outbox").Fail(errors.New("unknown")).Times(1)
	require.Error(t, f.Run(ctx, read))
	require.Zero(t, calls)
	require.NoError(t, f.Run(ctx, read))
	require.Equal(t, 1, calls)
}
