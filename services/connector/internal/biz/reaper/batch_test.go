package reaper

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func TestDrainPartialResults(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture()
		expiry := f.clk.Now().Add(-time.Minute)
		const corrupt = "TestKey1.dev5"
		f.reg.pages["a"] = [][]string{nil, {first, second, third, fourth, corrupt, "malformed"}, {second}}
		f.reg.remaining = 3
		f.own("a", first, 99)
		f.own("a", second, 100)
		f.own("b", third, 101)
		f.reg.entries[corrupt] = biz.Lookup{Err: errors.New("会话损坏")}
		for _, id := range []string{first, second} {
			f.pub.futures[id] = make(chan error, 1)
		}
		done := make(chan error, 1)
		var left int64
		go func() {
			var err error
			left, err = f.drain(t.Context(), biz.Lease{Node: "a", Expires: expiry}, new(allowance))
			done <- err
		}()
		synctest.Wait()
		require.Len(t, f.pub.sent, 2, "整批发出才开始等待")
		require.Equal(t, []time.Time{expiry, expiry}, f.pub.expired)
		require.Equal(t, first+"#99", f.pub.sent[0].ConnectionID())
		require.Empty(t, f.pub.sent[0].RemoteAddr)
		require.Empty(t, f.reg.unindexed)
		f.pub.futures[first] <- nil
		synctest.Wait()
		require.Empty(t, f.reg.released, "本批结果尚未齐全")
		f.pub.futures[second] <- errors.New("发布失败")
		require.NoError(t, <-done)
		require.Equal(t, int64(3), left)
		require.ElementsMatch(t, []string{"a/" + third, "a/" + fourth}, f.reg.unindexed)
		require.Len(t, f.reg.released, 1)
		require.Equal(t, f.pub.sent[0], f.reg.released[0])
		require.Len(t, f.pub.sent, 2, "本轮重复成员不能重试")
		require.Contains(t, f.reg.entries, second)
		require.Contains(t, f.reg.entries, corrupt)
		require.Contains(t, f.log.String(), `"level":"ERROR"`)
		require.Contains(t, f.log.String(), "会话条目损坏")
		require.Contains(t, f.log.String(), "节点会话索引成员损坏")
		require.Equal(t, 1.0, testutil.ToFloat64(f.deps.Metrics.Reaped))
	})
}

func TestDrainErrorsPreserveEntries(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"renewed", "tombstone", "scan", "lookup", "short", "unindex", "release", "finish"} {
		t.Run(op, func(t *testing.T) {
			t.Parallel()
			f := newFixture()
			f.reg.failure = op
			f.reg.pages["a"] = [][]string{{first}}
			f.reg.remaining = 1
			if op != "unindex" {
				f.own("a", first, 100)
			}
			lease := biz.Lease{Node: "a", Expires: f.clk.Now().Add(-time.Second)}
			current := &round{order: []string{"a"}, eligible: map[string]biz.Lease{"a": lease}}
			w := new(watch)
			w.current.Store(current)
			f.process(t.Context(), w, current, new(allowance))
			require.Equal(t, []string{"a"}, f.reg.tombstones)
			if op == "renewed" {
				require.Empty(t, f.reg.scanned)
				return
			}
			require.Contains(t, f.log.String(), "reaper_")
			if op != "finish" {
				require.Empty(t, f.reg.released)
				require.Empty(t, f.reg.unindexed)
			}
			if op != "finish" {
				require.Empty(t, f.reg.finished)
			}
		})
	}
}

func TestInvalidAcknowledgements(t *testing.T) {
	t.Parallel()
	f := newFixture()
	f.pub.futures[first] = nil
	f.pub.futures[second] = make(chan error)
	close(f.pub.futures[second])
	f.reg.pages["a"] = [][]string{{first, second}, {"bad"}}
	f.own("a", first, 99)
	f.own("a", second, 100)
	_, err := f.drain(t.Context(), biz.Lease{Node: "a"}, new(allowance))
	require.NoError(t, err)
	require.Empty(t, f.reg.released)
	require.Contains(t, f.log.String(), "reaper_publish")
}

func TestRateLimitSharedAcrossNodes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture()
		f.cfg.Rate = 2
		f.cfg.Inflight = 1
		f.reg.pages["a"] = [][]string{{first, second}}
		f.reg.pages["b"] = [][]string{{third, fourth}}
		f.own("a", first, 99)
		f.own("a", second, 100)
		f.own("b", third, 101)
		f.own("b", fourth, 102)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			var budget allowance
			for _, node := range []string{"a", "b"} {
				if _, err := f.drain(ctx, biz.Lease{Node: node}, &budget); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
		synctest.Wait()
		require.Len(t, f.pub.sent, 1)
		f.clk.Advance(499 * time.Millisecond)
		synctest.Wait()
		require.Len(t, f.pub.sent, 1)
		require.Zero(t, len(f.reg.finished))
		f.clk.Advance(time.Millisecond)
		synctest.Wait()
		require.Len(t, f.pub.sent, 2)
		require.Equal(t, []string{"a"}, f.reg.finished)
		f.clk.Advance(500 * time.Millisecond)
		synctest.Wait()
		require.Len(t, f.pub.sent, 3)
		require.Equal(t, "b", f.pub.sent[2].Node)
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.Zero(t, f.clk.Waiters())
		require.Contains(t, f.reg.entries, fourth)
	})
}

func TestRateWindowsDoNotDrift(t *testing.T) {
	t.Parallel()
	f := newFixture()
	f.cfg.Rate = 10
	var b allowance
	start := f.clk.Now()
	n, err := f.reserve(t.Context(), &b, 99)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	f.clk.Advance(time.Second + 10*time.Millisecond)
	n, err = f.reserve(t.Context(), &b, 2)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Equal(t, start.Add(time.Second), b.start)
	f.clk.Advance(3 * time.Second)
	n, err = f.reserve(t.Context(), &b, 99)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Equal(t, f.clk.Now(), b.start)
}
