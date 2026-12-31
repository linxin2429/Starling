package ingest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

const epochID = "019f0000-0000-7000-8000-000000000001"

func storeAt(t *testing.T, url string, replicas int, planBytes int64) *Store {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{url}
	c, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, c.Close(context.Background())) })
	epoch, err := idgen.Parse(epochID)
	require.NoError(t, err)
	// 单副本的原子批次先落盘再确认，默认的 5 秒时限在磁盘繁忙时不够（0353）。
	js, err := jetstream.New(c.JetStream().Conn(), jetstream.WithDefaultTimeout(2*time.Minute))
	require.NoError(t, err)
	planOpt := mq.StreamOptions{Replicas: replicas, MaxBytes: planBytes}
	err = mq.EnsureStreams(t.Context(), js,
		mq.ProcGuardStream(epoch, mq.StreamOptions{Replicas: replicas, MaxBytes: 1 << 20}),
		mq.ProcPlanStream(epoch, 0, planOpt), mq.ProcPlanStream(epoch, 1, planOpt),
		mq.IngestReceiptsStream(mq.StreamOptions{Replicas: replicas, MaxBytes: 1 << 20}))
	require.NoError(t, err)
	return NewStoreFromJS(js)
}

func newStore(t *testing.T) *Store {
	t.Helper()
	return storeAt(t, mqtest.RunServer(t), 1, 32<<20)
}

func initial(t *testing.T, s *Store, p int) Guard {
	t.Helper()
	g, err := s.InitGuard(t.Context(), Guard{Epoch: epochID, Partition: p, BlockSize: 4})
	require.NoError(t, err)
	require.Positive(t, g.GuardSeq)
	actual, err := s.ReadGuard(t.Context(), epochID, p)
	require.NoError(t, err)
	require.Equal(t, g, actual)
	return g
}

func TestGuardAndRetirement(t *testing.T) {
	checkRetirement(t, newStore(t))
}

func checkRetirement(t *testing.T, s *Store) {
	t.Helper()
	ctx := t.Context()
	_, err := s.ReadGuard(ctx, epochID, 0)
	require.ErrorIs(t, err, jetstream.ErrMsgNotFound)
	first := initial(t, s, 1)
	g := initial(t, s, 0)
	require.Greater(t, g.GuardSeq, first.GuardSeq)
	_, err = s.InitGuard(ctx, Guard{Epoch: epochID, Partition: 0, BlockSize: 4})
	require.Error(t, err)
	_, err = s.InitGuard(ctx, g)
	require.ErrorIs(t, err, ErrInvalid)
	_, ok, err := s.Lookup(ctx, g, 1, "ingress")
	require.NoError(t, err)
	require.False(t, ok)
	selected := make([]Plan, 0, 5)
	for i := range 5 {
		p, err := s.Select(ctx, g, int64(i+1), "ingress", []byte{byte(i), 42})
		require.NoError(t, err)
		selected = append(selected, p)
	}
	require.NoError(t, s.Verify(ctx, g, 0, selected))
	require.NoError(t, s.Verify(ctx, g, 0, selected))
	_, err = s.Purge(ctx, g, 1, 4)
	require.ErrorIs(t, err, ErrInvalid)
	through, err := s.AdvanceGuard(ctx, g, 4)
	require.NoError(t, err)
	require.Greater(t, through.GuardSeq, g.GuardSeq)
	_, err = s.AdvanceGuard(ctx, through, 3)
	require.ErrorIs(t, err, ErrInvalid)
	_, err = s.AdvanceGuard(ctx, g, 8)
	require.ErrorIs(t, err, ErrConflict)
	got, err := s.ReadGuard(ctx, g.Epoch, g.Partition)
	require.NoError(t, err)
	require.Equal(t, through, got)
	require.ErrorIs(t, s.Verify(ctx, g, 0, selected), ErrConflict)
	require.ErrorIs(t, s.Verify(ctx, through, 0, selected), ErrInvalid)
	n, err := s.Count(ctx, through, 1, 4)
	require.NoError(t, err)
	require.EqualValues(t, 4, n)
	n, err = s.Purge(ctx, through, 1, 4)
	require.NoError(t, err)
	require.EqualValues(t, 4, n)
	n, err = s.Purge(ctx, through, 1, 4)
	require.NoError(t, err)
	require.Zero(t, n)
	n, err = s.Count(ctx, through, 1, 4)
	require.NoError(t, err)
	require.Zero(t, n)
	_, _, err = s.Lookup(ctx, through, 1, "ingress")
	require.ErrorIs(t, err, ErrClosed)
	_, err = s.Select(ctx, through, 4, "decode", []byte("new"))
	require.ErrorIs(t, err, ErrClosed)
	// 清理后迟到的旧进程可能在物理上重新写入旧头，绝不允许该新内容被验证或发布。
	orphan, err := s.Select(ctx, g, 3, "ingress", []byte("different"))
	require.NoError(t, err)
	require.ErrorIs(t, s.Verify(ctx, g, 1, []Plan{orphan}), ErrConflict)
	n, err = s.Purge(ctx, through, 3, 3)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	open, ok, err := s.Lookup(ctx, through, 5, "ingress")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, selected[4].Data, open.Data)
	require.NoError(t, s.Verify(ctx, through, 63, []Plan{open}))
	usage, err := s.Usage(ctx, 0)
	require.NoError(t, err)
	require.Positive(t, usage.Bytes)
	require.Positive(t, usage.MaxBytes)
	require.True(t, usage.HasLeader)
}

func TestFirstCompletePlanWins(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	g := initial(t, s, 0)
	winner := checkContendedSelection(t, s, g)
	require.NoError(t, s.Verify(ctx, g, 4, []Plan{winner}))
	st, err := s.planStream(ctx, g)
	require.NoError(t, err)
	info, err := st.Info(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, info.State.Msgs)
	head, err := st.GetMsg(ctx, info.State.LastSeq)
	require.NoError(t, err)
	require.NotContains(t, head.Header, mq.HeaderMsgID)
	require.Equal(t, "PROC_PLAN_0", head.Header.Get(jetstream.ExpectedStreamHeader))
	require.Equal(t, "0", head.Header.Get(jetstream.ExpectedLastSubjSeqHeader))
	guard, err := s.guardStream(ctx, g.Epoch)
	require.NoError(t, err)
	verify, err := guard.GetLastMsgForSubject(ctx, "ingest.control.019f0000000070008000000000000001.0.verify.4")
	require.NoError(t, err)
	subject, err := GuardSubject(g.Epoch, 0)
	require.NoError(t, err)
	require.Equal(t, subject, verify.Header.Get(jetstream.ExpectedLastSubjSeqSubjHeader))
	require.NotContains(t, verify.Header, mq.HeaderMsgID)
	var batch eventv1.IngestVerification
	require.NoError(t, proto.Unmarshal(verify.Data, &batch))
	require.Equal(t, g.GuardSeq, batch.GetGuardSeq())
	require.Len(t, batch.GetDigest(), sha256.Size)
	require.EqualValues(t, 1, batch.GetItemCount())
}

// 每个写者只尝试一次。R3 在另一个候选尚未提交时可能先返回 10164，
// 此时不能假设存在已选头。全部写入结束后，从新读的边界重新开始。
func checkContendedSelection(t *testing.T, s *Store, g Guard) Plan {
	t.Helper()
	ctx := t.Context()
	const n = 32
	var wg sync.WaitGroup
	start := make(chan struct{})
	var plans [n]Plan
	var errs [n]error
	for i := range n {
		wg.Go(func() {
			<-start
			plans[i], errs[i] = s.Select(ctx, g, 10, "ingress", []byte(fmt.Sprintf("candidate-%d", i)))
		})
	}
	close(start)
	wg.Wait()
	winner, ok, err := s.Lookup(ctx, g, 10, "ingress")
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEmpty(t, winner.Data)
	confirmed := 0
	for i := range n {
		if errors.Is(errs[i], ErrConflict) {
			require.Zero(t, plans[i])
			continue
		}
		require.NoError(t, errs[i])
		require.Equal(t, winner, plans[i])
		confirmed++
	}
	require.Positive(t, confirmed)
	fresh, err := s.ReadGuard(ctx, g.Epoch, g.Partition)
	require.NoError(t, err)
	require.Equal(t, g, fresh)
	for slot := range n {
		wg.Go(func() { errs[slot] = s.Verify(ctx, fresh, slot, []Plan{winner}) })
	}
	wg.Wait()
	verified := 0
	for _, err := range &errs {
		if err != nil {
			require.ErrorIs(t, err, ErrConflict)
			continue
		}
		verified++
	}
	require.Positive(t, verified)
	t.Logf("并发候选取得完整结果 %d/%d，校验获明确确认 %d/%d，其余为条件冲突", confirmed, n, verified, n)
	return winner
}

func TestPlanBoundariesAndBudget(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	g := initial(t, s, 0)
	for i, size := range []int{1, partSize, partSize + 1, partSize * 2, partSize*2 + 9} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			src := bytes.Repeat([]byte{byte(i + 1)}, size)
			seq := int64(i + 1)
			p, err := s.Select(ctx, g, seq, "decode", src, func(int) error { t.Fatal("明确的首发确认不应回读"); return nil })
			require.NoError(t, err)
			require.Equal(t, src, p.Data)
			require.Equal(t, sha256.Sum256(src), p.Digest)
			stop := errors.New("不足")
			_, _, err = s.Lookup(ctx, g, seq, "decode", func(int) error { return stop })
			require.ErrorIs(t, err, stop)
			calls := 0
			reserve := func(n int) error { require.Equal(t, size, n); calls++; return nil }
			again, ok, err := s.Lookup(ctx, g, seq, "decode", reserve)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, p, again)
			// 失败的候选也可以是另一套大项。绝不把自己的片混入已提交的候选。
			next, err := s.Select(ctx, g, seq, "decode", bytes.Repeat([]byte{99}, size+1), reserve)
			require.NoError(t, err)
			require.Equal(t, p, next)
			require.Equal(t, 2, calls)
			require.NoError(t, s.Verify(ctx, g, 5, []Plan{next}))
			other, err := s.Select(ctx, g, seq, "reply", []byte("replied"))
			require.NoError(t, err)
			require.NoError(t, s.Verify(ctx, g, 5, []Plan{p, other}))
		})
	}
}

func TestRejectInvalidBindingsAndRanges(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	g := initial(t, s, 1)
	for _, invalid := range []Guard{
		{},
		{Epoch: epochID, BlockSize: -1},
		{Epoch: epochID, BlockSize: 1, RetiredThrough: -1},
		{Epoch: epochID, Partition: -1, BlockSize: 1},
		{Epoch: epochID, Partition: maxPartitions, BlockSize: 1},
		{Epoch: strings.ToUpper(epochID), BlockSize: 1},
	} {
		_, err := s.InitGuard(ctx, invalid)
		require.ErrorIs(t, err, ErrInvalid)
	}
	_, err := s.ReadGuard(ctx, idgen.NewString(), 1)
	require.ErrorIs(t, err, mq.ErrStreamMismatch)
	_, err = s.ReadGuard(ctx, "bad", 0)
	require.ErrorIs(t, err, ErrInvalid)
	_, err = s.Usage(ctx, 1024)
	require.ErrorIs(t, err, ErrInvalid)
	for _, bad := range []struct {
		seq   int64
		phase string
	}{{0, "ingress"}, {1, ""}, {-1, "decode"}, {1, "ingress.>"}} {
		_, _, err := s.Lookup(ctx, g, bad.seq, bad.phase)
		require.ErrorIs(t, err, ErrInvalid)
	}
	_, err = s.Select(ctx, g, 1, "ingress", nil)
	require.ErrorIs(t, err, ErrInvalid)
	_, err = s.Select(ctx, g, 1, "ingress", []byte{1}, nil, func(int) error { return nil })
	require.ErrorIs(t, err, ErrInvalid)
	_, _, err = s.Lookup(ctx, g, 1, "ingress", nil, func(int) error { return nil })
	require.ErrorIs(t, err, ErrInvalid)
	through, err := s.AdvanceGuard(ctx, g, 12)
	require.NoError(t, err)
	for _, pair := range [][2]int64{{0, 0}, {-1, 1}, {1, 2}, {2, 5}, {3, 2}, {1, 8}, {2, 4}, {13, 13}, {13, 16}} {
		_, err := s.Purge(ctx, through, pair[0], pair[1])
		require.ErrorIs(t, err, ErrInvalid)
		_, err = s.Count(ctx, through, pair[0], pair[1])
		require.ErrorIs(t, err, ErrInvalid)
	}
	filter, err := PurgeFilter(through, 5, 8)
	require.NoError(t, err)
	require.Equal(t, "ingest.plan.019f0000000070008000000000000001.1.block.1.>", filter)
	filter, err = PurgeFilter(through, 8, 8)
	require.NoError(t, err)
	require.Equal(t, "ingest.plan.019f0000000070008000000000000001.1.block.1.8.>", filter)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = s.Purge(canceled, through, 5, 8)
	require.ErrorIs(t, err, context.Canceled)
}

func TestVerifyRejectsReassembledOrModifiedData(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	g := initial(t, s, 0)
	b, err := s.Select(ctx, g, 2, "reply", []byte{0, 1, 2})
	require.NoError(t, err)
	for _, slot := range []int{-1, 64} {
		require.ErrorIs(t, s.Verify(ctx, g, slot, []Plan{b}), ErrInvalid)
	}
	require.ErrorIs(t, s.Verify(ctx, g, 0, nil), ErrInvalid)
	require.ErrorIs(t, s.Verify(ctx, g, 0, make([]Plan, 513)), ErrInvalid)
	require.ErrorIs(t, s.Verify(ctx, g, 0, []Plan{{Sequence: b.Sequence, Phase: b.Phase, Data: b.Data, Digest: b.Digest}}), ErrInvalid)
	require.ErrorIs(t, s.Verify(ctx, initial(t, s, 1), 0, []Plan{b}), ErrInvalid)
	b.Data[0]++
	b.Digest = sha256.Sum256(b.Data)
	require.ErrorIs(t, s.Verify(ctx, g, 2, []Plan{b}), ErrInvalid)
}

func TestPurgeResult(t *testing.T) {
	for _, invalid := range []string{`{"success":true}`, `{"success":false,"purged":3}`, `null`, `{"error":{"code":404}}`, `{}`, `a`} {
		_, err := purgeResult([]byte(invalid))
		require.Error(t, err)
	}
}
