package coverage

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestExactSequence(t *testing.T) {
	t.Parallel()
	const n = 2*int(BlockBits) + 27
	rng := rand.New(rand.NewPCG(31, 91))
	p := Progress{Stream: Retry, MaxEventSeq: []int64{0, 7}}
	pages := make(Blocks)
	marks := make([]bool, n+1)
	var contiguous int
	for batch := range slices.Chunk(rng.Perm(n), 64) {
		v := Completion{Stream: Retry, MaxEventSeq: []int64{11, 3}}
		for _, seq := range batch {
			marks[seq+1] = true
			v.Sequences = append(v.Sequences, int64(seq+1))
		}
		slices.Sort(v.Sequences)
		updates, err := Combined([]Completion{v, v}, 2)
		require.NoError(t, err)
		require.Equal(t, v.Sequences, updates[0].Sequences)
		_, changed, err := p.Apply(updates[0], pages)
		require.NoError(t, err)
		require.True(t, changed)
		for contiguous < n && marks[contiguous+1] {
			contiguous++
		}
		require.Equal(t, int64(contiguous), p.ContiguousSeq)
		for no := range pages {
			if no < p.ContiguousSeq/BlockBits {
				delete(pages, no)
			}
		}
		var missing int64
		for _, mark := range marks[1:] {
			if !mark {
				missing++
			}
		}
		require.Equal(t, missing, p.Missing(int64(n), pages))
		_, changed, err = p.Apply(updates[0], pages)
		require.NoError(t, err)
		require.False(t, changed)
	}
	require.Equal(t, []int64{11, 7}, p.MaxEventSeq)
	require.Equal(t, int64(n), p.ContiguousSeq)
}

func TestBoundedFold(t *testing.T) {
	t.Parallel()
	p := Progress{Stream: Events, MaxEventSeq: []int64{0}}
	update := Completion{Stream: Events, Sequences: []int64{1, BlockBits*40 + 1, BlockBits*40 + 7}}
	require.Equal(t, []int64{40}, p.Pages(update))
	pages := make(Blocks)
	for i := range FoldLimit + 1 {
		pages[i] = slices.Repeat([]byte{0xff}, int(BlockBytes))
	}
	_, _, err := p.Apply(update, pages)
	require.NoError(t, err)
	require.Equal(t, FoldLimit*BlockBits, p.ContiguousSeq)
	_, _, err = p.Apply(update, pages)
	require.NoError(t, err)
	require.Equal(t, (FoldLimit+1)*BlockBits, p.ContiguousSeq)
	pages[5] = []byte{1}
	_, _, err = p.Apply(update, pages)
	require.ErrorIs(t, err, ErrEvidence)
	p.ContiguousSeq = math.MaxInt64 - 1
	_, _, err = p.Apply(Completion{Stream: Events, Sequences: []int64{math.MaxInt64}}, make(Blocks))
	require.NoError(t, err)
	require.EqualValues(t, math.MaxInt64, p.ContiguousSeq)
}

func TestReceiptValidation(t *testing.T) {
	t.Parallel()
	for _, b := range []Completion{
		{},
		{Stream: "a"},
		{Stream: "a", Sequences: []int64{0}},
		{Stream: "a", Sequences: []int64{2, 2}},
		{Stream: "a", Sequences: []int64{1}, MaxEventSeq: []int64{1, -1}},
		{Stream: "a", Sequences: []int64{1}, MaxRetrySeq: -1},
	} {
		_, err := Combined([]Completion{b}, 2)
		require.ErrorIs(t, err, ErrEvidence)
	}
	items, err := Combined([]Completion{{Stream: "z", Sequences: []int64{1}}, {Stream: "a", Sequences: []int64{2}}}, 2)
	require.NoError(t, err)
	require.Equal(t, "a", items[0].Stream)
	require.False(t, Covers(nil, nil))
	require.False(t, Covers([]int64{1}, []int64{2}))
	require.True(t, Covers([]int64{1}, []int64{1}))
}

func TestPrefix(t *testing.T) {
	t.Parallel()
	p := Prefix{Verified: true, CutAt: time.Unix(100, 0)}
	require.True(t, p.Valid())
	for _, o := range []Observation{
		{Epoch: 12, State: "online", At: time.Unix(89, 0)},
		{Epoch: 11, State: "offline", At: time.Unix(99, 0)},
		{Epoch: 12, State: "online", At: time.Unix(90, 0)},
		{Epoch: 12, State: "sleep", At: time.Unix(100, 0)},
	} {
		require.NoError(t, p.Observe(o))
	}
	require.True(t, p.Valid())
	require.Equal(t, int64(12), p.Epoch)
	require.Equal(t, int64(1), p.Rank)
	require.Equal(t, int64(89), p.EffectiveAt.Unix())
	require.Error(t, p.Observe(Observation{}))
}
