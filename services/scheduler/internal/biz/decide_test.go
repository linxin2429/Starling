package biz

import (
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestDecide(t *testing.T) {
	now := time.Unix(1717110000, 0)
	p := &Timer{Version: 2, State: Pending, FireAt: now, Payload: []byte("a")}
	waiting := &Timer{Version: 2, State: Pending, FireAt: now.Add(time.Microsecond), Payload: []byte("a")}
	ended := &Timer{Version: 2, State: Fired}
	for _, tt := range []struct {
		row   *Timer
		ver   int64
		delay time.Duration
		body  string
		want  Decision
	}{
		{nil, 0, 0, "", Decision{Created, 0, true, true, false}},
		{p, 1, 0, "a", Decision{Superseded, 2, false, false, false}},
		{ended, 1, 0, "a", Decision{Superseded, 2, false, false, false}},
		{p, 2, 0, "a", Decision{Superseded, 2, false, false, false}},
		{p, 2, time.Hour, "b", Decision{Superseded, 2, false, false, false}},
		{p, 3, 0, "a", Decision{Replaced, 3, true, false, true}},
		{waiting, 1, 0, "a", Decision{Superseded, 2, false, false, false}},
		{waiting, 2, time.Microsecond, "a", Decision{Unchanged, 2, false, false, false}},
		{waiting, 2, 0, "a", Decision{Unchanged, 2, false, false, false}},
		{waiting, 2, time.Hour, "a", Decision{Unchanged, 2, false, false, false}},
		{waiting, 2, time.Microsecond, "b", Decision{Unchanged, 2, false, false, false}},
		{waiting, 3, 0, "a", Decision{Replaced, 3, true, false, false}},
		{ended, 2, 0, "a", Decision{Superseded, 2, false, false, false}},
		{ended, 3, 0, "a", Decision{Replaced, 3, true, true, false}},
	} {
		got := Decide(tt.row, Spec{Version: tt.ver, FireAt: now.Add(tt.delay), Payload: []byte(tt.body)}, now)
		require.Equal(t, tt.want, got)
	}
	for _, tt := range []struct {
		row  *Timer
		max  *int64
		want Decision
	}{
		{nil, nil, Decision{NotFound, 0, false, false, false}},
		{nil, new(int64(0)), Decision{NotFound, 0, true, false, false}},
		{p, nil, Decision{CancelSucceeded, 2, true, false, true}},
		{p, new(int64(1)), Decision{KeptNewer, 2, false, false, false}},
		{p, new(int64(2)), Decision{CancelSucceeded, 2, true, false, true}},
		{p, new(int64(3)), Decision{CancelSucceeded, 3, true, false, true}},
		{ended, nil, Decision{NotFound, 2, false, false, false}},
		{ended, new(int64(2)), Decision{NotFound, 2, false, false, false}},
		{ended, new(int64(3)), Decision{NotFound, 3, true, false, false}},
	} {
		require.Equal(t, tt.want, DecideCancel(tt.row, Ref{MaxVersion: tt.max}, now))
	}
	require.False(t, DecideCancel(p, Ref{}, now.Add(-time.Microsecond)).Supplement)
}

func TestShard(t *testing.T) {
	tenant := uuid.MustParse("12345678-1234-5678-1234-567812345678")
	require.Equal(t, 8, (Key{"debounce", "d1"}).Shard("processor", tenant))
	require.Equal(t, 13, (Key{"debounce", "d2"}).Shard("processor", tenant))
	require.Equal(t, 0, (Key{"rrpc", "abc_123"}).Shard("command", uuid.Max))
	for _, pair := range [][2]string{{"processor", "debounce"}, {"command", "rrpc"}} {
		const samples = 1_000_000
		var counts [ShardCount]int
		for i := range samples {
			key := Key{Kind: pair[1], Name: "0198d5cc-0abe-7f3d-9012-5ab000" + strconv.Itoa(i)}
			counts[key.Shard(pair[0], tenant)]++
		}
		for _, n := range counts {
			require.Less(t, n*100, samples/ShardCount*105)
		}
	}
}
