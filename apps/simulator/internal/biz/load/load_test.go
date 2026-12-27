package load

import (
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

func TestUniformAndShard(t *testing.T) {
	sc, err := scenario.Read("../../../../../configs/simulator/p2-baseline.yaml")
	require.NoError(t, err)
	plan := NewSchedule(sc, scenario.Shard{Count: 1})
	parts := make([]*Schedule, 3)
	ids := make([][]int, 3)
	for i := range parts {
		shard := scenario.Shard{Index: i, Count: 3}
		parts[i] = NewSchedule(sc, shard)
		for d := range sc.Devices(shard) {
			ids[i] = append(ids[i], d.Number)
		}
	}
	all := make([]int, sc.Count())
	for i := range 1000 {
		at := time.Duration(i) * Slice
		due, total := plan.Step(at, Slice, 1)
		require.InDelta(t, 100, total, 1e-6)
		require.Len(t, due, 100)
		for _, index := range due {
			all[index]++
		}
		merged := make([]int, 0, 100)
		for j, p := range parts {
			batch, n := p.Step(at, Slice, 1)
			total -= n
			for _, pos := range batch {
				merged = append(merged, ids[j][pos])
			}
		}
		slices.Sort(merged)
		require.Equal(t, due, merged)
		require.InDelta(t, 0, total, 1e-6)
	}
	require.Equal(t, 1, slices.Min(all))
	require.Equal(t, 1, slices.Max(all))
}

func TestRatios(t *testing.T) {
	sc, err := scenario.Read("../../../../../configs/simulator/p2-baseline.yaml")
	require.NoError(t, err)
	sc.Load.ExtRatio = 1
	d := scenario.Device{Number: 75239, Group: 3}
	a, b := NewGenerator(sc, d), NewGenerator(sc, d)
	counts := map[Kind]int{}
	var seq, last int64
	half, props := 0, 0
	for i := range 100000 {
		m := a.Next(0, 100)
		if m != b.Next(0, 100) {
			t.Fatal("序列不可复现")
		}
		counts[m.Kind]++
		if m.Method() == "" || m.RawID("id", 0) != "id" {
			t.Fatal("标识错误")
		}
		if m.Kind == Property && !m.Extra {
			t.Fatal("缺少超长属性")
		}
		for j := range m.Properties {
			seq++
			if m.Seq+int64(j) != seq || m.PropertyTime(j) <= last {
				t.Fatalf("属性序号或时间错误 %d", i)
			}
			last = m.PropertyTime(j)
			props++
			if m.Width == 16 {
				half++
			}
		}
		for j := range m.Events {
			if m.EventTime(j) <= last {
				t.Fatalf("事件时间错误 %d", i)
			}
			last = m.EventTime(j)
		}
	}
	for k, want := range map[Kind]int{Property: 90000, Event: 5000, Batch: 2000, Reply: 3000} {
		require.InDelta(t, want, counts[k], 500)
	}
	require.InDelta(t, 0.2, float64(half)/float64(props), 0.01)
}

func TestActions(t *testing.T) {
	sc, err := scenario.Read("../../../../../configs/simulator/p2-script-medium.yaml")
	require.NoError(t, err)
	p := NewSchedule(sc, scenario.Shard{Count: 1})
	p.Enable(0, false)
	p.Enable(0, false)
	for _, step := range []struct {
		at     time.Duration
		target float64
	}{
		{0, 10019.5}, {11 * time.Minute, 9020}, {14 * time.Minute, 9519.75},
	} {
		_, target := p.Step(step.at, Slice, 1)
		require.InDelta(t, step.target/100, target, 1e-6)
	}
	p.Enable(0, true)
	_, target := p.Step(0, Slice, 0.1)
	require.InDelta(t, 10.02, target, 1e-6)
	generator := NewGenerator(sc, scenario.Device{})
	m := generator.Next(5*time.Minute, 1)
	require.Equal(t, "id_1k", m.RawID("id", 28))
	sc.Groups[0].Mix = &scenario.Mix{Event: 100}
	m = generator.Next(5*time.Minute, 2)
	require.Equal(t, Event, m.Kind)
	require.Nil(t, m.Fault)
	for _, v := range []struct {
		perMS int
		cost  time.Duration
		want  uint32
	}{
		{25, 0, 0},
		{25, 1200 * time.Microsecond, 30},
		{1, 100 * time.Microsecond, 1},
		{math.MaxInt32, 5 * time.Millisecond, math.MaxInt32},
		{25, 10*time.Millisecond - time.Microsecond, 250},
		{25, 10 * time.Millisecond, 0x80000000 | 10000},
		{25, 45 * time.Millisecond, 0x80000000 | 45000},
	} {
		require.Equal(t, v.want, Work(v.perMS, v.cost), v.cost)
	}
	sc, err = scenario.Read("../../../../../configs/simulator/p2-redelivery.yaml")
	require.NoError(t, err)
	found := false
	for i := range sc.Groups[0].Count {
		g := NewGenerator(sc, scenario.Device{Index: i, Number: i})
		for _, action := range sc.Actions {
			if action.Type == "resend" && g.Next(action.Offset, 1).Replay {
				found = true
				break
			}
		}
		if found {
			break
		}
	}
	require.True(t, found)
	var b Balance
	require.False(t, b.Consume())
	b.Add()
	require.True(t, b.Consume())
	require.False(t, b.Consume())
}

func TestConcurrentReplyCredit(t *testing.T) {
	// 每组只有一次抵扣机会。多名工作协程同时处理同一个时间片时，
	// 成功次数仍必须等于实际应答数，之后新增的余额也应可用。
	balances := make([]Balance, 1024)
	for i := range balances {
		balances[i].Add()
	}
	var workers sync.WaitGroup
	start := make(chan struct{})
	counts := make([]int, 32)
	for worker := range counts {
		workers.Go(func() {
			<-start
			for i := range balances {
				if balances[i].Consume() {
					counts[worker]++
				}
			}
		})
	}
	close(start)
	workers.Wait()
	var total int
	for _, n := range counts {
		total += n
	}
	require.Equal(t, len(balances), total)
	for i := range balances {
		require.False(t, balances[i].Consume())
		balances[i].Add()
		require.True(t, balances[i].Consume())
	}
}

func TestColumnSets(t *testing.T) {
	const body = `version: 1
name: columns
seed: 1
targets: [tcp://127.0.0.1:1883]
tenants: [x]
connect: {rate: 1}
load: {rate: 1, mix: {property: 100}}
phases: [{name: test, duration: 1m}]
groups: [{name: a, count: 1, profile: json8, column_sets: 5}]
`
	sc, err := scenario.Parse([]byte(body))
	require.NoError(t, err)
	g := NewGenerator(sc, scenario.Device{})
	for _, width := range []int{8, 7, 6, 5, 4, 8, 7} {
		require.Equal(t, width, g.Next(0, 1).Width)
	}
	for _, v := range []string{"0", "1", "6"} {
		_, err = scenario.Parse([]byte(strings.Replace(body, "sets: 5", "sets: "+v, 1)))
		require.Error(t, err)
	}
}
