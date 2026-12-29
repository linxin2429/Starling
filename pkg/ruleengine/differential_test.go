package ruleengine

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"
)

// 参考实现只认识这组受限测试数据，逐项读取声明。故意不调用线上索引、时间队列及增量状态。
func scanReference(entries []IndexEntry, q Query) []int {
	var selected []int
	found := make(map[string]bool)
	for i := range entries {
		e := &entries[i]
		if q.TenantID != e.TenantID || found[e.BindingID] || q.At.Before(e.From) ||
			!e.Until.IsZero() && !q.At.Before(e.Until) {
			continue
		}
		match := e.Selector == "ALL"
		for _, id := range e.IDs {
			match = match || e.Selector == "MULTI_GROUPS" && slices.Contains(q.Groups, id) ||
				e.Selector == "PRODUCT" && q.ProductID == id || e.Selector == "MULTI_DEVICES" && q.DeviceID == id
		}
		if e.ProductID != "" && q.DeviceID != "" && q.ProductID != "" {
			match = match && e.ProductID == q.ProductID
		}
		if !match {
			continue
		}
		d := e.Plan.def
		for _, field := range d.Trigger.Fields {
			if d.Trigger.Kind == q.Kind && slices.Contains(q.Keys, field) {
				found[e.BindingID] = true
				selected = append(selected, i)
				break
			}
		}
	}
	slices.SortFunc(selected, func(i, j int) int { return cmp.Compare(entries[i].BindingID, entries[j].BindingID) })
	return selected
}

func referenceBranches(mode string, read Reading) ([]Truth, []string) {
	var truth []Truth
	var actions []string
	if read.Value.Type == "" {
		truth = []Truth{Unknown}
	}
	if read.Value.Type == Int {
		truth = []Truth{Invalid}
	}
	if len(truth) > 0 {
		if mode == "ALL" {
			truth = append(truth, truth[0])
		}
		return truth, nil
	}
	for i, cutoff := range []float64{90, 80} {
		if read.Value.Double > cutoff {
			truth = append(truth, True)
			actions = append(actions, []string{"choose/hot/a", "choose/warm/b"}[i])
			if mode == "FIRST" {
				return truth, actions
			}
		} else {
			truth = append(truth, False)
		}
	}
	if len(actions) == 0 {
		actions = append(actions, "cold")
	}
	return truth, actions
}

func TestDifferentialCandidates(t *testing.T) {
	// 奇数种子用 FIRST，偶数种子用 ALL。每种模式只需构造一份只读计划和索引。
	for i, mode := range []string{"FIRST", "ALL"} {
		d := branches(mode)
		d.Trigger.Fields = []string{"temperature", "humidity"}
		p := compileTest(t, d)
		entries := []IndexEntry{
			{TenantID: "x", BindingID: "03", Selector: "MULTI_GROUPS", IDs: []string{"west", "local"}, Plan: p, ProductID: "q"},
			{TenantID: "y", BindingID: "03", Selector: "ALL", Plan: p},
			{TenantID: "x", BindingID: "03", Selector: "PRODUCT", IDs: []string{"p"}, Plan: p},
			{TenantID: "x", BindingID: "02", Selector: "MULTI_DEVICES", IDs: []string{"a", "b"}, Plan: p, Until: wall(500), ProductID: "p"},
			{TenantID: "x", BindingID: "01", Selector: "ALL", Plan: p, From: wall(250)},
		}
		idx, err := NewIndex(entries)
		if err != nil {
			t.Fatal(err)
		}
		checkCandidateSeeds(t, mode, uint64(i+1), entries, idx)
	}
}

func checkCandidateSeeds(t *testing.T, mode string, firstSeed uint64, entries []IndexEntry, idx *Index) {
	t.Helper()
	p := entries[0].Plan
	groups := [][]string{nil, {"west"}, {"east"}, {"west", "local"}}
	keys := [][]string{{"temperature"}, {"humidity"}, {"voltage"}, {"humidity", "temperature"}}
	for seed := firstSeed; seed <= 100; seed += 2 {
		rng := rand.New(rand.NewPCG(seed, 17))
		for i := range 1000 {
			q := Query{
				TenantID: []string{"x", "y", "z"}[rng.IntN(3)], Kind: Property,
				ProductID: []string{"p", "q"}[rng.IntN(2)], DeviceID: []string{"a", "b", "c"}[rng.IntN(3)], At: wall(int64(i)),
				Groups: groups[rng.IntN(len(groups))],
				Keys:   keys[rng.IntN(len(keys))],
			}
			want := scanReference(entries, q)
			got, err := idx.Lookup(t.Context(), q)
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("seed=%d prefix=%d plan=%x index got=%v want=%v q=%+v err=%v", seed, i+1, p.digest, got, want, q, err)
			}
			if len(want) == 0 {
				continue
			}
			v := decimal(float64(60 + rng.IntN(40)))
			if rng.IntN(5) == 0 {
				v = integer(80)
			}
			e := pointAt("sample", int64(i), int64(i), v)
			e.TenantID, e.DeviceID = q.TenantID, q.DeviceID
			if slices.Contains(q.Keys, "humidity") {
				e.Fields["humidity"] = e.Fields["temperature"]
			}
			if !slices.Contains(q.Keys, "temperature") {
				delete(e.Fields, "temperature")
			}
			result := stepOnce(t, p, e, Frame{})
			ts, actions := referenceBranches(mode, e.Fields["temperature"])
			var actual []Truth
			for _, trace := range result.Trace {
				actual = append(actual, trace.Truth)
			}
			if !slices.Equal(ts, actual) || !slices.Equal(actions, paths(result)) {
				t.Fatalf("seed=%d prefix=%d plan=%x node=choose actual=%v/%v want=%v/%v", seed, i+1, p.digest, actual, paths(result), ts, actions)
			}
		}
	}
}

type referencePoint struct {
	t, r  int64
	mid   string
	value int
}

type detailedWindow struct {
	high                                  int
	queue, history                        []referencePoint
	active                                bool
	watermark, wait, generation, revision int64
}

func (m *detailedWindow) observe(row referencePoint) {
	if row.t <= m.watermark {
		return
	}
	m.queue = append(m.queue, row)
	slices.SortFunc(m.queue, func(a, b referencePoint) int {
		return cmp.Or(cmp.Compare(a.t, b.t), cmp.Compare(a.r, b.r), cmp.Compare(a.mid, b.mid))
	})
	m.refresh()
}

// 逐个向前回看明细表重建当前连续段，每次从全部已裁决的事实推导起点与间隔。
func (m *detailedWindow) pending() (deadline, last int64) {
	var first int64
	for i := len(m.history) - 1; i >= 0; i-- {
		row := m.history[i]
		if row.value < 0 || !m.active && row.value < m.high || m.active && row.value > 5 || first-row.t > 30 {
			break
		}
		if last == 0 {
			last = row.t
		}
		first = row.t
	}
	if first == 0 {
		return 0, 0
	}
	if m.active {
		return first + 15, last
	}
	return first + 35, last
}

func (m *detailedWindow) refresh() {
	m.revision++
	due, _ := m.pending()
	if len(m.queue) > 0 && (due == 0 || m.queue[0].t < due) {
		due = m.queue[0].t
	}
	if due == 0 {
		m.wait = 0
		return
	}
	if m.wait != due+5 {
		m.generation++
	}
	m.wait = due + 5
}

func (m *detailedWindow) settle() (signal string, at int64) {
	due := m.wait - 5
	m.wait = 0
	before, _ := m.pending()
	var same []referencePoint
	for len(m.queue) > 0 && m.queue[0].t == due {
		item := m.queue[0]
		m.queue = m.queue[1:]
		if before == 0 || item.r <= before+5 {
			same = append(same, item)
		}
	}
	if len(same) == 0 && before != due {
		m.refresh()
		return "", 0
	}
	m.watermark = due
	if len(same) > 0 {
		point := same[0]
		for _, v := range same[1:] {
			if v.value != point.value {
				point.value = -1
			}
		}
		m.history = append(m.history, point)
	}
	deadline, last := m.pending()
	if deadline == due {
		if due-last <= 30 {
			signal = "RAISE"
			if m.active {
				signal = "CLEAR"
			}
			m.active = !m.active
			at = due
		}
		m.history = nil
	}
	m.refresh()
	return signal, at
}

func TestDifferentialWindow(t *testing.T) {
	d := fridge()
	w := d.Nodes[0].Window
	w.EnterFor, w.ExitFor, w.MaxGap = 35*time.Millisecond, 15*time.Millisecond, 30*time.Millisecond
	w.Lateness = new(5 * time.Millisecond)
	p := compileTest(t, d)
	for seed := uint64(1); seed <= 100; seed++ {
		referenceTrajectory(t, p, seed)
	}
}

func referenceTrajectory(t *testing.T, p *Plan, seed uint64) {
	t.Helper()
	h := host(t, p)
	source := "DEFAULT"
	var product, device map[string]Value
	model := detailedWindow{high: 8}
	if seed%3 != 0 {
		source = "PRODUCT"
		model.high = 9
		product = map[string]Value{"high": decimal(9)}
	}
	if seed%3 == 2 {
		source = "DEVICE"
		model.high = 7
		device = map[string]Value{"high": decimal(7)}
	}
	var ds []Diagnostic
	h.frame.Params, ds = p.Bind(product, device)
	if len(ds) > 0 || h.frame.Params.Sources["high"] != source {
		t.Fatalf("seed=%d source=%s %+v", seed, source, ds)
	}
	h.state.Semantic = p.StateDigest(h.frame.Params)
	rng := rand.New(rand.NewPCG(seed, 31))
	now := int64(1000)
	for i := range 1000 {
		now += int64(rng.IntN(5))
		id := strconv.Itoa(i + 1)
		input := Stimulus{Now: wall(now), Kind: Observe}
		var signal string
		var at int64
		if model.wait > 0 && (now >= model.wait || rng.IntN(4) == 0) {
			now = max(now, model.wait)
			input = Stimulus{
				Kind: Wake, Now: wall(now), FireTime: wall(model.wait), Generation: model.generation,
				Envelope: Envelope{MID: id, TenantID: "t", BindingID: "b", DeviceID: "a"},
			}
			signal, at = model.settle()
		} else {
			value := []int{3, 4, 5, 7, 8, 9, 9, 9, 10, 11, -1}[rng.IntN(11)]
			sample := now - int64(rng.IntN(12))
			v := decimal(float64(value))
			if value < 0 {
				v = integer(7)
			}
			input.Envelope = pointAt(id, sample, now, v)
			model.observe(referencePoint{sample, now, id, value})
		}
		got, err := p.Step(t.Context(), h.frame, h.state, input)
		if err != nil || !model.agrees(got, signal, at) {
			t.Fatalf("seed=%d prefix=%d plan=%x managed=true clock=%d node=hot signal=%s@%d model=%+v got=%+v err=%v",
				seed, i+1, p.digest, now, signal, at, model, got, err)
		}
		h.state = got.Next
	}
}

func (m *detailedWindow) agrees(d Decision, signal string, at int64) bool {
	s := &d.Next
	stamp := func(t time.Time) int64 {
		if t.IsZero() {
			return 0
		}
		return t.Sub(wall(0)).Milliseconds()
	}
	if s.Active != m.active || s.Revision != m.revision || s.Generation != m.generation || stamp(s.FireTime) != m.wait ||
		stamp(s.Watermark) != m.watermark || len(s.Queue) != len(m.queue) {
		return false
	}
	for i, v := range m.queue {
		if s.Queue[i].Cause.MID != v.mid {
			return false
		}
	}
	if len(d.Actions) != boolCount(signal != "") {
		return false
	}
	if signal != "" {
		it := &d.Actions[0]
		if it.Signal != signal || stamp(it.EventTime) != at || it.Kind != ManagedSignal {
			return false
		}
	}
	return true
}

func TestDifferentialSourceOrder(t *testing.T) {
	p := holdTest(t, time.Second, 5*time.Second, 2*time.Second)
	for _, order := range [][3]int{{0, 1, 2}, {1, 0, 2}, {0, 2, 1}, {2, 1, 0}, {1, 2, 0}, {2, 0, 1}} {
		h := host(t, p)
		for _, i := range order {
			h.obs(pointAt(fmt.Sprint(i), int64(i*500), 2_000, decimal(10)))
		}
		h.through(8_000)
		if len(h.actions) != 1 || h.actions[0].Cause.RootMID != "0" || !h.actions[0].EventTime.Equal(wall(1000)) {
			t.Fatalf("order=%v %+v", order, h.actions)
		}
	}
}
