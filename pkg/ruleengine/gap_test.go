package ruleengine

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

// 用秒描述历史，缺口界限由用例直接给出。
func sec(n int64) int64 { return n * 1000 }

func signalOf(a *Intent) string { return strings.ToUpper(a.Target) }

// raised 推进到 ms 并核对累计的进入与恢复信号。
func (h *testHost) raised(ms int64, signals ...string) {
	h.t.Helper()
	h.through(ms)
	if len(h.actions) != len(signals) {
		h.t.Fatalf("%d ms 时应有 %v，实际 %+v", ms, signals, h.actions)
	}
	for i, want := range signals {
		if signalOf(&h.actions[i]) != want {
			h.t.Fatalf("%d ms 时第 %d 个信号应为 %s，实际 %+v", ms, i, want, h.actions[i])
		}
	}
}

func TestGapHold(t *testing.T) {
	w := Window{
		Kind: Hold, Enter: "obs.temp > 6.0", Exit: "obs.temp < 5.0", EnterFor: 10 * time.Second,
		ExitFor: 10 * time.Second, MaxGap: 10 * time.Second, OnExit: "clear",
	}
	h := host(t, operatorPlan(t, w, Property, false))
	h.feed(0, 9)
	h.gap = wall(sec(5))
	h.raised(sec(10))
	if !h.state.FireTime.IsZero() || !h.state.ResumedAt.Equal(wall(sec(5)).Add(time.Microsecond)) {
		t.Fatal(h.state)
	}
	if d := h.feed(sec(5), 9); d.Changed || !reason(d, "BEFORE_STATE_EPOCH") {
		t.Fatal(d)
	}
	h.feed(sec(11), 9)
	h.raised(sec(21) - 1)
	h.raised(sec(21), "RAISE")
	// 已触发后丢失上报：恢复计时作废，触发状态保持。
	h.feed(sec(22), 2)
	h.gap = wall(sec(25))
	if d := h.feed(sec(26), 2); !reason(d, "SOURCE_GAP") || !h.state.Active || !h.state.LastSignal.Equal(wall(sec(21))) {
		t.Fatal(d)
	}
	h.raised(sec(36)-1, "RAISE")
	h.raised(sec(36), "RAISE", "CLEAR")
	// 界限之前采样、仍在乱序等待的观测一并作废，否则会从它们开始计时，提前触发。
	w.Lateness = new(10 * time.Second)
	h = host(t, operatorPlan(t, w, Property, false))
	h.feed(sec(1), 9)
	h.feed(sec(2), 9)
	h.gap = wall(sec(5))
	h.feed(sec(12), 9)
	h.feed(sec(21), 9)
	h.raised(sec(32) - 1)
	h.raised(sec(32), "RAISE")
	if !h.actions[0].EventTime.Equal(wall(sec(22))) {
		t.Fatal(h.actions[0])
	}
}

func TestGapMissing(t *testing.T) {
	w := Window{Kind: Missing, FirstGrace: 120 * time.Second, Width: 90 * time.Second, OnExit: "clear"}
	p := operatorPlan(t, w, Property, false)
	t.Run("silent", func(t *testing.T) {
		h := host(t, p)
		h.feed(sec(60), 7)
		h.gap = wall(sec(100))
		h.raised(sec(190))
		// 设备一直沉默仍要告警。
		h.raised(sec(190)+1, "RAISE")
		if !h.actions[0].EventTime.Equal(wall(sec(190) + 1)) {
			t.Fatal(h.actions[0])
		}
		// 已触发的缺报跨越新的缺口后保持，下一条有效上报恢复。
		h.gap = wall(sec(200))
		h.invalid(sec(201))
		if !h.state.Active || !h.state.FireTime.IsZero() {
			t.Fatal(h.state)
		}
		h.feed(sec(202), 7)
		h.raised(sec(202), "RAISE", "CLEAR")
	})
	t.Run("later deadline", func(t *testing.T) {
		h := host(t, p)
		h.feed(sec(60), 7)
		generation := h.state.Generation
		h.gap = wall(sec(30))
		if d := h.invalid(sec(70)); d.Timer != nil || !d.Changed || h.state.Generation != generation {
			t.Fatal(d)
		}
		h.raised(sec(150) - 1)
		h.raised(sec(150), "RAISE")
	})
	// 缺报按接收时刻计时。设备时钟偏慢或上报延迟时，界限之后收到的上报都要续期，不看采样时刻是否早于界限。
	t.Run("sample time", func(t *testing.T) {
		for _, skew := range []int64{120, 5} {
			h := host(t, p)
			h.state.ValidFrom = wall(sec(-300))
			report := func(at int64) Decision {
				return h.obs(pointAt(fmt.Sprint(at), sec(at-skew), sec(at), decimal(7)))
			}
			for _, at := range []int64{30, 60, 90} {
				report(at)
			}
			h.gap = wall(sec(122))
			for _, at := range []int64{150, 180, 210, 240} {
				if d := report(at); !d.Changed || reason(d, "BEFORE_STATE_EPOCH") {
					t.Fatal(skew, at, d)
				}
				h.raised(sec(at))
			}
			h.raised(sec(330), "RAISE")
			// 采样早于绑定的生效时刻仍不参与，与没有缺口时相同。
			if d := h.obs(pointAt("old", sec(-301), sec(331), decimal(7))); !reason(d, "BEFORE_STATE_EPOCH") {
				t.Fatal(d)
			}
		}
	})
	// 乱序等待中的上报：界限之前收到的作废，界限之后收到的继续排队，结算时续期。
	t.Run("queued", func(t *testing.T) {
		w := w
		w.Lateness = new(10 * time.Second)
		p := operatorPlan(t, w, Property, false)
		for _, tt := range []struct {
			points   []int64
			deadline int64
		}{{[]int64{10, 25}, sec(120) + 1}, {[]int64{10, 25, 31}, sec(121)}} {
			h := host(t, p)
			for _, at := range tt.points {
				h.feed(sec(at), 7)
			}
			h.gap = wall(sec(30))
			h.raised(sec(41))
			if len(h.state.Queue) != 0 || !h.state.Deadline.Equal(wall(tt.deadline)) {
				t.Fatal(tt.points, h.state)
			}
			h.raised(tt.deadline + sec(10) - 1)
			h.raised(tt.deadline+sec(10), "RAISE")
		}
	})
	// 界限之前收到、登记之后才求值的上报不能续期，否则截止会退回到界限之前，提前告警。
	t.Run("received before", func(t *testing.T) {
		w := w
		w.Width = time.Minute
		h := host(t, operatorPlan(t, w, Property, false))
		h.gap = wall(sec(130))
		h.feed(sec(10), 7)
		h.raised(sec(190))
		h.raised(sec(190)+1, "RAISE")
	})
	t.Run("no state", func(t *testing.T) {
		for _, tt := range []struct{ gap, fire int64 }{{10, sec(120)}, {40, sec(130) + 1}} {
			h := host(t, p)
			h.gap = wall(sec(tt.gap))
			h.invalid(sec(12))
			h.raised(tt.fire - 1)
			h.raised(tt.fire, "RAISE")
		}
	})
	t.Run("first point", func(t *testing.T) {
		// 首报宽限早于新截止时，第一条上报不能把重新计时的截止改回首报宽限。
		w.FirstGrace = 20 * time.Second
		h := host(t, operatorPlan(t, w, Property, false))
		h.gap = wall(sec(1))
		h.feed(sec(25), 7)
		h.raised(sec(115) - 1)
		h.raised(sec(115), "RAISE")
	})
}

func TestGapOutsidePeriod(t *testing.T) {
	d := fridge()
	d.Parameters = nil
	d.Nodes[0].Window = &Window{
		Kind: Missing, Width: 90 * time.Second, FirstGrace: time.Hour, Lateness: new(time.Duration(0)),
		OnEnter: "raise", OnExit: "clear",
	}
	from := wall(0)
	minute := from.Hour()*60 + from.Minute()
	d.Guard.Calendar = Calendar{TimeZone: "UTC", Intervals: []Interval{{Day: from.Weekday(), Start: minute, End: minute + 3}}}
	h := host(t, compileTest(t, d))
	h.feed(sec(1), 7)
	h.gap = wall(sec(300))
	h.raised(sec(3000))
	if h.state.Active || !h.state.Deadline.IsZero() {
		t.Fatal(h.state)
	}
}

func TestGapCount(t *testing.T) {
	w := Window{Kind: CountIn, When: "obs.temp > 6.0", Count: 2, Width: 10 * time.Second, OnExit: "clear"}
	p := operatorPlan(t, w, Property, false)
	h := host(t, p)
	h.feed(sec(1), 9)
	h.gap = wall(sec(4))
	h.feed(sec(5), 9)
	h.raised(sec(6))
	h.feed(sec(7), 9)
	h.raised(sec(7), "RAISE")
	// 丢失的命中在界限之后一个宽度内都可能仍在窗口中，满一个宽度才能判断恢复。
	h.gap = wall(sec(10))
	h.feed(sec(11), 9)
	h.raised(sec(20), "RAISE")
	h.raised(sec(20)+1, "RAISE", "CLEAR")
	// 不确定期内再次满足次数就继续保持。
	h = host(t, p)
	h.feed(sec(1), 9)
	h.feed(sec(2), 9)
	h.gap = wall(sec(5))
	h.feed(sec(14), 9)
	h.feed(sec(15), 9)
	h.raised(sec(24)-1, "RAISE")
	h.raised(sec(24), "RAISE", "CLEAR")
	// 界限早于已经结算的时刻时，从那一刻起算。那之前的命中已清除，不能据此判断恢复，也不能把等待登记到已经结算的时刻。
	h = host(t, p)
	h.feed(sec(30), 9)
	h.feed(sec(31), 9)
	h.gap = wall(sec(5))
	h.feed(sec(32), 2)
	h.raised(sec(41)-1, "RAISE")
	h.raised(sec(41), "RAISE", "CLEAR")
}

func TestGapUntriggered(t *testing.T) {
	for _, tt := range []struct {
		w            Window
		before, fire int64
	}{
		{Window{Kind: Consecutive, When: "obs.temp > 6.0", Count: 3, MaxGap: time.Minute}, 2, 9},
		{Window{Kind: Quiet, When: "obs.temp > 6.0", Width: 5 * time.Second}, 1, 14},
		{Window{Kind: LastInPeriod, When: "obs.temp > 6.0", Width: 5 * time.Second, LastReads: []string{"temp"}}, 1, 12},
	} {
		t.Run(string(tt.w.Kind), func(t *testing.T) {
			h := host(t, operatorPlan(t, tt.w, Property, false))
			for i := range tt.before {
				h.feed(sec(i+1), 9)
			}
			h.gap = wall(sec(5))
			h.raised(sec(6))
			for i := range int64(3) {
				h.feed(sec(i+7), 9)
			}
			h.raised(sec(20), "RAISE")
			if !h.actions[0].EventTime.Equal(wall(sec(tt.fire))) {
				t.Fatal(h.actions[0])
			}
		})
	}
	h := host(t, operatorPlan(t, Window{Kind: Change, Alias: "temp", Direction: "UP", MaxGap: time.Minute}, Property, false))
	h.feed(0, 7)
	h.gap = wall(sec(1))
	h.feed(sec(2), 9)
	h.raised(sec(2))
	h.feed(sec(3), 10)
	h.raised(sec(3), "RAISE")
}

func TestGapOffline(t *testing.T) {
	h := host(t, operatorPlan(t, Window{Kind: Offline, Width: 5 * time.Second, OnExit: "clear"}, Status, false))
	status := func(epoch, ms int64, state string) {
		e := pointAt(fmt.Sprintf("%d-%s", epoch, state), ms, ms, Value{})
		e.Source, e.Epoch, e.State = Status, epoch, state
		h.obs(e)
	}
	status(1, sec(10), "OFFLINE")
	// 宿主核实设备已经不在这次离线中，只取消等待。起点不变，界限之前断开、之后才处理的离线仍会计时。
	h.gap = wall(sec(13))
	h.raised(sec(15))
	if !h.state.FireTime.IsZero() || !h.state.ResumedAt.IsZero() {
		t.Fatal(h.state)
	}
	h.gap = time.Time{}
	status(2, sec(12), "OFFLINE")
	h.raised(sec(17), "RAISE")
}

func TestGapIgnored(t *testing.T) {
	h := host(t, operatorPlan(t, Window{Kind: Quiet, When: "obs.temp > 6.0", Width: 10 * time.Second}, Property, false))
	start := wall(sec(5)).Add(time.Microsecond)
	h.state.ResumedAt, h.gap = start, wall(sec(5))
	h.feed(sec(6), 9)
	h.raised(sec(16), "RAISE")
	h.gap = wall(sec(100))
	if d := h.lifecycle(Activate); d.Changed {
		t.Fatal(d)
	}
	if d := h.lifecycle(Deactivate); !d.Next.ResumedAt.Equal(start) {
		t.Fatal(d)
	}
}

// gapHistory 是完整历史，丢失的上报也在其中。缺报记接收时刻，其余算子记采样时刻，单位都是毫秒。
type gapHistory struct {
	at  []int64
	hit []bool
}

// supports 判断完整历史是否支持 at 毫秒时给出的结论。
func (g *gapHistory) supports(k Operator, signal string, at, width int64) bool {
	hits, points, steady := 0, 0, true
	for i := range g.at {
		t := g.at[i]
		if t > at || t < at-width || t == at-width && k != Hold {
			continue
		}
		points++
		hits += boolCount(g.hit[i])
		steady = steady && g.hit[i] == (signal == "RAISE")
	}
	switch k {
	case Missing:
		return (signal == "RAISE") == (points == 0)
	case CountIn:
		return (signal == "RAISE") == (hits >= 2)
	default:
		return points > 0 && steady
	}
}

// gapTrial 随机丢弃上报并登记缺口，核对窗口的每个结论。
type gapTrial struct {
	*testHost
	gapHistory
	kind       Operator
	seed       uint64
	width, now int64
	// 采样比接收早 skew 加上至多 delay，单位毫秒。负的 skew 表示设备时钟偏快，采样晚于接收的点不合格，始终不参与判断。
	skew, delay int64
	active      bool
}

func (g *gapTrial) verify() {
	g.t.Helper()
	for i := range g.actions {
		at, signal := g.actions[i].EventTime.Sub(wall(0)).Milliseconds(), signalOf(&g.actions[i])
		if !g.supports(g.kind, signal, at, sec(g.width)) {
			g.t.Fatalf("%s seed=%d 在 %d ms 得出 %s，与完整历史不符：%+v", g.kind, g.seed, at, signal, g.gapHistory)
		}
		g.active = signal == "RAISE"
	}
	g.actions = g.actions[:0]
	if g.state.Active != g.active {
		g.t.Fatalf("%s seed=%d 在 %d 秒没有结论却改变了触发状态", g.kind, g.seed, g.now)
	}
}

// report 先结算此前到期的等待，再产生一条上报。丢失时只登记界限：登记晚于接收，登记副本的时钟最多慢 2 秒，
// 界限加上同样的余量。之后到期的等待都在登记之后结算，与宿主等前序位置处理完一致。
func (g *gapTrial) report(rng *rand.Rand, wait int64, hit, lost bool) {
	g.t.Helper()
	g.now += wait
	g.through(sec(g.now) - 1)
	g.verify()
	received, sample := sec(g.now), sec(g.now)-g.skew-rng.Int64N(g.delay+1)
	at, v := sample, 2.0
	if g.kind == Missing {
		at = received
	}
	if hit {
		v = 9
	}
	if sample <= received {
		g.at, g.hit = append(g.at, at), append(g.hit, hit)
	}
	if lost {
		g.gap = later(g.gap, wall(received+rng.Int64N(3000)-rng.Int64N(2001)+2000))
		return
	}
	g.obs(pointAt(fmt.Sprint(received), sample, received, decimal(v)))
	g.verify()
}

func (g *gapTrial) run(rng *rand.Rand) {
	g.t.Helper()
	g.lifecycle(Activate)
	for range 60 {
		wait := 1 + rng.Int64N(6)
		if rng.IntN(8) == 0 {
			wait += rng.Int64N(2 * g.width)
		}
		g.report(rng, wait, rng.IntN(5) > 0, rng.IntN(6) == 0)
	}
	// 之后不再丢失，窗口必须恢复判断。采样不再晚于接收，否则不合格的点太多，没有缺口时也判断不出。
	last := rng.IntN(2) == 0
	if g.skew < 0 {
		g.skew, g.delay = 0, g.delay+g.skew
	}
	for range 12 {
		g.report(rng, 5, last, false)
	}
	if g.active != (last && g.kind != Missing) {
		g.t.Fatalf("%s seed=%d 缺口之后没有恢复判断：%+v", g.kind, g.seed, g.state)
	}
	g.through(sec(g.now + 3*g.width))
	g.verify()
	if g.kind != Hold && g.active != (g.kind == Missing) {
		g.t.Fatalf("%s seed=%d 沉默之后的状态不对：%+v", g.kind, g.seed, g.state)
	}
}

// 缺报按接收时刻计时，时钟偏差与延迟不受限制。其余算子按采样时刻计时，延迟超过乱序等待的上报在没有缺口时也会被
// 当作迟到，因此延迟不超过乱序等待。
func TestDifferentialGap(t *testing.T) {
	const width = 20
	hold := Window{
		Kind: Hold, Enter: "obs.temp > 6.0", Exit: "obs.temp < 5.0", EnterFor: width * time.Second,
		ExitFor: width * time.Second, MaxGap: width * time.Second,
	}
	missing := Window{Kind: Missing, FirstGrace: width * time.Second, Width: width * time.Second}
	count := Window{Kind: CountIn, When: "obs.temp > 6.0", Count: 2, Width: width * time.Second}
	for _, tt := range []struct {
		w                 Window
		late, skew, delay int64
	}{
		{hold, 0, 0, 0},
		{hold, 5, 0, 5},
		{hold, 5, -1, 6},
		{count, 0, 0, 0},
		{count, 5, 0, 5},
		{count, 5, -1, 6},
		{missing, 0, 0, 0},
		{missing, 5, 0, 4},
		{missing, 0, 120, 4},
		{missing, 5, 120, 0},
		{missing, 0, -5, 10},
		{missing, 5, -5, 10},
	} {
		w := tt.w
		w.OnExit, w.Lateness = "clear", new(time.Duration(tt.late)*time.Second)
		p := operatorPlan(t, w, Property, false)
		t.Run(fmt.Sprintf("%s/%d/%d/%d", w.Kind, tt.late, tt.skew, tt.delay), func(t *testing.T) {
			t.Parallel()
			for seed := uint64(1); seed <= 100; seed++ {
				g := gapTrial{
					testHost: host(t, p), kind: w.Kind, seed: seed, width: width,
					skew: sec(tt.skew), delay: sec(tt.delay),
				}
				if lead := tt.skew + tt.delay; lead > 0 {
					g.state.ValidFrom = wall(-sec(lead))
				}
				g.run(rand.New(rand.NewPCG(seed, 43)))
			}
		})
	}
}
