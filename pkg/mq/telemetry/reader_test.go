package telemetry

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

const reader = "test-reader"

type openRow struct {
	state    string
	attempts int
	open     Open
}

// memoryJournal 按 PostgreSQL 实现的语义保存状态，另外允许测试直接改变归属和注入故障。
type memoryJournal struct {
	mu        sync.Mutex
	since     map[int]time.Time
	pos       map[int]uint64
	holder    map[int]uuid.UUID
	rev       map[int]int64
	rows      map[Record]*openRow
	members   map[uuid.UUID]time.Time
	fail      error
	history   []uint64
	regressed bool
	commits   chan struct{} // 非空时每次提交先等待一个信号
	peak      int           // 同一分区同时未决的最大条数
}

func newJournal(t *testing.T, e *env, partitions int) *memoryJournal {
	t.Helper()
	j := &memoryJournal{
		since: map[int]time.Time{}, pos: map[int]uint64{}, holder: map[int]uuid.UUID{}, rev: map[int]int64{},
		rows: map[Record]*openRow{}, members: map[uuid.UUID]time.Time{},
	}
	for p := range partitions {
		b, err := e.log.Bounds(t.Context(), mq.StreamTelemetry, p)
		require.NoError(t, err)
		j.since[p], j.pos[p] = b.Created.Truncate(time.Microsecond), 0
	}
	require.NoError(t, e.state.AddReader(t.Context(), reader, partitions))
	return j
}

func (j *memoryJournal) Beat(_ context.Context, _ string, owner uuid.UUID) (int, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.fail != nil {
		return 0, j.fail
	}
	j.members[owner] = time.Now()
	live := 0
	for _, at := range j.members {
		if time.Since(at) < 3*time.Second {
			live++
		}
	}
	return live, nil
}

func (j *memoryJournal) Claim(_ context.Context, name string, p int, owner uuid.UUID) (*Claim, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, ok := j.pos[p]; !ok {
		return nil, ErrUnregistered
	}
	if h := j.holder[p]; j.fail != nil || h != uuid.Nil && h != owner {
		return nil, j.fail
	}
	j.holder[p] = owner
	j.rev[p]++
	return &Claim{
		Reader: name, Partition: p, Owner: owner, Revision: j.rev[p], Position: j.pos[p], StreamSince: j.since[p],
	}, nil
}

func (j *memoryJournal) Commit(ctx context.Context, c *Claim, at uint64, open []Open) error {
	j.mu.Lock()
	wait := j.commits
	j.mu.Unlock()
	if wait != nil {
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.fail != nil {
		return j.fail
	}
	if j.holder[c.Partition] != c.Owner || j.rev[c.Partition] != c.Revision {
		return ErrFenced
	}
	j.regressed = j.regressed || at < j.pos[c.Partition]
	j.pos[c.Partition] = at
	j.history = append(j.history, at)
	for _, o := range open {
		key := Record{Reader: c.Reader, Partition: c.Partition, Frame: o.Frame}
		row := j.rows[key]
		if row == nil {
			row = &openRow{state: "trying"}
			j.rows[key] = row
		}
		if row.state == "trying" {
			row.state, row.open = "open", o
		}
	}
	j.peak = max(j.peak, j.unresolved(c.Partition))
	return nil
}

// unresolved 须在持有 mu 时调用。
func (j *memoryJournal) unresolved(p int) (n int) {
	for r, row := range j.rows {
		if r.Partition == p && row.state == "open" {
			n++
		}
	}
	return n
}

func (j *memoryJournal) Unresolved(_ context.Context, _ string, p int) (int, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.unresolved(p), j.fail
}

func (j *memoryJournal) Release(_ context.Context, c *Claim) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.holder[c.Partition] == c.Owner && j.rev[c.Partition] == c.Revision {
		j.holder[c.Partition] = uuid.Nil
	}
	return j.fail
}

func (j *memoryJournal) Begin(_ context.Context, r Record) (Attempt, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	row := j.rows[r]
	if row == nil {
		row = &openRow{state: "trying"}
		j.rows[r] = row
	}
	row.attempts++
	return Attempt{Count: row.attempts, Closed: row.state == "closed"}, j.fail
}

func (j *memoryJournal) Refund(_ context.Context, r Record) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.rows[r].attempts--
	return nil
}

func (j *memoryJournal) Close(_ context.Context, r Record) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.rows[r] == nil {
		j.rows[r] = &openRow{}
	}
	j.rows[r].state = "closed"
	return nil
}

func (j *memoryJournal) Strays(context.Context, string, time.Duration, int) ([]Stray, error) {
	return nil, nil
}
func (j *memoryJournal) Sweep(context.Context, string, time.Duration) error { return nil }
func (j *memoryJournal) Opened(context.Context, string) (int64, time.Time, error) {
	return 0, time.Time{}, nil
}

func (j *memoryJournal) position(p int) uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.pos[p]
}

func (j *memoryJournal) state(frame uint64) (string, int) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if row := j.rows[Record{Reader: reader, Frame: frame}]; row != nil {
		return row.state, row.attempts
	}
	return "", 0
}

// steal 模拟租约到期后由其他副本接管，旧副本仍在运行。
func (j *memoryJournal) steal(p int, owner uuid.UUID) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.holder[p] = owner
	j.rev[p]++
}

func (j *memoryJournal) setFail(err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.fail = err
}

// sink 记录处理过的记录。reject 决定哪些记录写不成功，down 模拟依赖整体故障。
type sink struct {
	mu        sync.Mutex
	stored    map[string]int
	lost      [][2]uint64
	corrupt   []uint64
	reject    func(string) bool
	invalid   func(string) bool // 在 reject 之中，重试也不会成功的记录
	down      error
	abandon   error // 登记缺口时返回的错误
	calls     int
	retries   int
	abandoned []string
	journal   *memoryJournal
	hold      chan struct{}
}

func text(r *eventv1.TelemetryRecord) string {
	var ev eventv1.DeviceEvent
	if proto.Unmarshal(r.GetEvent(), &ev) != nil {
		return ""
	}
	return ev.GetEvent().GetEventId()
}

func (s *sink) Handle(ctx context.Context, _ int, frames []Frame) ([][]Failure, error) {
	s.mu.Lock()
	hold := s.hold
	s.mu.Unlock()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.down != nil {
		return nil, s.down
	}
	out := make([][]Failure, len(frames))
	for i, f := range frames {
		if f.Corrupt {
			s.corrupt = append(s.corrupt, f.Sequence)
			continue
		}
		for k, r := range f.GetRecords() {
			name := text(r)
			if s.reject != nil && s.reject(name) {
				id, err := ParseIdentity(r.GetEvent())
				if err != nil {
					return nil, err
				}
				out[i] = append(out[i], Failure{
					Index: k, TenantID: id.TenantID, Permanent: s.invalid != nil && s.invalid(name),
				})
				continue
			}
			s.stored[name]++
		}
	}
	return out, nil
}

func (s *sink) Lost(_ context.Context, _ int, from, to uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lost = append(s.lost, [2]uint64{from, to})
	return nil
}

func (s *sink) Retry(_ context.Context, r *Retry) ([]int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retries++
	if s.down != nil {
		return nil, s.down
	}
	var failed []int
	for i, item := range r.Items {
		if name := text(item.GetRecord()); s.reject != nil && s.reject(name) {
			failed = append(failed, i)
		} else {
			s.stored[name]++
		}
	}
	return failed, nil
}

func (s *sink) Abandon(_ context.Context, _ *Retry, items []*eventv1.TelemetryRetryItem) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.abandon != nil {
		return s.abandon
	}
	for _, item := range items {
		s.abandoned = append(s.abandoned, text(item.GetRecord()))
	}
	return nil
}

func (s *sink) Replayed(context.Context, *Retry) error { return nil }

func (s *sink) given() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.abandoned)
}

func (s *sink) set(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn()
}

func (s *sink) names() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.stored))
	for name := range s.stored {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

func deviceIn(partition, partitions int) uuid.UUID {
	for {
		if id := idgen.New(); mq.Partition(id, partitions) == partition {
			return id
		}
	}
}

func record(t *testing.T, name string, seq int64, index int32) *eventv1.TelemetryRecord {
	t.Helper()
	body, err := proto.Marshal(&eventv1.DeviceEvent{
		Mid: idgen.NewString(), Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT, TenantId: idgen.NewString(),
		ProductId: idgen.NewString(), DeviceId: deviceIn(0, 1).String(), EventTime: timestamppb.Now(),
		ReceiveTime: timestamppb.Now(),
		Payload:     &eventv1.DeviceEvent_Event{Event: &eventv1.EventReport{EventId: name}},
	})
	require.NoError(t, err)
	return &eventv1.TelemetryRecord{Event: body, Sequence: seq, Index: index}
}

// fill 写入 n 帧，每帧两条记录，名称为 <序号>a 与 <序号>b。
func (e *env) fill(t *testing.T, p, n int) []string {
	t.Helper()
	tail, err := e.log.Tail(t.Context(), p)
	require.NoError(t, err)
	names := make([]string, 0, 2*n)
	for range n {
		seq := int64(tail.Sequence) + 1
		a, b := fmt.Sprintf("%03da", seq), fmt.Sprintf("%03db", seq)
		tail, err = e.log.Append(t.Context(), p, tail, &eventv1.TelemetryFrame{
			Through: at(seq, 1, true).proto(),
			Records: []*eventv1.TelemetryRecord{record(t, a, seq, 0), record(t, b, seq, 1)},
		})
		require.NoError(t, err)
		names = append(names, a, b)
	}
	return names
}

type running struct {
	*Reader
	cancel context.CancelFunc
	done   chan struct{}
}

func (r *running) stop() { r.cancel(); <-r.done }

func run(t *testing.T, component interface{ Run(context.Context) error }) (cancel context.CancelFunc, done chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done = make(chan struct{})
	go func() {
		defer close(done)
		assert.NoError(t, component.Run(ctx))
	}()
	t.Cleanup(func() { cancel(); <-done })
	return cancel, done
}

func startReader(t *testing.T, e *env, j *memoryJournal, s *sink, opts ReaderOptions) *running {
	t.Helper()
	opts.Name, opts.Owner = reader, idgen.New()
	r := NewReader(e.log, e.state, j, s, e.diversion(s), opts)
	cancel, done := run(t, r)
	return &running{Reader: r, cancel: cancel, done: done}
}

func (e *env) diversion(a Abandoner) *Diversion {
	return &Diversion{Diverter: NewDiverter(e.conn, e.log, "test"), Abandoner: a}
}

func newSink(j *memoryJournal) *sink { return &sink{stored: map[string]int{}, journal: j} }

const patience = 20 * time.Second

func eventually(t *testing.T, what string, fn func() bool) {
	t.Helper()
	require.Eventually(t, fn, patience, 10*time.Millisecond, what)
}

func TestReaderCommitsAfterHandling(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	s := newSink(j)
	names := e.fill(t, 0, 5)
	hold := make(chan struct{})
	s.hold = hold
	r := startReader(t, e, j, s, ReaderOptions{MaxFrames: 2})
	select {
	case <-r.Ready():
	case <-time.After(patience):
		t.Fatal("读者没有就绪")
	}
	// 处理完成之前，续租不会推进位置（模型 Reader 的 early）。
	require.Never(t, func() bool { return j.position(0) != 0 }, 1500*time.Millisecond, 50*time.Millisecond)
	s.set(func() { s.hold = nil })
	close(hold)
	eventually(t, "位置到达末尾", func() bool { return j.position(0) == 5 })
	require.Equal(t, names, s.names())
	more := e.fill(t, 0, 1)
	r.stop()
	// 停止前没有读到的帧留给下一个副本。
	next := startReader(t, e, j, s, ReaderOptions{})
	eventually(t, "接管后读完", func() bool { return j.position(0) == 6 })
	require.Equal(t, append(names, more...), s.names())
	eventually(t, "更新裁剪位置", func() bool {
		got, err := e.state.ReaderPosition(t.Context(), reader, 0)
		return err == nil && got.Sequence == 6
	})
	next.stop()
	require.False(t, j.regressed)
}

func TestReaderStopsWhenFenced(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	s := newSink(j)
	e.fill(t, 0, 3)
	startReader(t, e, j, s, ReaderOptions{})
	eventually(t, "读完", func() bool { return j.position(0) == 3 })
	// 接管者处理完后续的帧并裁剪。旧副本不能把位置退回，也不能把裁剪误判为丢失（模型的 stale 与 confirm）。
	j.steal(0, idgen.New())
	e.fill(t, 0, 3)
	j.mu.Lock()
	j.pos[0] = 6
	j.mu.Unlock()
	require.NoError(t, e.log.purge(t.Context(), mq.StreamTelemetry, 0, 5, 6))
	require.Never(t, func() bool { return j.position(0) != 6 }, 2500*time.Millisecond, 50*time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Empty(t, s.lost)
	require.False(t, j.regressed)
}

// 接管者先处理并裁剪，旧副本随后才读到缺口。这时还没有轮到周期提交，只能在登记缺口前核对归属。
func TestReaderConfirmsBeforeReportingLoss(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	s := newSink(j)
	owner := idgen.New()
	r := NewReader(e.log, e.state, j, s, e.diversion(s), ReaderOptions{Name: reader, Owner: owner})
	claim, err := j.Claim(t.Context(), reader, 0, owner)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	old := &session{reader: r, claim: claim, cancel: cancel, wake: make(chan struct{}, 1), logger: r.opts.Logger}
	gap := &GapError{Want: 1, Got: 3}

	j.steal(0, idgen.New())
	require.ErrorIs(t, old.lost(ctx, gap), ErrFenced)
	require.ErrorIs(t, ctx.Err(), context.Canceled, "失去归属后立即停止")
	require.Empty(t, s.lost)
}

func TestReaderReportsRealLoss(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	s := newSink(j)
	e.fill(t, 0, 5)
	require.NoError(t, e.log.purge(t.Context(), mq.StreamTelemetry, 0, 3, 5))
	startReader(t, e, j, s, ReaderOptions{})
	eventually(t, "越过缺口", func() bool { return j.position(0) == 5 })
	require.Equal(t, []string{"004a", "004b", "005a", "005b"}, s.names())
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, [][2]uint64{{1, 3}}, s.lost)
}

func TestReaderRefusesRebuiltLog(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		position uint64
		since    time.Duration
	}{
		"末尾小于已保存的位置":   {position: 4},
		"重建后的序号已超过原位置": {position: 2, since: -time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, 1)
			j := newJournal(t, e, 1)
			j.pos[0], j.since[0] = tc.position, j.since[0].Add(tc.since)
			s := newSink(j)
			e.fill(t, 0, 3)
			startReader(t, e, j, s, ReaderOptions{})
			require.Never(t, func() bool { return len(s.names()) > 0 }, 1500*time.Millisecond, 50*time.Millisecond)
			require.Equal(t, tc.position, j.position(0))
		})
	}
}

func TestReaderWaitsForDependency(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	s := newSink(j)
	s.down = errors.New("依赖故障")
	names := e.fill(t, 0, 3)
	startReader(t, e, j, s, ReaderOptions{})
	eventually(t, "反复重试同一批", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.calls >= 3
	})
	require.Zero(t, j.position(0), "依赖故障时不推进位置")
	b, err := e.conn.JetStream().Stream(t.Context(), mq.StreamTelemetryRetry)
	require.NoError(t, err)
	require.Zero(t, b.CachedInfo().State.LastSeq, "依赖故障不转存")
	s.set(func() { s.down = nil })
	eventually(t, "恢复后读完", func() bool { return j.position(0) == 3 })
	require.Equal(t, names, s.names())
}

func (e *env) retrier(t *testing.T, j *memoryJournal, s *sink) *Retrier {
	t.Helper()
	require.NoError(t, mq.EnsureStreams(t.Context(), e.conn.JetStream(), mq.DLQStream(mq.StreamOptions{})))
	return &Retrier{
		Reader: reader, Log: e.log, Journal: j, Handler: s, Divert: NewDiverter(e.conn, e.log, "test"),
		Abandoner: s, Metrics: NewMetrics(nil),
	}
}

func (e *env) consume(t *testing.T, r *Retrier) context.CancelFunc {
	t.Helper()
	c, err := mq.NewConsumer(e.conn, r.Spec())
	require.NoError(t, err)
	cancel, done := run(t, c)
	return func() { cancel(); <-done }
}

func TestReaderDivertsSingleFailure(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	s := newSink(j)
	s.reject = func(name string) bool { return name == "002b" }
	e.fill(t, 0, 4)
	startReader(t, e, j, s, ReaderOptions{})
	eventually(t, "主流程继续", func() bool { return j.position(0) == 4 })
	state, _ := j.state(2)
	require.Equal(t, "open", state)
	require.NotContains(t, s.names(), "002b")
	require.Contains(t, s.names(), "002a")
	// 恢复后由重试补写并关闭未决。
	s.set(func() { s.reject = nil })
	e.consume(t, e.retrier(t, j, s))
	eventually(t, "关闭未决", func() bool { state, _ := j.state(2); return state == "closed" })
	require.Contains(t, s.names(), "002b")
	// 重复转存返回原序号，已有结论后再次登记不会重新打开（模型的 stay）。
	j.steal(0, uuid.Nil)
	require.NoError(t, j.Commit(t.Context(), &Claim{Reader: reader, Owner: uuid.Nil, Revision: j.rev[0]}, 4, []Open{{Frame: 2}}))
	state, _ = j.state(2)
	require.Equal(t, "closed", state)
}

func TestRetryExhaustionClosesOpen(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	s := newSink(j)
	s.reject = func(name string) bool { return name == "001a" || name == "001b" }
	e.fill(t, 0, 1)
	startReader(t, e, j, s, ReaderOptions{})
	eventually(t, "登记未决", func() bool { state, _ := j.state(1); return state == "open" })
	// 之前的尝试都使进程退出，没有留下结果。再次投递时只收尾，不再尝试写入（模型的 attempts）。
	j.mu.Lock()
	j.rows[Record{Reader: reader, Frame: 1}].attempts = MaxAttempts
	j.mu.Unlock()
	s.set(func() { s.reject = nil })
	e.consume(t, e.retrier(t, j, s))
	eventually(t, "关闭未决", func() bool { state, _ := j.state(1); return state == "closed" })
	s.mu.Lock()
	require.Equal(t, []string{"001a", "001b"}, s.abandoned)
	require.Empty(t, s.stored, "用尽次数后不能再尝试写入")
	s.mu.Unlock()
	dlq, err := e.conn.JetStream().Stream(t.Context(), mq.StreamDLQ)
	require.NoError(t, err)
	info, err := dlq.Info(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 2, info.State.Msgs, "同一帧的两条死信都要保存")
	for i := range uint64(2) {
		m, err := dlq.GetMsg(t.Context(), i+1)
		require.NoError(t, err)
		require.Equal(t, "dlq.test."+reader, m.Subject)
		require.Equal(t, fmt.Sprint(i), m.Header.Get(mq.HeaderDLQIndex))
		require.Equal(t, "TELEMETRY_0", m.Header.Get(mq.HeaderDLQStream))
		require.Equal(t, mq.CETypeEventReported, m.Header.Get(mq.HeaderType))
		require.NotEmpty(t, m.Header.Get(mq.HeaderTenant))
	}
}

func TestRetryRefundsDependencyFailure(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	s := newSink(j)
	s.reject = func(name string) bool { return name == "001a" }
	e.fill(t, 0, 1)
	startReader(t, e, j, s, ReaderOptions{})
	eventually(t, "登记未决", func() bool { state, _ := j.state(1); return state == "open" })
	s.set(func() { s.down = errors.New("依赖故障") })
	stop := e.consume(t, e.retrier(t, j, s))
	eventually(t, "归还次数", func() bool {
		s.mu.Lock()
		tried := s.retries > 0
		s.mu.Unlock()
		_, n := j.state(1)
		return tried && n == 0
	})
	stop()
	state, n := j.state(1)
	require.Equal(t, "open", state)
	require.Zero(t, n)
}

func TestReaderBalancesPartitions(t *testing.T) {
	t.Parallel()
	const partitions = 4
	e := newEnv(t, partitions)
	j := newJournal(t, e, partitions)
	s := newSink(j)
	first := startReader(t, e, j, s, ReaderOptions{})
	count := func(owner uuid.UUID) int {
		j.mu.Lock()
		defer j.mu.Unlock()
		n := 0
		for _, h := range j.holder {
			if h == owner {
				n++
			}
		}
		return n
	}
	eventually(t, "独占全部分区", func() bool { return count(first.opts.Owner) == partitions })
	eventually(t, "没有数据时也标记为已有读者处理", func() bool {
		for p := range partitions {
			if at, err := e.state.ReaderPosition(t.Context(), reader, p); err != nil || !at.Served {
				return false
			}
		}
		return true
	})
	second := startReader(t, e, j, s, ReaderOptions{})
	eventually(t, "均分", func() bool { return count(first.opts.Owner) == 2 && count(second.opts.Owner) == 2 })
	first.stop()
	require.Zero(t, count(first.opts.Owner), "正常退出立即让出")
	eventually(t, "接管全部", func() bool { return count(second.opts.Owner) == partitions })
}

func TestReaderJournalOutage(t *testing.T) {
	t.Parallel()
	for name, keep := range map[string]bool{"暂停": false, "继续处理": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, 1)
			j := newJournal(t, e, 1)
			s := newSink(j)
			s.reject = func(name string) bool { return name == "002b" }
			e.fill(t, 0, 1)
			startReader(t, e, j, s, ReaderOptions{KeepWithoutJournal: keep})
			eventually(t, "读完首帧", func() bool { return j.position(0) == 1 })
			j.setFail(errors.New("数据库不可用"))
			// 等租约过半，让多数读者停下。
			timer := time.NewTimer(LeaseTTL/2 + time.Second)
			defer timer.Stop()
			<-timer.C
			e.fill(t, 0, 2)
			if keep {
				eventually(t, "不依赖数据库的读者继续，单条失败也不停住", func() bool { return slices.Contains(s.names(), "003a") })
			} else {
				require.Never(t, func() bool { return slices.Contains(s.names(), "002a") }, time.Second, 50*time.Millisecond)
			}
			require.EqualValues(t, 1, j.position(0))
			j.setFail(nil)
			eventually(t, "恢复后提交", func() bool { return j.position(0) == 3 })
		})
	}
}

func TestTrimCoversEveryReader(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	ctx := t.Context()
	tr := NewTrimmer(e.log, e.state, nil)
	require.ErrorIs(t, tr.RunOnce(ctx), ErrUnregistered, "没有名单时不裁剪")
	newJournal(t, e, 1)
	require.NoError(t, e.state.AddReader(ctx, "slow", 1))
	e.fill(t, 0, 5)
	pos, err := e.state.ReaderPosition(ctx, reader, 0)
	require.NoError(t, err)
	_, err = e.state.SaveReaderPosition(ctx, reader, 0, 5, pos.Revision)
	require.NoError(t, err)
	first := func(kind string) uint64 {
		b, err := e.log.Bounds(ctx, kind, 0)
		require.NoError(t, err)
		return b.First
	}
	require.NoError(t, tr.RunOnce(ctx))
	require.EqualValues(t, 1, first(mq.StreamTelemetry), "慢读者没有读过的帧不能裁掉（模型的 age 与 Roster）")
	pos, err = e.state.ReaderPosition(ctx, "slow", 0)
	require.NoError(t, err)
	_, err = e.state.SaveReaderPosition(ctx, "slow", 0, 5, pos.Revision)
	require.NoError(t, err)
	require.NoError(t, tr.RunOnce(ctx))
	require.EqualValues(t, 5, first(mq.StreamTelemetry), "始终保留末帧")
	tail, err := e.log.Tail(ctx, 0)
	require.NoError(t, err)
	require.EqualValues(t, 5, tail.Sequence)
	// 停用的读者移出名单后不再阻止裁剪。
	e.fill(t, 0, 1)
	require.NoError(t, e.state.RemoveReader(ctx, "slow"))
	require.NoError(t, tr.RunOnce(ctx))
}

func TestTrimRawKeepsPartialFrame(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	ctx := t.Context()
	newJournal(t, e, 1)
	b := mq.NewBuilder("connector", nil, nil)
	for range 3 {
		msg, err := BuildUplink(ctx, b, idgen.New(), 0, []*eventv1.UplinkFrameEntry{{Envelope: []byte("a")}})
		require.NoError(t, err)
		_, err = e.conn.JetStream().PublishMsg(ctx, msg)
		require.NoError(t, err)
	}
	tr := NewTrimmer(e.log, e.state, nil)
	first := func() uint64 {
		require.NoError(t, tr.RunOnce(ctx))
		got, err := e.log.Bounds(ctx, mq.StreamTelemetryRaw, 0)
		require.NoError(t, err)
		return got.First
	}
	require.EqualValues(t, 1, first())
	mark, err := e.state.SaveSourcePosition(ctx, 0, at(2, 3, false), 0)
	require.NoError(t, err)
	require.EqualValues(t, 2, first(), "只处理了一部分的帧要保留（模型 Commit 的 partial）")
	_, err = e.state.SaveSourcePosition(ctx, 0, at(3, 0, true), mark.Revision)
	require.NoError(t, err)
	require.EqualValues(t, 4, first())
}

func TestOwnersShareAndRecover(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 4)
	ctx := t.Context()
	clk := clock.NewFake(time.Now())
	a, b := NewOwners(e.state, clk, "a", 4), NewOwners(e.state, clk, "b", 4)
	var released []int
	release := func(p int) { released = append(released, p) }
	held, err := a.Renew(ctx, release)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2, 3}, held)
	held, err = b.Renew(ctx, release)
	require.NoError(t, err)
	require.Empty(t, held, "让出之前不能抢占")
	held, err = a.Renew(ctx, release)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, held)
	require.Equal(t, []int{3, 2}, released)
	held, err = b.Renew(ctx, release)
	require.NoError(t, err)
	require.Equal(t, []int{2, 3}, held)
	// b 停止心跳后由 a 接管。
	_, err = a.Renew(ctx, release)
	require.NoError(t, err)
	clk.Advance(LeaseTTL)
	held, err = a.Renew(ctx, release)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2, 3}, held)
	require.NoError(t, a.Leave(ctx))
	held, err = b.Renew(ctx, release)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2, 3}, held)
}

// 定时提交与丢失核对同时进行时，同一批未决只能登记一次，也不能越界截断。
func TestReaderSerializesCommits(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	j.commits = make(chan struct{})
	s := newSink(j)
	s.reject = func(name string) bool { return name == "001a" }
	e.fill(t, 0, 4)
	stream, err := e.conn.JetStream().Stream(t.Context(), mq.PartitionStreamName(mq.StreamTelemetry, 0))
	require.NoError(t, err)
	for _, seq := range []uint64{2, 3} {
		require.NoError(t, stream.DeleteMsg(t.Context(), seq))
	}
	startReader(t, e, j, s, ReaderOptions{})
	// 转存唤醒的提交和发现缺口后的提交都在等待时才放行。
	eventually(t, "转存首帧", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.calls > 0
	})
	go func() {
		for {
			select {
			case j.commits <- struct{}{}:
			case <-t.Context().Done():
				return
			}
		}
	}()
	eventually(t, "越过缺口", func() bool { return j.position(0) == 4 })
	state, _ := j.state(1)
	require.Equal(t, "open", state)
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, [][2]uint64{{2, 3}}, s.lost)
}

// 确定不能成功的记录直接转入死信，不占用重试名额。同一帧中其余失败的记录照常重试。
func TestReaderDiscardsPermanentFailure(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	s := newSink(j)
	s.reject = func(name string) bool { return name == "001a" || name == "002a" || name == "002b" }
	s.invalid = func(name string) bool { return name != "002b" }
	r := e.retrier(t, j, s)
	e.fill(t, 0, 3)
	startReader(t, e, j, s, ReaderOptions{})
	eventually(t, "主流程继续", func() bool { return j.position(0) == 3 })
	require.Equal(t, []string{"001a", "002a"}, s.given())
	state, _ := j.state(1)
	require.Empty(t, state, "没有转存，不登记未决")
	state, _ = j.state(2)
	require.Equal(t, "open", state)
	s.set(func() { s.reject = nil })
	e.consume(t, r)
	eventually(t, "重试成功", func() bool { return slices.Contains(s.names(), "002b") })
	require.Equal(t, []string{"001a", "002a"}, s.given())
}

// 一个分区持续失败时，未决数有上限，其他分区的记录仍能及时重试。
func TestReaderLimitsUnresolved(t *testing.T) {
	t.Parallel()
	const partitions = 64
	require.Equal(t, 4, OpenLimit(partitions))
	require.Equal(t, 1, OpenLimit(512))
	require.Equal(t, 512, RetryPending(512))
	e := newEnv(t, partitions)
	j := newJournal(t, e, partitions)
	s := newSink(j)
	s.reject = func(string) bool { return true }
	r := e.retrier(t, j, s)
	e.fill(t, 0, 40)
	startReader(t, e, j, s, ReaderOptions{MaxFrames: 3})
	eventually(t, "主流程不停", func() bool { return j.position(0) == 40 })
	require.Len(t, s.given(), 2*(40-OpenLimit(partitions)), "超过上限的直接转入死信")
	j.mu.Lock()
	require.Equal(t, OpenLimit(partitions), j.peak)
	j.mu.Unlock()
	// 分区 0 的未决仍在重试，分区 1 的记录很快有结论。
	e.consume(t, r)
	e.fill(t, 1, 1)
	eventually(t, "分区 1 转存", func() bool { return j.position(1) == 1 })
	s.set(func() { s.reject = func(name string) bool { return name != "001a" && name != "001b" } })
	eventually(t, "分区 1 重试成功", func() bool {
		j.mu.Lock()
		defer j.mu.Unlock()
		row := j.rows[Record{Reader: reader, Partition: 1, Frame: 1}]
		return row != nil && row.state == "closed"
	})
}

// 登记缺口失败时归还次数，已写成功的记录不会在重投时一起转入死信。
func TestRetryRefundsFailedAbandon(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	s := newSink(j)
	s.reject = func(string) bool { return true }
	e.fill(t, 0, 1)
	startReader(t, e, j, s, ReaderOptions{})
	eventually(t, "登记未决", func() bool { state, _ := j.state(1); return state == "open" })
	j.mu.Lock()
	j.rows[Record{Reader: reader, Frame: 1}].attempts = MaxAttempts - 1
	j.mu.Unlock()
	s.set(func() {
		s.reject, s.abandon = func(name string) bool { return name == "001a" }, errors.New("数据库不可用")
	})
	e.consume(t, e.retrier(t, j, s))
	eventually(t, "多次收尾失败", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.retries >= 2
	})
	s.set(func() { s.abandon = nil })
	eventually(t, "关闭未决", func() bool { state, _ := j.state(1); return state == "closed" })
	require.Equal(t, []string{"001a"}, s.given())
}

// 一个分区的处理器 panic 时，只有该分区停止前进。
func TestReaderContainsPanic(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 2)
	j := newJournal(t, e, 2)
	s := newSink(j)
	var broken atomic.Bool
	broken.Store(true)
	h := &panicking{sink: s, on: &broken}
	r := NewReader(e.log, e.state, j, h, e.diversion(s), ReaderOptions{Name: reader, Owner: idgen.New()})
	e.fill(t, 0, 1)
	e.fill(t, 1, 1)
	run(t, r)
	eventually(t, "其他分区继续", func() bool { return j.position(1) == 1 })
	require.Zero(t, j.position(0))
	broken.Store(false)
	eventually(t, "恢复后从同一帧继续", func() bool { return j.position(0) == 1 })
}

type panicking struct {
	*sink
	on *atomic.Bool
}

func (p *panicking) Handle(ctx context.Context, partition int, frames []Frame) ([][]Failure, error) {
	if partition == 0 && p.on.Load() {
		panic("缺陷")
	}
	return p.sink.Handle(ctx, partition, frames)
}

// holding 把 blocked 所在的帧留在内存中，其余记录照常写入。
type holding struct {
	*sink
	mu      sync.Mutex
	blocked string
	held    uint64
}

func (h *holding) Handle(ctx context.Context, partition int, frames []Frame) ([][]Failure, error) {
	h.mu.Lock()
	for i := range frames {
		for _, r := range frames[i].GetRecords() {
			if h.blocked != "" && text(r) == h.blocked {
				h.held = frames[i].Sequence
			}
		}
	}
	h.mu.Unlock()
	return h.sink.Handle(ctx, partition, frames)
}

func (h *holding) Settle(context.Context, int) (uint64, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.blocked == "" {
		h.held = 0
	}
	return h.held, nil
}

// gauge 返回只有一条序列的指标，没有时返回 -1。
func gauge(reg *prometheus.Registry, name string) float64 {
	families, err := reg.Gather()
	if err != nil {
		return -1
	}
	for _, f := range families {
		if f.GetName() == name && len(f.GetMetric()) == 1 {
			return f.GetMetric()[0].GetGauge().GetValue()
		}
	}
	return -1
}

// 保留记录的读者继续读取后面的帧，提交的位置停在最早一条之前。接管者从那里重读。
func TestReaderHoldsPosition(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	h := &holding{sink: newSink(j), blocked: "003a"}
	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	start := func() (context.CancelFunc, chan struct{}) {
		return run(t, NewReader(e.log, e.state, j, h, nil, ReaderOptions{
			Name: reader, Owner: idgen.New(), MaxFrames: 2, Metrics: metrics,
		}))
	}
	e.fill(t, 0, 6)
	stop, done := start()
	eventually(t, "后面的帧继续处理", func() bool { return slices.Contains(h.names(), "006b") })
	eventually(t, "提交到保留的帧之前", func() bool { return j.position(0) == 2 })
	eventually(t, "位置停住时显示落后，读取完毕也不归零", func() bool {
		return gauge(reg, "iot_telemetry_reader_lag_frames") == 4 && gauge(reg, "iot_telemetry_reader_lag_seconds") > 1
	})
	stop()
	<-done
	require.EqualValues(t, 2, j.position(0), "退出时也不能越过")
	h.set(func() { clear(h.stored) })
	start()
	eventually(t, "接管者重读", func() bool { return slices.Contains(h.names(), "006b") })
	require.Equal(t, "003a", h.names()[0])
	h.mu.Lock()
	h.blocked = ""
	h.mu.Unlock()
	eventually(t, "空闲时也能释放", func() bool { return j.position(0) == 6 })
	eventually(t, "追平后归零", func() bool {
		return gauge(reg, "iot_telemetry_reader_lag_frames") == 0 && gauge(reg, "iot_telemetry_reader_lag_seconds") == 0
	})
	j.mu.Lock()
	defer j.mu.Unlock()
	require.False(t, j.regressed)
}

// 不转存的读者只接受死信重放。
func TestRetrierRejectsDivertWithoutAbandoner(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	s := newSink(j)
	r := e.retrier(t, j, s)
	r.Abandoner = nil
	item := &eventv1.TelemetryRetryItem{Record: record(t, "x", 1, 0)}
	publish := func(replay int) {
		msg, err := e.log.BuildRetry(t.Context(), reader, 0, 1, replay, []*eventv1.TelemetryRetryItem{item})
		require.NoError(t, err)
		_, err = e.conn.JetStream().PublishMsg(t.Context(), msg)
		require.NoError(t, err)
	}
	publish(0)
	publish(1)
	e.consume(t, r)
	eventually(t, "接受重放", func() bool { return len(s.names()) == 1 })
	eventually(t, "拒绝转存", func() bool {
		stream, err := e.conn.JetStream().Stream(context.Background(), mq.StreamDLQ)
		return err == nil && stream.CachedInfo().State.Msgs == 1
	})
	require.Equal(t, 1, s.stored["x"])
}

// 一个分区的身份矛盾只影响它自己的标准化日志，其他日志照常裁剪。
func TestTrimIsolatesPartitions(t *testing.T) {
	t.Parallel()
	const partitions = 16
	e := newEnv(t, partitions)
	ctx := t.Context()
	newJournal(t, e, partitions)
	b := mq.NewBuilder("connector", nil, nil)
	for p := range partitions {
		e.fill(t, p, 3)
		for range 2 {
			msg, err := BuildUplink(ctx, b, idgen.New(), p, []*eventv1.UplinkFrameEntry{{Envelope: []byte("a")}})
			require.NoError(t, err)
			_, err = e.conn.JetStream().PublishMsg(ctx, msg)
			require.NoError(t, err)
		}
		_, err := e.state.SaveSourcePosition(ctx, p, at(2, 0, true), 0)
		require.NoError(t, err)
		pos, err := e.state.ReaderPosition(ctx, reader, p)
		require.NoError(t, err)
		seq := uint64(3)
		if p == 0 {
			seq = 9 // 超过末尾，说明日志被重建
		}
		_, err = e.state.SaveReaderPosition(ctx, reader, p, seq, pos.Revision)
		require.NoError(t, err)
	}
	require.ErrorIs(t, NewTrimmer(e.log, e.state, nil).RunOnce(ctx), ErrLost)
	for p := range partitions {
		raw, err := e.log.Bounds(ctx, mq.StreamTelemetryRaw, p)
		require.NoError(t, err)
		require.EqualValues(t, 3, raw.First, "原始日志 %d", p)
		standard, err := e.log.Bounds(ctx, mq.StreamTelemetry, p)
		require.NoError(t, err)
		want := uint64(3)
		if p == 0 {
			want = 1
		}
		require.Equal(t, want, standard.First, "标准化日志 %d", p)
	}
}

// 空闲的读者也要定期更新位置副本，否则打开开关时会被当作已经停止。
func TestReaderRefreshesIdlePosition(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	j := newJournal(t, e, 1)
	startReader(t, e, j, newSink(j), ReaderOptions{})
	var first time.Time
	eventually(t, "首次更新", func() bool {
		at, err := e.state.ReaderPosition(context.Background(), reader, 0)
		first = at.Written
		return err == nil && at.Served
	})
	eventually(t, "空闲时再次更新", func() bool {
		at, err := e.state.ReaderPosition(context.Background(), reader, 0)
		return err == nil && at.Written.Sub(first) >= refreshInterval/2
	})
}
