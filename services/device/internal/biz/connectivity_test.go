package biz_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// countMetrics 记录按结果计数的指标调用（状态落库与产品删除处理共用）。
type countMetrics struct {
	counts   map[string]int
	retained int64
}

func newCountMetrics() *countMetrics { return &countMetrics{counts: map[string]int{}} }

func (m *countMetrics) StatusEvent(result string, _ biz.ConnState) { m.counts[result]++ }
func (m *countMetrics) ProductDeletion(result string)              { m.counts[result]++ }
func (m *countMetrics) RetainedDevices(n int64)                    { m.retained += n }

var connStates = []biz.ConnState{biz.ConnOnline, biz.ConnSleeping, biz.ConnOffline}

func TestConnStateRank(t *testing.T) {
	assert.Equal(t, 1, biz.ConnOnline.Rank())
	assert.Equal(t, 2, biz.ConnSleeping.Rank())
	assert.Equal(t, 3, biz.ConnOffline.Rank())
	assert.Equal(t, 0, biz.ConnNone.Rank())
	assert.Equal(t, 0, biz.ConnState("unknown").Rank())
}

// TestStatusSupersedes 覆盖合并规则的全部组合（epoch 小于、等于、大于 × 已存状态 × 事件状态，第 5.3 节）。
func TestStatusSupersedes(t *testing.T) {
	for _, stored := range connStates {
		for _, incoming := range connStates {
			for _, tt := range []struct {
				epoch int64
				want  bool
			}{
				{4, false},
				{5, incoming.Rank() > stored.Rank()},
				{6, true},
			} {
				name := string(stored) + "@5_" + string(incoming) + "@" + string(rune('0'+tt.epoch))
				t.Run(name, func(t *testing.T) {
					assert.Equal(t, tt.want, biz.StatusSupersedes(5, stored, tt.epoch, incoming))
				})
			}
		}
	}
}

// TestStatusMergeOrderIndependent 验证按合并规则折叠时，任意到达顺序（含重复）都得到「最大 epoch、同 epoch 内秩最大」的状态。
func TestStatusMergeOrderIndependent(t *testing.T) {
	type ev struct {
		epoch int64
		state biz.ConnState
	}
	events := []ev{{1, biz.ConnOnline}, {1, biz.ConnOffline}, {2, biz.ConnOnline}, {2, biz.ConnSleeping}, {1, biz.ConnSleeping}}
	want := ev{2, biz.ConnSleeping}
	var permute func(prefix, rest []ev)
	permute = func(prefix, rest []ev) {
		if len(rest) == 0 {
			seq := append(append([]ev{}, prefix...), prefix[0]) // 重投第一条
			cur := seq[0]
			for _, e := range seq[1:] {
				if biz.StatusSupersedes(cur.epoch, cur.state, e.epoch, e.state) {
					cur = e
				}
			}
			assert.Equal(t, want, cur, "%v", seq)
			return
		}
		for i := range rest {
			next := append(append([]ev{}, rest[:i]...), rest[i+1:]...)
			permute(append(append([]ev{}, prefix...), rest[i]), next)
		}
	}
	permute(nil, events)
}

func validStatus() biz.StatusEvent {
	return biz.StatusEvent{
		TenantID: testTenant, DeviceID: uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d1"), State: biz.ConnOnline,
		Epoch: 3, Reason: "connect", Protocol: "mqtt", EventTime: testNow.Add(123456789 * time.Nanosecond),
	}
}

func TestStatusEventValidate(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(ev *biz.StatusEvent)
		ok     bool
	}{
		{"valid", func(*biz.StatusEvent) {}, true},
		{"sleeping_no_protocol", func(ev *biz.StatusEvent) { ev.State, ev.Protocol = biz.ConnSleeping, "" }, true},
		{"epoch_zero", func(ev *biz.StatusEvent) { ev.Epoch = 0 }, true},
		{"reason_32_bytes", func(ev *biz.StatusEvent) { ev.Reason = strings.Repeat("r", 32) }, true},
		{"protocol_16_bytes", func(ev *biz.StatusEvent) { ev.Protocol = strings.Repeat("p", 16) }, true},
		{"no_tenant", func(ev *biz.StatusEvent) { ev.TenantID = uuid.Nil }, false},
		{"no_device", func(ev *biz.StatusEvent) { ev.DeviceID = uuid.Nil }, false},
		{"unknown_state", func(ev *biz.StatusEvent) { ev.State = biz.ConnNone }, false},
		{"negative_epoch", func(ev *biz.StatusEvent) { ev.Epoch = -1 }, false},
		{"reason_33_bytes", func(ev *biz.StatusEvent) { ev.Reason = strings.Repeat("r", 33) }, false},
		{"protocol_17_bytes", func(ev *biz.StatusEvent) { ev.Protocol = strings.Repeat("p", 17) }, false},
		{"no_event_time", func(ev *biz.StatusEvent) { ev.EventTime = time.Time{} }, false},
		{"reason_with_nul", func(ev *biz.StatusEvent) { ev.Reason = "conn\x00ect" }, false},
		{"protocol_with_nul", func(ev *biz.StatusEvent) { ev.Protocol = "mq\x00tt" }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ev := validStatus()
			tt.mutate(&ev)
			err := ev.Validate()
			if tt.ok {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, biz.ErrStatusInvalid)
		})
	}
}

// connEnv 是状态落库用例的测试环境。
type connEnv struct {
	repo    *mock.MockConnectivityRepo
	metrics *countMetrics
	txCalls []string
	uc      *biz.ConnectivityUsecase
}

func newConnEnv(t *testing.T) *connEnv {
	t.Helper()
	e := &connEnv{repo: mock.NewMockConnectivityRepo(gomock.NewController(t)), metrics: newCountMetrics()}
	e.uc = biz.NewConnectivityUsecase(biz.ConnectivityDeps{
		Tx: directTx{mu: &sync.Mutex{}, calls: &e.txCalls}, Repo: e.repo, Metrics: e.metrics,
	})
	return e
}

// TestConnectivityApply 覆盖处理结果与激活时间的解耦（第 5.3、6.6 节）：激活时间为空或晚于事件时间时写入，与合并是否
// 生效无关；设备不存在或已删除时不写连接状态。
func TestConnectivityApply(t *testing.T) {
	ev := validStatus()
	at := ev.EventTime.UTC().Truncate(time.Microsecond) // 与 pgx 写入的精度一致
	earlier, later := at.Add(-time.Hour), at.Add(time.Hour)
	tests := []struct {
		name      string
		activated *time.Time
		found     bool
		applied   bool
		activate  bool
		want      string
	}{
		{"device_missing", nil, false, false, false, biz.StatusIgnored},
		{"applied_first_activation", nil, true, true, true, biz.StatusApplied},
		{"stale_still_activates", nil, true, false, true, biz.StatusStale},
		{"stale_earlier_event_moves_activation", &later, true, false, true, biz.StatusStale},
		{"applied_already_activated_earlier", &earlier, true, true, false, biz.StatusApplied},
		{"same_activation_time", &at, true, false, false, biz.StatusStale},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newConnEnv(t)
			found := map[uuid.UUID]*time.Time{}
			if tt.found {
				found[ev.DeviceID] = tt.activated
				want := ev
				want.EventTime = at
				var applied []uuid.UUID
				if tt.applied {
					applied = []uuid.UUID{ev.DeviceID}
				}
				e.repo.EXPECT().MergeConnectivity(gomock.Any(), ev.TenantID, []biz.StatusEvent{want}).Return(applied, nil)
			}
			e.repo.EXPECT().LockDevices(gomock.Any(), ev.TenantID, []uuid.UUID{ev.DeviceID}, map[uuid.UUID]time.Time{ev.DeviceID: at}).Return(found, nil)
			if tt.activate {
				e.repo.EXPECT().SetActivateTimes(gomock.Any(), ev.TenantID,
					[]biz.Activation{{DeviceID: ev.DeviceID, Time: at}}).Return(nil)
			}
			got, err := e.uc.Apply(context.Background(), ev.TenantID, []biz.StatusEvent{ev})
			require.NoError(t, err)
			assert.Equal(t, []string{tt.want}, got)
			assert.Equal(t, map[string]int{tt.want: 1}, e.metrics.counts)
			assert.Equal(t, []string{"tx"}, e.txCalls)
		})
	}
}

// memoryConnectivity 按仓储契约在内存中保存连接状态与激活时间，并检查每次调用的设备 ID 严格升序。
type memoryConnectivity struct {
	t         *testing.T
	activated map[uuid.UUID]*time.Time
	rows      map[uuid.UUID]biz.StatusEvent
}

func (m *memoryConnectivity) ascending(ids []uuid.UUID) {
	assert.True(m.t, slices.IsSortedFunc(ids, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) }))
	assert.Len(m.t, slices.Compact(slices.Clone(ids)), len(ids), "设备不重复")
}

func (m *memoryConnectivity) LockDevices(_ context.Context, _ uuid.UUID, ids []uuid.UUID, _ map[uuid.UUID]time.Time) (map[uuid.UUID]*time.Time, error) {
	m.ascending(ids)
	found := map[uuid.UUID]*time.Time{}
	for _, id := range ids {
		if at, ok := m.activated[id]; ok {
			found[id] = at
		}
	}
	return found, nil
}

func (m *memoryConnectivity) MergeConnectivity(_ context.Context, _ uuid.UUID, evs []biz.StatusEvent) ([]uuid.UUID, error) {
	var applied []uuid.UUID
	ids := make([]uuid.UUID, len(evs))
	for i, ev := range evs {
		ids[i] = ev.DeviceID
		cur, ok := m.rows[ev.DeviceID]
		if !ok || biz.StatusSupersedes(cur.Epoch, cur.State, ev.Epoch, ev.State) {
			m.rows[ev.DeviceID] = ev
			applied = append(applied, ev.DeviceID)
		}
	}
	m.ascending(ids)
	return applied, nil
}

func (m *memoryConnectivity) SetActivateTimes(_ context.Context, _ uuid.UUID, activations []biz.Activation) error {
	for _, a := range activations {
		if at := m.activated[a.DeviceID]; at == nil || at.After(a.Time) {
			m.activated[a.DeviceID] = &a.Time
		}
	}
	return nil
}

// TestConnectivityBatchEquivalence 以逐条处理为基准，验证任意到达顺序与分批方式得到相同的连接状态与激活时间；
// 单批内没有积压的旧状态时，逐条结果也相同。
func TestConnectivityBatchEquivalence(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	devices := make([]uuid.UUID, 4)
	for i := range devices {
		devices[i] = uuid.UUID{byte(rng.IntN(256)), byte(i)}
	}
	run := func(evs []biz.StatusEvent, size func() int) (*memoryConnectivity, []string) {
		repo := &memoryConnectivity{t: t, activated: map[uuid.UUID]*time.Time{}, rows: map[uuid.UUID]biz.StatusEvent{}}
		for _, id := range devices[:3] { // 最后一台不存在
			repo.activated[id] = nil
		}
		uc := biz.NewConnectivityUsecase(biz.ConnectivityDeps{
			Tx: directTx{mu: &sync.Mutex{}, calls: new([]string)}, Repo: repo, Metrics: newCountMetrics(),
		})
		var results []string
		for len(evs) > 0 {
			n := min(size(), len(evs))
			got, err := uc.Apply(t.Context(), testTenant, evs[:n])
			require.NoError(t, err)
			results, evs = append(results, got...), evs[n:]
		}
		return repo, results
	}
	for range 300 {
		evs := make([]biz.StatusEvent, 1+rng.IntN(24))
		for i := range evs {
			ev := validStatus()
			ev.DeviceID, ev.Epoch = devices[rng.IntN(len(devices))], int64(rng.IntN(3))
			ev.State = connStates[rng.IntN(len(connStates))]
			ev.EventTime = testNow.Add(time.Duration(rng.IntN(1000)) * time.Second)
			// 同一会话的同一状态只有一个事件，重投的内容相同
			ev.Reason = fmt.Sprintf("%d-%s", ev.Epoch, ev.State)
			evs[i] = ev
		}
		single, wantResults := run(evs, func() int { return 1 })
		whole, gotResults := run(evs, func() int { return len(evs) })
		assert.Equal(t, wantResults, gotResults)
		rng.Shuffle(len(evs), func(a, b int) { evs[a], evs[b] = evs[b], evs[a] })
		split, _ := run(evs, func() int { return 1 + rng.IntN(6) })
		for _, id := range devices {
			for _, got := range []*memoryConnectivity{whole, split} {
				assert.Equal(t, single.activated[id], got.activated[id])
				want, row := single.rows[id], got.rows[id]
				assert.Equal(t, []any{want.Epoch, want.State, want.Reason}, []any{row.Epoch, row.State, row.Reason})
			}
		}
	}
}

func TestConnectivityApplyFailures(t *testing.T) {
	ev := validStatus()
	errDB := errors.New("db")
	found := map[uuid.UUID]*time.Time{ev.DeviceID: nil}
	tests := []struct {
		name   string
		expect func(r *mock.MockConnectivityRepo)
	}{
		{"lock_failure", func(r *mock.MockConnectivityRepo) {
			r.EXPECT().LockDevices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errDB)
		}},
		{"merge_failure", func(r *mock.MockConnectivityRepo) {
			r.EXPECT().LockDevices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(found, nil)
			r.EXPECT().MergeConnectivity(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errDB)
		}},
		{"activate_failure", func(r *mock.MockConnectivityRepo) {
			r.EXPECT().LockDevices(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(found, nil)
			r.EXPECT().MergeConnectivity(gomock.Any(), gomock.Any(), gomock.Any()).Return([]uuid.UUID{ev.DeviceID}, nil)
			r.EXPECT().SetActivateTimes(gomock.Any(), gomock.Any(), gomock.Any()).Return(errDB)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newConnEnv(t)
			tt.expect(e.repo)
			_, err := e.uc.Apply(context.Background(), ev.TenantID, []biz.StatusEvent{ev})
			require.ErrorIs(t, err, errDB)
			assert.NotErrorIs(t, err, biz.ErrStatusInvalid, "数据库错误按暂时性错误重投")
			assert.Empty(t, e.metrics.counts, "失败时不计结果")
		})
	}
}

func TestConnectivityInvalid(t *testing.T) {
	e := newConnEnv(t)
	ev := validStatus()
	require.NoError(t, e.uc.Check(ev))
	assert.Empty(t, e.metrics.counts)
	ev.State = biz.ConnNone
	require.ErrorIs(t, e.uc.Check(ev), biz.ErrStatusInvalid)

	err := e.uc.Reject(errors.New("subject 的租户段与 ce-tenant 不一致"))
	require.ErrorIs(t, err, biz.ErrStatusInvalid)
	err = e.uc.Reject(err)
	require.ErrorIs(t, err, biz.ErrStatusInvalid)
	assert.Equal(t, 1, strings.Count(err.Error(), biz.ErrStatusInvalid.Error()), "已是非法事件错误时不重复包装")
	assert.Equal(t, map[string]int{biz.StatusInvalid: 3}, e.metrics.counts)
}
