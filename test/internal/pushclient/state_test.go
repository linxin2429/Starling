package pushclient

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
)

func TestMergeConnectivity(t *testing.T) {
	online := &pushv1.StatusUpdate{Device: "d", Epoch: 10, State: devicev1.DeviceConnectivity_STATE_ONLINE, ChangeTime: &timestamppb.Timestamp{Seconds: 10}}
	offline := &pushv1.StatusUpdate{Device: "d", Epoch: 9, State: devicev1.DeviceConnectivity_STATE_OFFLINE, ChangeTime: &timestamppb.Timestamp{Seconds: 20}, Reason: "session_taken_over"}
	sleeping := &pushv1.StatusUpdate{Device: "d", Epoch: 10, State: devicev1.DeviceConnectivity_STATE_SLEEPING}
	closed := &pushv1.StatusUpdate{Device: "d", Epoch: 10, State: devicev1.DeviceConnectivity_STATE_OFFLINE}
	for _, tc := range []struct {
		items []*pushv1.StatusUpdate
		want  *pushv1.StatusUpdate
	}{
		{[]*pushv1.StatusUpdate{online, offline}, online},
		{[]*pushv1.StatusUpdate{offline, online}, online},
		{[]*pushv1.StatusUpdate{offline}, offline},
		{[]*pushv1.StatusUpdate{online, sleeping, online}, sleeping},
		{[]*pushv1.StatusUpdate{sleeping, closed, sleeping}, closed},
	} {
		s := NewState()
		for _, u := range tc.items {
			s.Merge(&pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Status{Status: u}})
		}
		require.Same(t, tc.want, s.Status["d"])
	}
}

func TestMergePropertyCommandTask(t *testing.T) {
	s := NewState()
	mergeProperty := func(ts int64, sim bool) *pushv1.PropertyUpdate_Sample {
		sample := &pushv1.PropertyUpdate_Sample{PropertyId: "v", Ts: ts}
		s.Merge(&pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Property{
			Property: &pushv1.PropertyUpdate{Device: "d", Simulated: sim, Samples: []*pushv1.PropertyUpdate_Sample{sample}},
		}})
		return sample
	}
	mergeProperty(10, false)
	last := mergeProperty(10, false)
	mergeProperty(11, true)
	mergeProperty(9, false)
	require.Same(t, last, s.Properties["d"]["v"])
	for _, rev := range []int64{9, 10, 9, 10} {
		s.Merge(&pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Command{Command: &pushv1.CommandUpdate{Command: "c", Revision: rev}}})
	}
	require.EqualValues(t, 10, s.Commands["c"].GetRevision())
	task := func(state eventv1.TaskUpdate_State, pct int32) {
		s.Merge(&pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Task{Task: &pushv1.TaskUpdate{Task: "t", State: state, ProgressPercent: pct}}})
	}
	task(eventv1.TaskUpdate_STATE_QUEUED, 0)
	task(eventv1.TaskUpdate_STATE_RUNNING, 2)
	task(eventv1.TaskUpdate_STATE_RUNNING, 30)
	task(eventv1.TaskUpdate_STATE_RUNNING, 12)
	require.EqualValues(t, 30, s.Tasks["t"].GetProgressPercent())
	task(eventv1.TaskUpdate_STATE_SUCCEEDED, 100)
	task(eventv1.TaskUpdate_STATE_RUNNING, 99)
	task(eventv1.TaskUpdate_STATE_CANCELED, 0)
	require.Equal(t, eventv1.TaskUpdate_STATE_SUCCEEDED, s.Tasks["t"].GetState())
}

func TestLoginRefreshCoalescing(t *testing.T) {
	for _, staggered := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.Real()
			var refreshed atomic.Int32
			login := NewLogin("first", func(context.Context) (string, error) {
				refreshed.Add(1)
				<-clk.After(time.Second)
				return "second", nil
			})
			first, err := login.latest()
			require.NoError(t, err)
			var readers sync.WaitGroup
			results := make(chan token, 20)
			for i := range 20 {
				readers.Go(func() {
					if staggered {
						<-clk.After(time.Duration(i) * 2 * time.Second)
					}
					got, err := login.renew(t.Context(), first)
					if err != nil {
						t.Errorf("刷新失败: %v", err)
					}
					results <- got
				})
			}
			readers.Wait()
			close(results)
			for got := range results {
				require.Equal(t, token{access: "second", generation: 1}, got)
			}
			require.EqualValues(t, 1, refreshed.Load())
		})
	}
}

func TestRotateErrors(t *testing.T) {
	for _, refresh := range []Refresh{nil, func(context.Context) (string, error) { return "", errors.New("invalid") }} {
		l := NewLogin("a", refresh)
		_, err := l.renew(t.Context(), token{})
		require.Error(t, err)
		_, err = l.latest()
		require.Error(t, err)
	}
	l := NewLogin("a", func(ctx context.Context) (string, error) { return "", ctx.Err() })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := l.renew(ctx, token{})
	require.ErrorIs(t, err, context.Canceled)
	_, err = l.latest()
	require.NoError(t, err)
}

func TestMergeAlarmAndInbox(t *testing.T) {
	for _, order := range [][]int64{{1, 2, 3, 1}, {3, 2, 1}, {2, 3, 3, 2}} {
		s := NewState()
		for _, rev := range order {
			a := &pushv1.AlarmUpdate{Alarm: "alarms/b", Revision: rev, Change: pushv1.AlarmUpdate_CHANGE_RAISED}
			m := &pushv1.InboxUpdate{InboxMessage: "inboxMessages/b", Revision: rev, Change: pushv1.InboxUpdate_CHANGE_CREATED}
			if rev == 3 {
				a.Change = pushv1.AlarmUpdate_CHANGE_CLEARED
				m.Change = pushv1.InboxUpdate_CHANGE_DELETED
			}
			s.Merge(&pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Alarm{Alarm: a}})
			s.Merge(&pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Inbox{Inbox: m}})
		}
		// 相同修订的旧基线必须幂等，另一资源的首个修订可独立更新。
		for _, id := range []string{"a", "b"} {
			s.Merge(&pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Alarm{Alarm: &pushv1.AlarmUpdate{
				Alarm: "alarms/" + id, Revision: 3, Change: pushv1.AlarmUpdate_CHANGE_ACKNOWLEDGED,
			}}})
			s.Merge(&pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Inbox{Inbox: &pushv1.InboxUpdate{
				InboxMessage: "inboxMessages/" + id, Revision: 3, Change: pushv1.InboxUpdate_CHANGE_READ,
			}}})
		}
		require.Len(t, s.Alarms, 2)
		require.Len(t, s.Inbox, 2)
		require.Equal(t, pushv1.AlarmUpdate_CHANGE_ACKNOWLEDGED, s.Alarms["alarms/a"].GetChange())
		require.Equal(t, pushv1.AlarmUpdate_CHANGE_CLEARED, s.Alarms["alarms/b"].GetChange())
		require.Equal(t, pushv1.InboxUpdate_CHANGE_READ, s.Inbox["inboxMessages/a"].GetChange())
		require.Equal(t, pushv1.InboxUpdate_CHANGE_DELETED, s.Inbox["inboxMessages/b"].GetChange())
	}
}

// TestMergeJobUpdates 保证暂停后的重新调度及进度降低可见，旧提示不能覆盖恢复状态。
func TestMergeJobUpdates(t *testing.T) {
	t.Parallel()
	s := NewState()
	const task = "jobs/0190f3f3-0000-7a00-8000-000000000001"
	for _, tc := range []struct {
		seconds     int64
		state       eventv1.TaskUpdate_State
		progress    int32
		wantSeconds int64
	}{
		{1, eventv1.TaskUpdate_STATE_QUEUED, 0, 1},
		{2, eventv1.TaskUpdate_STATE_PAUSED, 0, 2},
		{3, eventv1.TaskUpdate_STATE_QUEUED, 0, 3},
		{4, eventv1.TaskUpdate_STATE_RUNNING, 70, 4},
		{5, eventv1.TaskUpdate_STATE_PAUSED, 75, 5},
		{6, eventv1.TaskUpdate_STATE_RUNNING, 75, 6},
		{5, eventv1.TaskUpdate_STATE_PAUSED, 75, 6},
		{7, eventv1.TaskUpdate_STATE_RUNNING, 50, 7},
		{8, eventv1.TaskUpdate_STATE_SUCCEEDED, 100, 8},
		{7, eventv1.TaskUpdate_STATE_RUNNING, 50, 8},
	} {
		s.Merge(&pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Task{Task: &pushv1.TaskUpdate{
			Task: task, Service: "command", Kind: "job", State: tc.state, ProgressPercent: tc.progress,
			UpdateTime: &timestamppb.Timestamp{Seconds: tc.seconds},
		}}})
		require.Equal(t, tc.wantSeconds, s.Tasks[task].GetUpdateTime().GetSeconds())
	}
}
