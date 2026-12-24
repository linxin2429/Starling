package fleet

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
)

type queuedDriver struct {
	sample
	waitForCancel bool
	waitOn100     bool
	dropDelay     time.Duration
	dropError     error
	muteMS        int64
	seq, times    []int64
}

func (d *queuedDriver) setup() Setup {
	s := d.sample.setup()
	s.Factory = func(slot *Slot) (Driver, error) {
		d.slot = slot
		return d, nil
	}
	return s
}

func (d *queuedDriver) Submit(ctx context.Context, phase int, m load.Message, sampled bool) error {
	d.seq = append(d.seq, m.Seq)
	d.times = append(d.times, d.slot.ClockMS())
	if d.waitForCancel {
		<-ctx.Done()
		return ctx.Err()
	}
	if d.waitOn100 && m.Seq == 100 {
		<-d.clk.After(80 * time.Millisecond)
	}
	return d.sample.Submit(ctx, phase, m, sampled)
}

func (d *queuedDriver) Reset() error {
	if d.dropError != nil {
		return d.dropError
	}
	<-d.clk.After(d.dropDelay)
	return d.sample.Reset()
}

func (d *queuedDriver) Mute() bool {
	d.muteMS = d.slot.ClockMS()
	return d.sample.Mute()
}

func TestSubmitOrderAndLag(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		body, _, _ := strings.Cut(single, "actions:")
		r := create(t, strings.NewReplacer("count: 1", "count: 2", "rate: 10,", "rate: 40,", "20s", "2s").Replace(body))
		drivers := [2]queuedDriver{}
		deps := drivers[0].setup()
		drivers[0].slow = true
		drivers[1].setup()
		deps.Factory = func(s *Slot) (Driver, error) {
			d := &drivers[s.index]
			d.slot = s
			return d, nil
		}
		require.NoError(t, r.Execute(t.Context(), deps))
		report := r.Stats.Close()
		require.False(t, report.Checks["schedule_lag"])
		require.True(t, report.Checks["load"])
		// 慢设备按序交付全部时间片，等待时间计入延迟。另一台设备继续按计划提交。
		for i := range drivers {
			d := &drivers[i]
			require.Len(t, d.seq, 40)
			for j, n := range d.seq {
				require.Equal(t, int64(j+1), n)
			}
		}
		require.Greater(t, drivers[0].times[39], r.Manifest.EndMS)
		require.Less(t, drivers[1].times[39], r.Manifest.EndMS)
	})
}

func TestResetDoesNotBlockSubmit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := create(t, strings.Replace(single, "never", "2s", 1))
		d := &queuedDriver{dropDelay: 500 * time.Millisecond}
		require.NoError(t, r.Execute(t.Context(), d.setup()))
		report := r.Stats.Close()
		require.True(t, report.Valid)
		require.Equal(t, 200, d.posts)
		require.Equal(t, int64(10500), d.events[1].MS-r.Manifest.Phases[0].StartMS)
		require.Zero(t, report.LagP99MS)
	})
}

func TestMuteWaitsForSubmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := create(t, strings.Replace(single, "reset", "mute", 1))
		d := &queuedDriver{waitOn100: true}
		require.NoError(t, r.Execute(t.Context(), d.setup()))
		require.True(t, r.Stats.Close().Valid)
		require.Equal(t, 100, d.posts)
		require.GreaterOrEqual(t, d.muteMS-r.Manifest.Phases[0].StartMS, int64(10070))
	})
}

func TestSubmitQueueCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 第一条提交一直阻塞，固定容量的任务队列填满后，取消也能使时间片调度退出。
		r := create(t, strings.Replace(single, "rate: 10,", "rate: 1000,", 1))
		d := &queuedDriver{waitForCancel: true}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		require.ErrorIs(t, r.Execute(ctx, d.setup()), context.DeadlineExceeded)
		require.Len(t, d.seq, 1)
	})
	for _, hold := range []string{"1s", "never"} {
		t.Run(hold, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// 同步或异步执行的断开失败时都要取消已经开始的提交。
				r := create(t, strings.NewReplacer("never", hold, "run+10s", "run+1s").Replace(single))
				d := &queuedDriver{waitForCancel: true, dropError: errors.New("断开失败")}
				require.ErrorIs(t, r.Execute(t.Context(), d.setup()), d.dropError)
				require.Len(t, d.seq, 1)
			})
		})
	}
}
