package session

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func TestWillOwnsConnectData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.spec.Will = &biz.Message{
			Topic: "test", Payload: []byte("abc"), Properties: map[string]string{"user": "original"},
		}
		l, _ := f.online(t)
		require.Equal(t, biz.ConnectEvent, (<-f.events).Kind)

		f.spec.Will.Payload[0] = 'x'
		f.spec.Will.Properties["user"] = "replacement"
		l.Closed(biz.ConnectionLost, true, 0)
		synctest.Wait()
		will := <-f.events
		require.Equal(t, biz.PublishEvent, will.Kind)
		require.Equal(t, "abc", string(will.Message.Payload))
		require.Equal(t, "original", will.Message.Properties["user"])
	})
}

func TestWillBudgetUntilCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		const size = 4 + 3 + 4 + 8
		f.spec.Will = &biz.Message{
			Topic: "test", Payload: []byte("abc"), Properties: map[string]string{"user": "original"},
		}
		require.True(t, f.wills.TryAcquire(willBudget-size))
		defer f.wills.Release(willBudget - size)
		f.blockedAck = make(chan error, 1)
		l, _ := f.online(t)
		require.Equal(t, biz.ConnectEvent, (<-f.events).Kind)
		require.EqualValues(t, size, testutil.ToFloat64(f.Metrics.WillBytes))
		l.Closed(biz.ConnectionLost, true, 0)
		l.Closed(biz.ConnectionLost, true, 0)
		synctest.Wait()
		require.Equal(t, biz.PublishEvent, (<-f.events).Kind)
		require.Empty(t, f.events)
		require.EqualValues(t, size, testutil.ToFloat64(f.Metrics.WillBytes))
		hs, _ := f.connect(t.Context())
		require.Equal(t, biz.Overloaded, hs.Result)
		require.Nil(t, hs.Link)
		require.EqualValues(t, 1, f.indexed.Load())
		f.blockedAck <- nil
		synctest.Wait()
		require.Equal(t, biz.DisconnectEvent, (<-f.events).Kind)
		require.Nil(t, l.will)
		require.Zero(t, testutil.ToFloat64(f.Metrics.WillBytes))
		l, _ = f.online(t)
		l.Closed(biz.Disconnect, false, 0)
		synctest.Wait()
		require.Nil(t, l.will)
		require.Zero(t, testutil.ToFloat64(f.Metrics.WillBytes))
		require.Zero(t, f.active.Load())
	})
}

func TestWillRegistrationRetryAndFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.spec.Will = &biz.Message{Topic: "x", Payload: make([]byte, 0, 1<<18)}
		require.True(t, f.wills.TryAcquire(willBudget-1))
		defer f.wills.Release(willBudget - 1)
		f.onClaim = func(biz.Session) {
			require.EqualValues(t, 1, testutil.ToFloat64(f.Metrics.WillBytes))
			if f.epoch == 1 {
				f.claim = biz.Stale
				f.device.DeviceID = idgen.New()
			} else {
				f.claim = biz.Registered
			}
		}
		l, _ := f.online(t)
		require.EqualValues(t, 2, f.epoch)
		require.Zero(t, cap(l.will.Payload))
		l.Closed(biz.Disconnect, false, 0)
		synctest.Wait()
		f.claimErr = errors.New("登记响应丢失")
		hs, _ := f.connect(t.Context())
		require.Equal(t, biz.RegistryUnavailable, hs.Result)
		require.Len(t, f.table.unknown(), 1)
		require.Zero(t, testutil.ToFloat64(f.Metrics.WillBytes))
		require.True(t, f.wills.TryAcquire(1))
		f.wills.Release(1)
	})
}

func TestWillLateAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.spec.Will = &biz.Message{Topic: "x"}
		f.blockedAck = make(chan error, 1)
		l, _ := f.online(t)
		require.Equal(t, biz.ConnectEvent, (<-f.events).Kind)
		l.Closed(biz.ConnectionLost, true, 0)
		synctest.Wait()
		require.Equal(t, biz.PublishEvent, (<-f.events).Kind)
		f.clk.Advance(5 * time.Second)
		synctest.Wait()
		require.Equal(t, biz.DisconnectEvent, (<-f.events).Kind)
		require.Zero(t, testutil.ToFloat64(f.Metrics.WillBytes))
		next, _ := f.online(t)
		f.blockedAck <- nil
		synctest.Wait()
		require.EqualValues(t, 1, testutil.ToFloat64(f.Metrics.WillBytes))
		next.Closed(biz.Disconnect, false, 0)
		synctest.Wait()
		require.Zero(t, testutil.ToFloat64(f.Metrics.WillBytes))
	})
}

func TestWillStoppedBeforeSubmit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.spec.Will = &biz.Message{Topic: "x"}
		l, _ := f.online(t)
		require.Equal(t, biz.ConnectEvent, (<-f.events).Kind)
		f.Tasks.Stop()
		l.Closed(biz.ConnectionLost, true, 0)
		require.Nil(t, l.will)
		require.Zero(t, testutil.ToFloat64(f.Metrics.WillBytes))
		require.Empty(t, f.events)
		require.Empty(t, f.releases)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, f.Drain(ctx), context.Canceled)
	})
}
