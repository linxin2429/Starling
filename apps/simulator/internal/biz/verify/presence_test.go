package verify

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func (f *fixture) disconnect(index int, at int64, by string, final bool) {
	f.connections = append(f.connections, ledger.Connection{DeviceID: f.id(index), Event: "down", MS: at, By: by, Final: final})
}

func (f *fixture) reconnect(index int, at int64) {
	f.connections = append(f.connections, ledger.Connection{DeviceID: f.id(index), Event: "up", MS: at, By: "sim"})
}

func TestExpectedOffline(t *testing.T) {
	for _, v := range []struct {
		gap  int64
		code byte
		n    int64
		skip bool
	}{
		{3999, 0, 0, false},
		{4000, 0, 0, true},
		{5000, 0, 0, true},
		{7000, 0, 0, true},
		{7001, 0, 1, false},
		{3000, 0x87, 0, false},
		{3000, 0x8e, 1, false},
		{3000, 0x96, 1, false},
		{3000, 0x98, 1, false},
	} {
		n, skip, unexpected := expectedOffline([]ledger.Connection{{Event: "up"}, {Event: "down", By: "server", Code: v.code, MS: 1000}, {Event: "up", MS: 1000 + v.gap}}, 5000, 12000, 12000)
		require.Equal(t, v.n, n)
		require.Equal(t, v.skip, skip)
		require.True(t, unexpected)
	}
}

func TestExpectedOfflineAtCheck(t *testing.T) {
	const at, read = 20000, 22300
	for _, v := range []struct {
		name     string
		down, up int64
		n        int64
		skip     bool
	}{
		{"检查时已超过上沿", at - 7001, 0, 1, false},
		{"检查时未超过上沿", at - 7000, 0, 0, true},
		{"检查后读库前到期", at - 2800, 0, 0, true},
		{"读库时达到下沿", read - 4000, 0, 0, true},
		{"读库时未到下沿", read - 3999, 0, 0, false},
		{"检查后在防抖期内重连", at - 2800, at + 1199, 0, false},
		{"检查后在边界内重连", at - 2800, at + 1200, 0, true},
	} {
		t.Run(v.name, func(t *testing.T) {
			events := []ledger.Connection{{Event: "up"}, {Event: "down", By: "sim", MS: v.down}}
			if v.up != 0 {
				events = append(events, ledger.Connection{Event: "up", MS: v.up})
			}
			n, skip, _ := expectedOffline(events, 5000, at, read)
			require.Equal(t, v.n, n)
			require.Equal(t, v.skip, skip)
		})
	}
}

func degraded(fault, cause string, delta int64) Options {
	d := map[string]int64{"scheduler": 0, "quota": 0, "session_read": 0, "product_config": 0}
	if cause != "" {
		d[cause] = delta
	}
	return Options{Kind: "offline", Fault: fault, Degraded: d}
}

func TestOffline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, 3)
		start := f.run.StartMS
		f.disconnect(0, start+1000, "sim", true)
		f.disconnect(1, start+2000, "sim", false)
		f.reconnect(1, start+3500)
		f.disconnect(2, start+4500, "sim", false)
		f.reconnect(2, start+10500)
		o := degraded("none", "", 0)
		require.EqualValues(t, 1, f.check(t, o, 3).Missing)
		f.offline = []Status{{f.id(0), idgen.NewString(), "offline"}, {f.id(2), idgen.NewString(), "offline"}}
		r := f.check(t, o, 0)
		require.EqualValues(t, 1, r.Expected)
		require.EqualValues(t, 1, r.Excluded)
		f.check(t, degraded("processor", "scheduler", 1), 3)
		f.check(t, degraded("scheduler", "quota", 1), 4)
		f.check(t, degraded("none", "session_read", 1), 4)
		f.offline = append(f.offline, Status{f.id(1), idgen.NewString(), "offline"})
		f.check(t, o, 3)
		f.check(t, degraded("valkey", "session_read", 1), 0)
		f.check(t, degraded("scheduler", "scheduler", 1), 0)
		f.check(t, degraded("scheduler", "scheduler", 0), 3)
		f.offline = append(f.offline, f.offline[2])
		f.check(t, degraded("scheduler", "scheduler", 2), 3)
		f.offline = f.offline[1:3]
		f.check(t, degraded("scheduler", "scheduler", 2), 3)
		f.connections[3].By = "network"
		f.check(t, degraded("processor", "", 0), 4)
		f.offline = []Status{{idgen.NewString(), idgen.NewString(), "offline"}}
		_, err := f.engine.Check(t.Context(), o)
		require.Error(t, err)
	})
}

func TestConnectionErrors(t *testing.T) {
	f := newFixture(t, 1)
	f.readerErr = errors.New("read")
	_, err := f.engine.history()
	require.ErrorIs(t, err, f.readerErr)
	f.readerErr = nil
	f.connections[0].Event = "invalid"
	_, err = f.engine.history()
	require.Error(t, err)
	f.connections[0].Event = "down"
	_, err = f.engine.history()
	require.Error(t, err)
	_, _, err = checkFault(Options{})
	require.ErrorIs(t, err, ErrConfiguration)
	_, _, err = checkFault(degraded("none", "quota", -1))
	require.ErrorIs(t, err, ErrConfiguration)
}

func TestPresence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, 3)
		at := f.engine.Clock.Now()
		ms := at.UnixMilli()
		f.disconnect(0, ms-18000, "sim", true)
		f.disconnect(1, ms-11000, "network", true)
		f.disconnect(2, ms-4000, "network", false)
		f.reconnect(2, ms+200)
		opts := Options{Kind: "presence", At: at}
		// 实时抓到的快照尚未包含正在重连的设备。第一轮翻页可看见它。
		count := 0
		f.online = func(_ string, size int) ([]string, int, string, error) {
			if size == 1 {
				return nil, count, "", nil
			}
			<-f.engine.Clock.After(300 * time.Millisecond)
			return []string{f.id(2)}, 1, "", nil
		}
		r := f.check(t, opts, 0)
		require.Equal(t, 1, r.Connected)
		require.Equal(t, 1, r.Online)
		require.EqualValues(t, 1, r.Excluded)
		require.Len(t, r.Observations, 2)
		count = 2
		require.EqualValues(t, 1, f.check(t, opts, 3).Mismatch)
		count = 1
		f.online = func(token string, size int) ([]string, int, string, error) {
			if size == 1 {
				return nil, 1, "", nil
			}
			if token == "" {
				return []string{f.id(0)}, 2, "continue", nil
			}
			return []string{f.id(2)}, 2, "", nil
		}
		require.EqualValues(t, 1, f.check(t, opts, 3).Extra)
		f.online = func(string, int) ([]string, int, string, error) { return nil, 0, "", nil }
		require.EqualValues(t, 1, f.check(t, opts, 3).Missing)
		f.disconnect(2, ms+300, "sim", true)
		f.check(t, opts, 4)
	})
}

func TestPresenceTimeoutAndWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, 1)
		at := f.engine.Clock.Now()
		f.disconnect(0, at.UnixMilli()-1000, "network", false)
		f.online = func(string, int) ([]string, int, string, error) { return nil, 0, "", nil }
		opts := Options{Kind: "presence", At: at, Watch: true}
		var observations int
		opts.Progress = func(*Result) error { observations++; return nil }
		r := f.check(t, opts, 0)
		require.Equal(t, len(r.Observations), observations)
		require.NotZero(t, observations)
		require.Zero(t, r.Connected)
		opts.Watch = false
		require.EqualValues(t, 1, f.check(t, opts, 3).Missing)
		f.online = func(string, int) ([]string, int, string, error) { return nil, 0, "next", nil }
		_, err := f.engine.Check(t.Context(), opts)
		require.Error(t, err)
		f.online = func(string, int) ([]string, int, string, error) { return nil, 0, "", errors.New("api") }
		_, err = f.engine.Check(t.Context(), opts)
		require.Error(t, err)
		opts.At = time.UnixMilli(f.run.StartMS - 1)
		_, err = f.engine.Check(t.Context(), opts)
		require.ErrorIs(t, err, ErrConfiguration)
	})
}
