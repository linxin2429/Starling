package netsim

import (
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
)

func TestSources(t *testing.T) {
	for _, test := range []struct {
		cidr string
		n    int
	}{
		{"127.0.64.0/26", 62}, {"127.0.0.1/32", 1}, {"", 1}, {"192.0.2.255/32", 0}, {"127.0.0.0/8", 0}, {"bad", 0},
	} {
		addrs, err := sourceAddresses(test.cidr)
		require.Equal(t, test.n == 0, err != nil)
		require.Len(t, addrs, test.n)
	}
	require.Len(t, Policy("localhost").AllowCIDRs, 2)
	require.Empty(t, Policy("host.invalid").AllowCIDRs)
	_, err := NewPool(nil, "wrong", clock.Real())
	require.Error(t, err)
	_, err = NewPool([]string{"tcp://bad"}, "", clock.Real())
	require.Error(t, err)
	require.NoError(t, CheckFD(1))
	require.Error(t, CheckFD(1<<50))
}

func TestControl(t *testing.T) {
	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	now := clock.NewFake(time.UnixMilli(1000))
	addr := listener.Addr().String()
	pool, err := NewPool([]string{"tcp://" + addr}, "127.0.64.0/30", now)
	require.NoError(t, err)
	link := pool.Link()
	_, _, by := link.Closed()
	require.Empty(t, by)
	require.False(t, link.Mute())
	require.ErrorIs(t, link.Reset(), net.ErrClosed)
	_, err = link.Dial(t.Context(), "tcp", "127.0.0.2:9999")
	require.Error(t, err)
	dial := func() (net.Conn, net.Conn) {
		c, e := link.Dial(t.Context(), "tcp", addr)
		require.NoError(t, e)
		peer, e := listener.Accept()
		require.NoError(t, e)
		return c, peer
	}
	c, peer := dial()
	require.Contains(t, c.LocalAddr().String(), "127.0.64.1")
	_, err = c.Write([]byte("test"))
	require.NoError(t, err)
	b := make([]byte, 4)
	_, err = io.ReadFull(peer, b)
	require.NoError(t, err)
	require.Equal(t, "test", string(b))
	require.True(t, link.Mute())
	_, err = c.Write([]byte("skip"))
	require.NoError(t, err)
	_, err = peer.Write([]byte("no"))
	require.NoError(t, err)
	require.NoError(t, peer.Close())
	n, err := c.Read(b)
	require.Zero(t, n)
	require.Error(t, err)
	require.NoError(t, c.Close())
	endpoint, ms, by := link.Closed()
	require.Equal(t, "tcp://"+addr, endpoint)
	require.Equal(t, int64(1000), ms)
	require.Equal(t, "server", by)
	c, peer = dial()
	defer peer.Close()
	require.Contains(t, c.LocalAddr().String(), "127.0.64.2")
	require.NoError(t, link.Reset())
	_, err = peer.Read(b)
	require.Error(t, err)
	_, _, by = link.Closed()
	require.Equal(t, "sim", by)
}

func TestMetadataBlocked(t *testing.T) {
	p, err := egress.NewPolicy(Policy("169.254.169.254"))
	require.NoError(t, err)
	require.Error(t, p.CheckAddr(netip.MustParseAddr("169.254.169.254")))
}
