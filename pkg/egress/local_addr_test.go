package egress

import (
	"net"
	"net/netip"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLocalAddr(t *testing.T) {
	ctx := t.Context()
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, listener.Close()) })
	policy, err := NewPolicy(loopbackConfig().Policy)
	require.NoError(t, err)
	source := netip.MustParseAddr("127.0.0.1")
	d := NewDialer(policy, WithLocalAddr(source))
	c, err := d.DialContext(ctx, "tcp4", listener.Addr().String())
	require.NoError(t, err)
	require.Equal(t, source, c.LocalAddr().(*net.TCPAddr).AddrPort().Addr().Unmap())
	require.NoError(t, c.Close())
	require.NotNil(t, d.net.LocalAddr)
	require.Nil(t, NewDialer(policy, WithLocalAddr(netip.Addr{})).net.LocalAddr)
	// 源地址不会绕过目标检查，且不影响默认拨号器。
	_, err = NewDialer(nil, WithLocalAddr(source)).DialContext(ctx, "tcp4", listener.Addr().String())
	require.ErrorIs(t, err, ErrBlocked)
}
