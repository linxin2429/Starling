// SPDX-License-Identifier: MIT

package mqtt

import (
	"testing"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

type changeIDHook struct {
	HookBase
	seen uint16
}

func (*changeIDHook) Provides(code byte) bool { return code == OnPublish }

func (h *changeIDHook) OnPublish(_ *Client, pk packets.Packet) (packets.Packet, error) {
	h.seen = pk.PacketID
	pk.PacketID++
	return pk, nil
}

type publishIDHook struct {
	HookBase
	seen uint16
	err  error
}

func (*publishIDHook) Provides(code byte) bool { return code == OnPublish }

func (h *publishIDHook) OnPublishID(_ *Client, id uint16) error {
	h.seen = id
	return h.err
}

func TestPublishIDHookOrder(t *testing.T) {
	for _, result := range []error{nil, packets.ErrRejectPacket, packets.CodeSuccessIgnore} {
		s := newServer()
		before, after := &changeIDHook{}, &changeIDHook{}
		id := &publishIDHook{err: result}
		require.NoError(t, s.AddHook(before, nil))
		require.NoError(t, s.AddHook(id, nil))
		require.NoError(t, s.AddHook(after, nil))
		in := packets.Packet{PacketID: 7}
		got, err := s.hooks.OnPublish(&Client{}, in)
		require.ErrorIs(t, err, result)
		require.EqualValues(t, 7, before.seen)
		require.EqualValues(t, 8, id.seen)
		if result != nil {
			require.Zero(t, after.seen)
			require.Equal(t, in, got)
		} else {
			require.EqualValues(t, 8, after.seen)
			require.EqualValues(t, 9, got.PacketID)
		}
	}
}
