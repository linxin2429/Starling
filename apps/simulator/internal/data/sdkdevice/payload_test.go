package sdkdevice

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	device "github.com/linxin2429/Starling/sdk/device-go"
)

func TestReplayRequiresPuback(t *testing.T) {
	for _, tc := range []struct {
		receipt *device.Receipt
		err     error
		ok      bool
	}{
		{nil, nil, false},
		{&device.Receipt{Attempts: 1}, nil, false},
		{&device.Receipt{Attempts: 2}, device.ErrOutcomeUnknown, false},
		{&device.Receipt{Attempts: 2, Committed: true}, context.Canceled, false},
		{&device.Receipt{Attempts: 2, Committed: true}, nil, true},
	} {
		require.Equal(t, tc.ok, replayConfirmed(tc.receipt, tc.err))
	}
}
