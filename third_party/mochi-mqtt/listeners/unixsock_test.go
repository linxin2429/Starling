// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2022 mochi-mqtt, mochi-co
// SPDX-FileContributor: jason@zgwit.com

package listeners

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

const testUnixAddr = "mochi.sock"

var (
	unixConfig = Config{ID: "t1", Address: testUnixAddr}
)

func TestNewUnixSock(t *testing.T) {
	l := NewUnixSock(unixConfig)
	require.Equal(t, "t1", l.id)
	require.Equal(t, testUnixAddr, l.address)
}

func TestUnixSockID(t *testing.T) {
	l := NewUnixSock(unixConfig)
	require.Equal(t, "t1", l.ID())
}

func TestUnixSockAddress(t *testing.T) {
	l := NewUnixSock(unixConfig)
	require.Equal(t, testUnixAddr, l.Address())
}

func TestUnixSockProtocol(t *testing.T) {
	l := NewUnixSock(unixConfig)
	require.Equal(t, "unix", l.Protocol())
}

func TestUnixSockInit(t *testing.T) {
	l := NewUnixSock(unixConfig)
	err := l.Init(logger)
	l.Close(MockCloser)
	require.NoError(t, err)

	t2Config := unixConfig
	t2Config.ID = "t2"
	l2 := NewUnixSock(t2Config)
	err = l2.Init(logger)
	l2.Close(MockCloser)
	require.NoError(t, err)
}

func TestUnixSockServeAndClose(t *testing.T) {
	l := NewUnixSock(unixConfig)
	err := l.Init(logger)
	require.NoError(t, err)

	checkSocketClose(t, l, nil)

	l.Close(MockCloser)      // coverage: close closed
	l.Serve(MockEstablisher) // coverage: serve closed
}

func TestUnixSockEstablishThenEnd(t *testing.T) {
	l := NewUnixSock(unixConfig)
	err := l.Init(logger)
	require.NoError(t, err)

	checkSocketClose(t, l, errors.New("ending"))
}
