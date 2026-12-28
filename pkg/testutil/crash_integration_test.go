//go:build integration

package testutil_test

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
)

type controlInput struct {
	Marker  string
	Payload string
}

// TestCrashControlChild 核实输入未出现在启动参数或环境中，并经专用管道分两次交换证明。
func TestCrashControlChild(t *testing.T) {
	round := testutil.CrashInput[controlInput](t)
	require.NotEmpty(t, round.Marker)
	for _, value := range append(os.Environ(), os.Args...) {
		require.False(t, strings.Contains(value, round.Marker))
	}
	if round.Payload == "" {
		testutil.CrashPoint("committed", round.Marker)
	}
	testutil.CrashReady(round.Payload)
	next := testutil.CrashResume[string](t)
	require.Equal(t, round.Payload+round.Payload, next)
	testutil.CrashPoint("ready_to_commit", next)
}

// TestCrashControl 分别验证直接退出和两段握手，传输超过普通管道缓冲区的配置及证明。
func TestCrashControl(t *testing.T) {
	round := controlInput{Marker: idgen.NewString()}
	var proof string
	testutil.CrashAt(t, "TestCrashControlChild", "committed", round, &proof)
	require.Equal(t, round.Marker, proof)

	round.Payload = strings.Repeat(idgen.NewString(), 4096)
	p := testutil.StartCrash(t, "TestCrashControlChild", "ready_to_commit", round)
	var first, second string
	p.Ready(t, &first)
	require.Equal(t, round.Payload, first)
	p.Resume(t, round.Payload+round.Payload)
	p.Wait(t, &second)
	require.Equal(t, round.Payload+round.Payload, second)
	p.Kill(t)
}
