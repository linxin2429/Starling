package mqttspike

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startEcho 启动回显服务，测试结束时关闭。
func startEcho(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}()
		}
	}()
	return ln.Addr().String()
}

func dialProxy(t *testing.T, addr string) net.Conn {
	t.Helper()
	var d net.Dialer
	c, err := d.DialContext(context.Background(), "tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// echoOnce 写入一段数据并在 wait 内读取回显；超时返回 os.ErrDeadlineExceeded。
func echoOnce(c net.Conn, msg string, wait time.Duration) (string, error) {
	if _, err := c.Write([]byte(msg)); err != nil {
		return "", err
	}
	_ = c.SetReadDeadline(time.Now().Add(wait))
	buf := make([]byte, len(msg))
	_, err := io.ReadFull(c, buf)
	return string(buf), err
}

func TestFaultProxyModes(t *testing.T) {
	t.Parallel()
	p, err := NewFaultProxy(context.Background(), startEcho(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })

	c := dialProxy(t, p.Addr())
	got, err := echoOnce(c, "ping", waitFor)
	require.NoError(t, err)
	assert.Equal(t, "ping", got)

	for _, m := range []FaultMode{FaultBlackhole, FaultDropResponses} {
		p.SetMode(m)
		assert.Equal(t, m, p.Mode())
		_, err = echoOnce(c, "lost", 100*time.Millisecond)
		require.ErrorIs(t, err, os.ErrDeadlineExceeded, "故障模式下收不到回显")
	}

	p.SetMode(FaultPass)
	_ = c.SetReadDeadline(time.Now().Add(waitFor))
	_, err = c.Read(make([]byte, 1))
	require.Error(t, err, "恢复时断开现有连接")

	c2 := dialProxy(t, p.Addr())
	got, err = echoOnce(c2, "again", waitFor)
	require.NoError(t, err)
	assert.Equal(t, "again", got)

	require.NoError(t, p.Close())
	_, err = echoOnce(c2, "x", waitFor)
	require.Error(t, err, "关闭代理后连接被断开")
}

func TestFaultProxyUnreachableTarget(t *testing.T) {
	t.Parallel()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	target := ln.Addr().String()
	require.NoError(t, ln.Close())

	p, err := NewFaultProxy(context.Background(), target)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	c := dialProxy(t, p.Addr())
	_ = c.SetReadDeadline(time.Now().Add(waitFor))
	_, err = c.Read(make([]byte, 1))
	require.Error(t, err)
	assert.False(t, errors.Is(err, os.ErrDeadlineExceeded), "目标不可达时代理立即关闭连接")
}
