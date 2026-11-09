//go:build integration

package server

import (
	"context"
	"net"
	"testing"
)

// netListen 占用一个本机端口并返回地址（测试结束时释放），用于构造端口冲突。
func netListen(t *testing.T) (string, error) {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String(), nil
}
