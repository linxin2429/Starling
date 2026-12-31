// Package redistest 提供 miniredis 的测试辅助。单独成包，避免只用 testutil 的模块也依赖 miniredis。
package redistest

import (
	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
)

// Disconnect 使 m 收到命令后只断开连接，不再应答，用于模拟 Valkey 不可用。端口仍由 m 占用。
// 直接关闭 m 会释放端口，并行的用例随后可能在同一端口启动，命令反而执行成功（0258）。
func Disconnect(m *miniredis.Miniredis) {
	m.Server().SetPreHook(func(c *server.Peer, _ string, _ ...string) bool {
		c.Close()
		return true
	})
}
