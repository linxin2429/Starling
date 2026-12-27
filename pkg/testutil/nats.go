//go:build integration || spike

package testutil

import (
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// NATSReady 等待 NATS 完成启动。镜像不含 shell，只检查端口时，宿主端口转发会早于服务监听而误判就绪，
// 客户端随后收到 EOF。
func NATSReady() testcontainers.CustomizeRequestOption {
	return testcontainers.WithWaitStrategy(wait.ForLog("Server is ready"), wait.ForListeningPort("4222/tcp"))
}
