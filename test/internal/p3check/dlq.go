package p3check

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"regexp"
	"strings"
	"time"
)

// DLQTarget 核对截断事件的接收方。仅改环境文件中的项目名不会改变运行中的 NATS 端口归属。
func DLQTarget(ctx context.Context, project, host, port string) (string, error) {
	isolated := regexp.MustCompile(`^starling-(check-[a-z0-9]{6}|p3-check(-[0-9]+)?|e2e-[0-9]+-[0-9]+)$`)
	if !isolated.MatchString(project) || host != "127.0.0.1" {
		return "", errors.New("截断事件只允许注入本机隔离验收项目，见 docs/ops/p1-e2e.md")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	// 远端 Docker 的映射不能证明本机回环端口归属。只取连接方式，不输出端点。
	const scheme = `{{index (split .Endpoints.docker.Host ":") 0}}`
	transport, err := exec.CommandContext(ctx, "docker", "context", "inspect", "--format", scheme).Output()
	if err != nil {
		return "", fmt.Errorf("查询 Docker 连接方式: %w", err)
	}
	if strings.TrimSpace(string(transport)) != "unix" {
		return "", errors.New("截断事件要求通过本机 Docker 的 Unix socket 验证端口归属")
	}
	// 从同一次查询取得容器 ID、项目标签和端口映射，不读取容器环境变量。
	const format = "{{.ID}}\t{{.Label \"com.docker.compose.project\"}}\t{{.Ports}}"
	out, err := exec.CommandContext(ctx, "docker", "ps", "--no-trunc",
		"--filter", "label=com.docker.compose.service=nats", "--format", format).Output()
	if err != nil {
		return "", fmt.Errorf("查询隔离项目的 NATS 容器: %w", err)
	}
	return dlqContainer(string(out), project, host, port)
}

func dlqContainer(list, project, host, port string) (string, error) {
	var id string
	var matched bool
	for line := range strings.SplitSeq(list, "\n") {
		container, rest, ok := strings.Cut(line, "\t")
		name, ports, mapped := strings.Cut(rest, "\t")
		if !ok || !mapped || name != project {
			continue
		}
		if id != "" {
			return "", errors.New("隔离项目有多个 NATS 容器，无法确定目标")
		}
		id = container
		for binding := range strings.SplitSeq(ports, ",") {
			addr, client := strings.CutSuffix(strings.TrimSpace(binding), "->4222/tcp")
			if client && (addr == net.JoinHostPort(host, port) || addr == net.JoinHostPort("0.0.0.0", port)) {
				matched = true
			}
		}
	}
	if id == "" || !matched {
		return "", errors.New("目标端口不属于隔离项目的 NATS 容器")
	}
	return id, nil
}
