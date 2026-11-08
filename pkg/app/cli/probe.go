package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/spf13/cobra"
)

const (
	// DefaultProbeURL 是 probe 子命令默认探测的就绪端点：容器内回环地址上的管理端口
	// （与 app.DefaultConfig 的管理端口 :9090 一致）。
	DefaultProbeURL = "http://127.0.0.1:9090/readyz"
	// DefaultProbeTimeout 是 probe 子命令默认的探测超时。
	DefaultProbeTimeout = 3 * time.Second

	// maxProbeBodyBytes 是探测时最多读取并丢弃的响应体字节数（便于连接复用，避免读入超大响应）。
	maxProbeBodyBytes = 64 << 10
)

// ProbeCommand 返回 probe 子命令：GET 请求就绪端点，2xx 时退出码为 0，否则为 1。
// 供容器 healthcheck 使用——distroless 镜像内没有 shell、wget 与 curl。
// defaultURL 为空时使用 DefaultProbeURL。NewRootCommand 已内置该子命令，一般无需单独使用。
func ProbeCommand(defaultURL string) *cobra.Command {
	if defaultURL == "" {
		defaultURL = DefaultProbeURL
	}
	var (
		url     string
		timeout time.Duration
	)
	cmd := &cobra.Command{
		Use:   "probe",
		Short: "探测管理端口的就绪端点（容器 healthcheck 使用）",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return Probe(cmd.Context(), url, timeout)
		},
	}
	cmd.Flags().StringVar(&url, "url", defaultURL, "探测地址")
	cmd.Flags().DurationVar(&timeout, "timeout", DefaultProbeTimeout, "探测超时")
	return cmd
}

// Probe 以 GET 请求 url（不跟随重定向），响应状态码不是 2xx、请求失败或超过 timeout 时返回错误。
func Probe(ctx context.Context, url string, timeout time.Duration) error {
	if timeout <= 0 {
		return errors.New("cli: 探测超时必须为正数")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return fmt.Errorf("cli: 构造探测请求: %w", err)
	}
	client := &http.Client{
		// 健康检查只认目标端点本身的状态码，重定向视为未就绪。
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("cli: 探测 %s: %w", url, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxProbeBodyBytes)) // 只关心状态码
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("cli: 探测 %s 返回 %d", url, resp.StatusCode)
	}
	return nil
}
