package obsdemo

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/spf13/cobra"
)

// DefaultProbeURL 是 probe 子命令默认探测的就绪端点（容器内管理端口）。
const DefaultProbeURL = "http://127.0.0.1:9090/readyz"

// ProbeCommand 返回 probe 子命令：请求就绪端点，2xx 时退出码为 0。
// 供容器 healthcheck 使用——distroless 镜像内没有 shell、wget 与 curl。
func ProbeCommand() *cobra.Command {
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
	cmd.Flags().StringVar(&url, "url", DefaultProbeURL, "探测地址")
	cmd.Flags().DurationVar(&timeout, "timeout", 3*time.Second, "探测超时")
	return cmd
}

// Probe 以 GET 请求 url，响应状态码不是 2xx 或请求失败时返回错误。
func Probe(ctx context.Context, url string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return fmt.Errorf("obsdemo: 构造探测请求: %w", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("obsdemo: 探测 %s: %w", url, err)
	}
	_ = resp.Body.Close() // 只关心状态码
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("obsdemo: 探测 %s 返回 %d", url, resp.StatusCode)
	}
	return nil
}
