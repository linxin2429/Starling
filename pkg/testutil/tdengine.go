//go:build integration || spike

package testutil

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// TDengine 测试容器的默认账号；镜像见 images.go 的 TDengineImage。
const (
	// TDengineUser 是 TDengine 官方镜像的默认账号，只用于测试容器。
	TDengineUser = "root"
	// TDenginePassword 是 TDengine 官方镜像的默认口令，只用于测试容器。
	TDenginePassword = "taosdata"
	// TaosAdapterPort 是 taosAdapter 的容器内端口。
	TaosAdapterPort = "6041/tcp"
)

// TDengine 是一个运行中的 TDengine 容器（taosd + taosAdapter，或只有 taosAdapter）。
type TDengine struct {
	// Container 是底层容器，可用于 Stop / Start 等故障注入。
	Container *testcontainers.DockerContainer
	// Endpoint 是宿主机上可访问的 taosAdapter 地址（host:port，随机端口）。
	Endpoint string
}

type tdOptions struct {
	nw            *testcontainers.DockerNetwork
	hostname      string
	adapterOnly   bool
	firstEP       string
	env           map[string]string
	dataMiB       int
	adapterConfig string
}

// TDengineOption 定制 TDengine 容器。
type TDengineOption func(*tdOptions)

// WithTDengineNetwork 把容器加入网络，并以 hostname 作为主机名与网络别名（TDengine 以 FQDN 互相寻址）。
func WithTDengineNetwork(nw *testcontainers.DockerNetwork, hostname string) TDengineOption {
	return func(o *tdOptions) { o.nw, o.hostname = nw, hostname }
}

// WithAdapterOnly 只启动 taosAdapter，连接到 firstEP（host:6030）上的 taosd，用于多端点故障切换验证。
func WithAdapterOnly(firstEP string) TDengineOption {
	return func(o *tdOptions) { o.adapterOnly, o.firstEP = true, firstEP }
}

// WithTDengineEnv 追加容器环境变量（如 TAOS_FIRST_EP 组建集群）。
func WithTDengineEnv(env map[string]string) TDengineOption {
	return func(o *tdOptions) {
		for k, v := range env {
			o.env[k] = v
		}
	}
}

// WithTDengineDataTmpfs 把数据目录置于指定容量（MiB）的独立 tmpfs，用于隔离空间不足测试。
// 分配实际内存前，测试应再次确认文件系统类型和大小。
func WithTDengineDataTmpfs(sizeMiB int) TDengineOption {
	return func(o *tdOptions) { o.dataMiB = sizeMiB }
}

// WithTaosAdapterConfig 把 hostPath 的 TOML 配置复制给测试容器中的 taosAdapter。
func WithTaosAdapterConfig(hostPath string) TDengineOption {
	return func(o *tdOptions) { o.adapterConfig = hostPath }
}

// StartTDengine 启动 TDengine 容器，通过 taosAdapter 确认至少一个可承载 vnode 的 dnode 已就绪后返回。
// 宿主机端口随机分配，不占用默认端口。
// 调用方负责 Terminate（通常在 TestMain 或 t.Cleanup 中）。
func StartTDengine(ctx context.Context, opts ...TDengineOption) (*TDengine, error) {
	o := &tdOptions{env: map[string]string{
		// 测试不需要 taosKeeper、taos-explorer 与 taosX，关闭以加快启动。
		"TAOS_DISABLE_KEEPER":   "1",
		"TAOS_DISABLE_EXPLORER": "1",
		"TAOS_DISABLE_TAOSX":    "1",
		// 默认上限为 CPU 核数 × 2 + 5，4 核机器只有 13，容不下 tdx.DatabaseSpecs 的 7 个库（各 2 个 vgroup）。
		"TAOS_SUPPORT_VNODES": "32",
	}}
	for _, opt := range opts {
		opt(o)
	}
	if o.adapterOnly {
		o.env["TAOS_DISABLE_TAOSD"] = "1"
		o.env["TAOS_FIRST_EP"] = o.firstEP
	}
	if o.nw != nil {
		o.env["TAOS_FQDN"] = o.hostname
	}
	// taosAdapter 能执行 SERVER_STATUS() 时首个 dnode 仍可能未注册，立即建库会报 0x0334。
	// 集群按顺序启动，不能在第一个节点上等待其他节点，纯适配器同样检查其上游集群。
	const probe = "SELECT COUNT(*) FROM information_schema.ins_dnodes WHERE status = 'ready' AND support_vnodes > 0"
	auth := base64.StdEncoding.EncodeToString([]byte(TDengineUser + ":" + TDenginePassword))
	req := []testcontainers.ContainerCustomizer{
		testcontainers.WithExposedPorts(TaosAdapterPort),
		testcontainers.WithEnv(o.env),
		testcontainers.WithWaitStrategyAndDeadline(3*time.Minute,
			wait.ForHTTP("/rest/sql").WithPort(TaosAdapterPort).WithMethod("POST").
				WithHeaders(map[string]string{"Authorization": "Basic " + auth}).
				WithBody(strings.NewReader(probe)).
				WithResponseMatcher(hasReadyDnode).
				WithPollInterval(500*time.Millisecond)),
	}
	if o.nw != nil {
		hostname := o.hostname
		req = append(req,
			network.WithNetwork([]string{hostname}, o.nw),
			testcontainers.WithConfigModifier(func(c *container.Config) { c.Hostname = hostname }),
		)
	}
	if o.dataMiB > 0 {
		req = append(req, testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.Tmpfs = map[string]string{"/var/lib/taos": fmt.Sprintf("rw,nosuid,nodev,size=%dm", o.dataMiB)}
		}))
	}
	if o.adapterConfig != "" {
		req = append(req, testcontainers.WithFiles(testcontainers.ContainerFile{
			HostFilePath: o.adapterConfig, ContainerFilePath: "/etc/taos/taosadapter.toml", FileMode: 0o644,
		}))
	}
	ctr, err := testcontainers.Run(ctx, TDengineImage, req...)
	if err != nil {
		if ctr != nil {
			_ = ctr.Terminate(context.WithoutCancel(ctx))
		}
		return nil, fmt.Errorf("testutil: 启动 TDengine 容器: %w", err)
	}
	ep, err := ctr.PortEndpoint(ctx, TaosAdapterPort, "")
	if err != nil {
		_ = ctr.Terminate(context.WithoutCancel(ctx))
		return nil, fmt.Errorf("testutil: 获取 taosAdapter 端口: %w", err)
	}
	return &TDengine{Container: ctr, Endpoint: ep}, nil
}

// hasReadyDnode 只接受成功返回的正数计数，避免把空响应或缺失的 code 当作就绪。
func hasReadyDnode(body io.Reader) bool {
	var resp struct {
		Code *int    `json:"code"`
		Data [][]int `json:"data"`
	}
	return json.NewDecoder(body).Decode(&resp) == nil && resp.Code != nil && *resp.Code == 0 &&
		len(resp.Data) == 1 && len(resp.Data[0]) == 1 && resp.Data[0][0] > 0
}

// Terminate 立即结束并删除容器。数据随容器丢弃，不等待 taosd 优雅停止（约 4 秒）。
func (t *TDengine) Terminate(ctx context.Context) error {
	return t.Container.Terminate(ctx, testcontainers.StopTimeout(0))
}
