//go:build spike

package mqttspike

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	tcvalkey "github.com/testcontainers/testcontainers-go/modules/valkey"

	"github.com/linxin2429/Starling/pkg/testutil"
)

// composeProject 是本技术验证创建的容器的 project 标签与名称前缀，make spike-mqtt 退出时按标签兜底清理。
const composeProject = "iot-spike-mqtt"

// reportEnv 指定基准报告（Markdown）的输出文件；为空时只写入测试日志。
const reportEnv = "IOT_SPIKE_MQTT_REPORT"

// spikeDeps 是全部技术验证用例共用的容器：nats:2.15.2（-js）与 valkey/valkey:8.1.11。
var spikeDeps struct {
	natsURL string
	rdb     *redis.Client
}

func TestMain(m *testing.M) {
	os.Exit(runSpike(m))
}

func runSpike(m *testing.M) int {
	ctx := context.Background()
	suffix := strings.ReplaceAll(fmt.Sprint(os.Getpid()), "-", "")
	labels := testcontainers.WithLabels(map[string]string{"com.docker.compose.project": composeProject})
	natsC, err := tcnats.Run(ctx, testutil.NATSImage, testcontainers.WithCmd("-js"), testutil.NATSReady(), labels,
		testcontainers.WithName(composeProject+"-nats-"+suffix))
	if err != nil {
		fmt.Fprintln(os.Stderr, "启动 NATS 容器失败:", err)
		return 1
	}
	defer func() { _ = testcontainers.TerminateContainer(natsC) }()
	valkeyC, err := tcvalkey.Run(ctx, testutil.ValkeyImage, labels,
		testcontainers.WithName(composeProject+"-valkey-"+suffix))
	if err != nil {
		fmt.Fprintln(os.Stderr, "启动 Valkey 容器失败:", err)
		return 1
	}
	defer func() { _ = testcontainers.TerminateContainer(valkeyC) }()

	if spikeDeps.natsURL, err = natsC.ConnectionString(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "获取 NATS 地址失败:", err)
		return 1
	}
	uri, err := valkeyC.ConnectionString(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "获取 Valkey 地址失败:", err)
		return 1
	}
	opts, err := redis.ParseURL(uri)
	if err != nil {
		fmt.Fprintln(os.Stderr, "解析 Valkey 地址失败:", err)
		return 1
	}
	spikeDeps.rdb = redis.NewClient(opts)
	defer func() { _ = spikeDeps.rdb.Close() }()
	return m.Run()
}

// newSpikeEnv 在共用的容器上准备测试环境（重建 UPLINK 流、独立的注册表前缀）。
// 使用同一组 UPLINK 流的用例不能并行。
func newSpikeEnv(t testing.TB) *env {
	t.Helper()
	return newEnv(t, spikeDeps.natsURL, spikeDeps.rdb)
}
