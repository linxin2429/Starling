//go:build helm

package helm_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	connector "github.com/linxin2429/Starling/services/connector/conf"
	data "github.com/linxin2429/Starling/services/data/conf"
	processor "github.com/linxin2429/Starling/services/processor/conf"
	rule "github.com/linxin2429/Starling/services/rule/conf"
)

// telemetryWorkloads 是遥测日志涉及的全部工作负载。漏掉任何一个，开关打开后都会有数据无人处理。
func telemetryWorkloads() []string {
	return []string{"connector", "processor", "data-api", "data-writer", "rule-eval"}
}

func telemetryKey(workload string) string {
	return "IOT_" + strings.ToUpper(serviceName(workload)) + "_TELEMETRY__ENABLED"
}

func TestTelemetryLog(t *testing.T) {
	t.Parallel()
	for value, all := range map[string]map[string]object{
		"true":  renderObjects(t, "p1"),
		"false": renderObjects(t, "p1", "--is-upgrade", "--set", "telemetryLog.enabled=false"),
	} {
		for _, name := range telemetryWorkloads() {
			require.Equal(t, value, envVars(t, all[workloadKey(name)])[telemetryKey(name)], name)
		}
		require.Equal(t, "/var/lib/starling/ingest/source_epoch",
			envVars(t, all[workloadKey("rule-eval")])["IOT_RULE_TELEMETRY__SOURCE_EPOCH_FILE"], "停用后仍据此判断旧登记是否作废")
		require.NotContains(t, envVars(t, all[workloadKey("rule-sink-default")]), telemetryKey("rule-eval"))
		for _, service := range migrationServices() {
			require.NotContains(t, envVars(t, all["Job/p1-"+service+"-migrate"]), telemetryKey(service))
		}
		for _, name := range []string{"processor", "command", "data-writer", "rule-eval"} {
			checkScaling(t, name, all)
		}
	}
	reject(t, "--set-string", "telemetryLog.enabled=yes")
	reject(t, "--set", "telemetryLog.enabled=null")
	reject(t, "--set", "keda.prometheusAddress=prometheus:9090")
	reject(t, "--set", "keda.telemetryLagFrames.rule-eval=0")
}

// 遥测触发器排在 JetStream 之后。核对完每个读者，再由 checkTriggers 逐项核对原有消费者。
func checkTelemetryTriggers(t *testing.T, workload string, triggers []any) []any {
	t.Helper()
	readers := map[string][]string{
		"processor":   {"processor"},
		"data-writer": {telemetry.ReaderLatest, telemetry.ReaderTimeseries},
		"rule-eval":   {telemetry.ReaderRule},
	}[workload]
	require.GreaterOrEqual(t, len(triggers), len(readers))
	first := len(triggers) - len(readers)
	for i, reader := range readers {
		threshold := "500"
		if reader == "processor" {
			threshold = "1000"
		}
		query := fmt.Sprintf(`sum(iot_telemetry_reader_lag_frames{namespace="default",release="p1",reader=%q})`, reader)
		require.Equal(t, object{"type": "prometheus", "metadata": object{
			"serverAddress": "http://prometheus.monitoring.svc:9090", "query": query, "threshold": threshold,
		}}, triggers[first+i], reader)
	}
	return triggers[:first]
}

// 变量名拼错时加载器会忽略它，服务仍按关闭运行，因此用各服务的加载器核对 Chart 注入的内容确实生效，
// 包括 rule-eval 无论是否启用都需要的来源代。
func TestTelemetryConfig(t *testing.T) {
	t.Parallel()
	on := render(t, app.EnvStaging)
	off := release{KeyIDs: on.KeyIDs, pods: map[string]podSpec{}, jobs: map[string]podSpec{}, secrets: map[string]map[string]string{}}
	off.read(t, []string{"template", "p1", chart, "--set", "telemetryLog.enabled=false"}, "starling/staging", "serve")
	keys := signingKeys(t, on.KeyIDs)
	for enabled, r := range map[bool]release{false: off, true: on} {
		for _, workload := range telemetryWorkloads() {
			t.Run(fmt.Sprintf("%s/%t", workload, enabled), func(t *testing.T) {
				t.Parallel()
				vars, _ := r.project(t, r.pods[workload], keys)
				require.Equal(t, enabled, telemetryEnabled(t, workload, serviceFile(t, workload, r.KeyIDs), vars))
			})
		}
	}
}

func telemetryEnabled(t *testing.T, workload, file string, vars []string) bool {
	t.Helper()
	opt := conf.WithEnviron(func() []string { return vars })
	switch serviceName(workload) {
	case connector.Name:
		c, err := connector.LoadConfig(file, opt)
		require.NoError(t, err)
		return c.Telemetry.Enabled
	case processor.Name:
		c, err := processor.LoadConfig(file, opt)
		require.NoError(t, err)
		return c.Telemetry.Enabled
	case data.Name:
		c, err := data.LoadConfig(file, opt)
		require.NoError(t, err)
		return c.Telemetry.Enabled
	case rule.Name:
		c, err := rule.LoadConfig(file, opt)
		require.NoError(t, err)
		require.NotEmpty(t, c.Telemetry.SourceEpoch)
		return c.Telemetry.Enabled
	default:
		t.Fatalf("没有登记 %s", workload)
		return false
	}
}

// 建流与各服务须由同一个变量控制。服务启用而流不存在时会拒绝启动，反过来则白白预留磁盘。
func TestComposeTelemetryLog(t *testing.T) {
	t.Parallel()
	load := []string{"-f", "docker-compose.load.yaml", "--profile", "infra", "--profile", "demo", "--profile", "observability"}
	for _, tc := range []struct {
		name, want string
		profiles   []string
		env        []string
		connectors []string
	}{
		{"默认", "true", []string{"--profile", "*"}, nil, []string{"connector-1", "connector-2"}},
		{"关闭", "false", []string{"--profile", "*"}, []string{"IOT_TELEMETRY_LOG_ENABLED=false"}, []string{"connector-1", "connector-2"}},
		{"启用", "true", []string{"--profile", "*"}, []string{"IOT_TELEMETRY_LOG_ENABLED=true"}, []string{"connector-1", "connector-2"}},
		{
			"压测", "true", load,
			[]string{"IOT_LOAD_GATEWAY=172.17.0.1"},
			[]string{"connector-load-1", "connector-load-2", "connector-load-3", "connector-load-4", "processor-2"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := renderComposeFiles(t, tc.profiles, tc.env...)
			bootstrap := cfg.Services["telemetry-bootstrap"]
			require.Equal(t, []string{"nats", "telemetry", "bootstrap", "--execute"}, bootstrap.Command)
			require.Equal(t, cfg.Services["nats-init"].Environment, bootstrap.Environment)
			for _, name := range []string{"processor", "data-api", "data-writer", "rule-eval"} {
				require.Equal(t, "service_healthy", bootstrap.DependsOn[name].Condition, name)
			}
			for _, name := range tc.connectors {
				if strings.HasPrefix(name, "connector-") {
					require.Equal(t, "service_completed_successfully", cfg.Services[name].DependsOn["telemetry-bootstrap"].Condition, name)
				}
			}
			require.Equal(t, tc.want, cfg.Services["nats-init"].Environment["IOT_IOTCTL_TELEMETRY__ENABLED"])
			require.Equal(t, tc.want, cfg.Services["p3-consumers-ready"].Environment["TELEMETRY_LOG_ENABLED"])
			for _, name := range append(tc.connectors, "processor", "data-api", "data-writer", "rule-eval") {
				service, _, _ := strings.Cut(name, "-")
				key := "IOT_" + strings.ToUpper(service) + "_TELEMETRY__ENABLED"
				require.Equal(t, tc.want, cfg.Services[name].Environment[key], name)
			}
			require.NotContains(t, cfg.Services["rule-sink-default"].Environment, "IOT_RULE_TELEMETRY__ENABLED")
			require.Equal(t, "/run/secrets/ingest_source_epoch",
				cfg.Services["rule-eval"].Environment["IOT_RULE_TELEMETRY__SOURCE_EPOCH_FILE"], "读者与处理器使用同一来源代")
		})
	}
}

// 用部署实际给出的容量加载 iotctl，核对启用后仍在单副本预算之内。不连接 NATS，校验在建立连接之前完成。
func TestComposeTelemetryBudget(t *testing.T) {
	t.Parallel()
	bin := filepath.Join(t.TempDir(), "iotctl")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "./cmd/iotctl")
	build.Dir = "../../apps/iotctl"
	out, err := build.CombinedOutput()
	require.NoError(t, err, string(out))
	epoch := filepath.Join(t.TempDir(), "epoch")
	require.NoError(t, os.WriteFile(epoch, []byte("0190f3c2-7a4b-7c3d-8e5f-0123456789aa"), 0o600))
	for name, cfg := range map[string]composeConfig{
		"本地": renderCompose(t, "IOT_TELEMETRY_LOG_ENABLED=true"),
		"压测": renderComposeFiles(t, []string{"-f", "docker-compose.load.yaml", "--profile", "infra", "--profile", "demo", "--profile", "observability"},
			"IOT_TELEMETRY_LOG_ENABLED=true", "IOT_LOAD_GATEWAY=172.17.0.1"),
	} {
		run := func(extra ...string) string {
			cmd := exec.CommandContext(t.Context(), bin, append([]string{"-c", "../../configs/iotctl/dev.yaml"},
				cfg.Services["nats-init"].Command...)...)
			cmd.Env = append([]string{"PATH=" + os.Getenv("PATH")}, extra...)
			for key, value := range cfg.Services["nats-init"].Environment {
				switch {
				case key == "IOT_IOTCTL_P3__SOURCE_EPOCH_FILE":
					value = epoch
				case key == "IOT_IOTCTL_NATS__SERVERS":
					value = "nats://127.0.0.1:1"
				case strings.HasSuffix(key, "_FILE"):
					continue
				}
				cmd.Env = append(cmd.Env, key+"="+value)
			}
			out, err := cmd.CombinedOutput()
			require.Error(t, err, name)
			return string(out)
		}
		require.NotContains(t, run(), "stream_budget_bytes", name)
		require.Contains(t, run(), "NATS JetStream 初始化", "容量校验通过后才输出，随后因连接失败退出")
	}
}
