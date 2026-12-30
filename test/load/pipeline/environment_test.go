//go:build linux

package pipeline

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

// 空卷等待元数据选主，保留卷还需检查已有流与消费者。逐个核对完整健康探针和建流依赖。
func TestClusterReadiness(t *testing.T) {
	type server struct {
		Healthcheck struct{ Test []string }
	}
	type manifest struct {
		Services struct {
			NATS  server `yaml:"nats"`
			NATS2 server `yaml:"nats-2"`
			NATS3 server `yaml:"nats-3"`
			Init  struct {
				DependsOn map[string]struct{ Condition string } `yaml:"depends_on"`
			} `yaml:"nats-init"`
		}
	}
	read := func(file string) manifest {
		t.Helper()
		data, err := os.ReadFile(filepath.Join("..", "..", "..", "deploy", "compose", file))
		require.NoError(t, err)
		var m manifest
		require.NoError(t, yaml.Unmarshal(data, &m))
		return m
	}
	base := read("docker-compose.yaml").Services
	load := read("docker-compose.load.yaml").Services
	for name, node := range map[string]server{"nats": load.NATS, "nats-2": load.NATS2, "nats-3": load.NATS3} {
		dep, ok := load.Init.DependsOn[name]
		if !ok {
			dep = base.Init.DependsOn[name]
		}
		require.Equal(t, "service_healthy", dep.Condition, name)
		require.Contains(t, node.Healthcheck.Test, "http://127.0.0.1:8222/healthz", name)
	}
}

type loadService struct {
	Ports       []string
	Environment map[string]string
	Command     []string
	// 其他服务可能使用映射挂载、简写 extends 和 !reset null。仅对被核对的服务解析相应格式。
	Volumes   yaml.Node
	Extends   yaml.Node
	DependsOn yaml.Node `yaml:"depends_on"`
}

func TestConnectorDensityOverlay(t *testing.T) {
	services := loadServices(t, filepath.Join("..", "..", "..", "deploy", "compose", "docker-compose.density.yaml"))
	require.Len(t, services, 4)
	for _, name := range []string{"connector-load-1", "connector-load-2", "connector-load-3", "connector-load-4"} {
		env := services[name].Environment
		require.Equal(t, "4000", env["IOT_CONNECTOR_REAPER__RATE"])
		if name == "connector-load-1" {
			require.Equal(t, "100000", env["IOT_CONNECTOR_MQTT__MAX_CONNECTIONS"])
			require.Equal(t, "1000", env["IOT_CONNECTOR_CONN_EVENTS__DRAIN_RATE"])
		} else {
			require.Len(t, env, 1)
		}
	}
}

func TestEnvironmentConnectorProfile(t *testing.T) {
	const plain = "connector-load-2|\nconnector-load-1|\nconnector-load-4|\nconnector-load-3|"
	dense := strings.ReplaceAll(plain, "|", "|1")
	for _, tc := range []struct {
		name, scenario, nodes string
		ok                    bool
	}{
		{"plain", baseline, plain, true},
		{"dense", density, dense, true},
		{"wrong-plain", density, plain, false},
		{"wrong-dense", baseline, dense, false},
		{"mixed", density, strings.Replace(dense, "|1", "|", 1), false},
		{"duplicate", density, strings.Replace(dense, "-3", "-1", 1), false},
		{"missing", baseline, "connector-load-1|", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			script := installEnvironment(t, dir)
			require.NoError(t, privateWrite(filepath.Join(dir, "deploy", "compose", ".env"), []byte("COMPOSE_PROJECT_NAME=daily\n")))
			const docker = `#!/bin/sh
set -eu
case "$1 $2" in
 "ps -a"|"volume ls") ;;
 "ps -q") if [ "$4" = "label=com.docker.compose.project=starling-load" ]; then echo started; fi ;;
 "ps --filter")
    test "$3" = "label=com.docker.compose.project=starling-load"
    case "$*" in *'com.docker.compose.service'*'starling.load.connector-density'*) echo "$NODES" ;; *) exit 7 ;; esac ;;
 *) exit 8 ;;
esac
`
			const goStub = "#!/bin/sh\nset -eu\necho \"$IOT_LOAD_ACTIVE_DENSITY\" >../ran\n"
			for name, content := range map[string]string{"docker": docker, "go": goStub} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(content), 0o700))
			}
			cmd := exec.CommandContext(t.Context(), "bash", script, "run")
			cmd.Dir = dir
			cmd.Env = []string{
				"PATH=" + dir + ":/usr/bin:/bin", "DOCKER_HOST=unix:///nonexistent",
				"IOT_LOAD_GATEWAY=127.0.0.1", "SCENARIO=" + tc.scenario, "NODES=" + tc.nodes,
			}
			out, err := cmd.CombinedOutput()
			if !tc.ok {
				require.Error(t, err)
				require.Contains(t, string(out), "压测环境")
				require.NoFileExists(t, filepath.Join(dir, "ran"))
				return
			}
			require.NoError(t, err, string(out))
			b, err := os.ReadFile(filepath.Join(dir, "ran"))
			require.NoError(t, err)
			require.Equal(t, tc.scenario == density, string(b) == "1\n")
		})
	}
}

func loadServices(t *testing.T, file string) map[string]loadService {
	t.Helper()
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	var overlay struct {
		Services map[string]loadService
	}
	require.NoError(t, yaml.Unmarshal(data, &overlay))
	return overlay.Services
}

// JetStream 每条流和每个消费者会独立选主。确保三台节点各抓一次，日常栈仍只抓第一台。
func TestClusterNATSMonitoring(t *testing.T) {
	deploy := filepath.Join("..", "..", "..", "deploy")
	base := loadServices(t, filepath.Join(deploy, "compose", "docker-compose.yaml"))
	load := loadServices(t, filepath.Join(deploy, "compose", "docker-compose.load.yaml"))
	const mount = "../observability/prometheus/load-nats.yaml:/etc/prometheus/load-nats.yaml:ro"
	mounts := func(service loadService) []string {
		t.Helper()
		var items []string
		require.NoError(t, service.Volumes.Decode(&items))
		return items
	}
	require.NotContains(t, mounts(base["prometheus"]), mount)
	require.Contains(t, mounts(load["prometheus"]), mount)
	for _, suffix := range []string{"", "-2", "-3"} {
		node, exporter := "nats"+suffix, "nats-exporter"+suffix
		svc := load[exporter]
		var deps map[string]struct{ Condition string }
		require.NoError(t, svc.DependsOn.Decode(&deps))
		require.Equal(t, "service_healthy", deps[node].Condition, node)
		cmd := base[exporter].Command
		if suffix != "" {
			require.NotContains(t, base, exporter)
			var parent struct{ File, Service string }
			require.NoError(t, svc.Extends.Decode(&parent))
			require.Equal(t, "docker-compose.yaml", parent.File)
			require.Equal(t, "nats-exporter", parent.Service)
			cmd = svc.Command
		}
		require.Contains(t, cmd, "-jsz=all", node)
		require.Contains(t, cmd, "-port=7777", node)
		require.Equal(t, "http://"+node+":8222", cmd[len(cmd)-1], node)
	}

	read := func(file string, dst any) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(deploy, "observability", "prometheus", file))
		require.NoError(t, err)
		require.NoError(t, yaml.Unmarshal(data, dst))
	}
	var cfg struct {
		Jobs []struct {
			Name   string                     `yaml:"job_name"`
			Static []targetGroup              `yaml:"static_configs"`
			Files  []struct{ Files []string } `yaml:"file_sd_configs"`
		} `yaml:"scrape_configs"`
	}
	read("prometheus.yaml", &cfg)
	var extra []targetGroup
	read("load-nats.yaml", &extra)
	require.Equal(t, []targetGroup{{Targets: []string{"nats-exporter-2:7777", "nats-exporter-3:7777"}}}, extra)
	for _, job := range cfg.Jobs {
		if job.Name == "nats" {
			require.Equal(t, []targetGroup{{Targets: []string{"nats-exporter:7777"}}}, job.Static)
			require.Len(t, job.Files, 1)
			require.Equal(t, []string{"/etc/prometheus/load-nats*.yaml"}, job.Files[0].Files)
			return
		}
	}
	t.Fatal("缺少 nats 抓取任务")
}

// 宿主网络的进程经网桥网关访问高流量依赖，由内核 NAT 转发，不经用户态 docker-proxy。
const hostGateway = "${IOT_LOAD_GATEWAY:-127.0.0.1}:"

// 集群不通告客户端地址，逐个验证业务客户端既能分摊初次连接，又能在节点停机时重连。
func TestClusterClientServers(t *testing.T) {
	services := loadServices(t, filepath.Join("..", "..", "..", "deploy", "compose", "docker-compose.load.yaml"))
	const bridge = "nats://nats:4222,nats://nats-2:4222,nats://nats-3:4222"
	for name, prefix := range map[string]string{
		"nats-init": "IOTCTL", "iam": "IAM", "apigw": "APIGW", "product": "PRODUCT", "pki": "PKI",
		"device": "DEVICE", "device-2": "DEVICE", "processor": "PROCESSOR", "scheduler": "SCHEDULER",
		"data-api": "DATA", "data-writer": "DATA", "command": "COMMAND", "push": "PUSH",
	} {
		require.Equal(t, bridge, services[name].Environment["IOT_"+prefix+"_NATS__SERVERS"], name)
	}
	const first, second, third = "${IOT_NATS_PORT:-4222}", "${IOT_LOAD_NATS2_PORT:-14222}", "${IOT_LOAD_NATS3_PORT:-24222}"
	const host = "nats://" + hostGateway + first + ",nats://" + hostGateway + second + ",nats://" + hostGateway + third
	const valkey = hostGateway + "${IOT_VALKEY_PORT:-6379}"
	for _, name := range []string{"connector-load-1", "connector-load-2", "connector-load-3", "connector-load-4"} {
		require.Equal(t, host, services[name].Environment["IOT_CONNECTOR_NATS__SERVERS"], name)
		require.Equal(t, valkey, services[name].Environment["IOT_CONNECTOR_CACHE__ADDRS"], name)
	}
	push := loadServices(t, filepath.Join("..", "push", "host.yaml"))
	require.Equal(t, host, push["push"].Environment["IOT_PUSH_NATS__SERVERS"])
	// 本机工具仍用回环端口。基础文件已映射 nats 与 valkey 的回环端口，叠加文件只追加网关地址。
	for name, want := range map[string][]string{
		"nats":   {hostGateway + first + ":4222"},
		"nats-2": {"127.0.0.1:" + second + ":4222", hostGateway + second + ":4222"},
		"nats-3": {"127.0.0.1:" + third + ":4222", hostGateway + third + ":4222"},
		"valkey": {valkey + ":6379"},
	} {
		require.Equal(t, want, services[name].Ports, name)
	}
}

// 宿主网络下，每个接入节点只会解析到一个映射端口。验证两个认证副本均有请求来源。
func TestConnectorAuthRouting(t *testing.T) {
	services := loadServices(t, filepath.Join("..", "..", "..", "deploy", "compose", "docker-compose.load.yaml"))
	const first = "${IOT_DEVICE_GRPC_PORT:-19004}"
	const second = "${IOT_LOAD_DEVICE2_GRPC_PORT:-19025}"
	require.Equal(t, []string{hostGateway + first + ":9000"}, services["device"].Ports)
	require.Equal(t, []string{"127.0.0.1:" + second + ":9000", hostGateway + second + ":9000"}, services["device-2"].Ports)
	for name, port := range map[string]string{
		"connector-load-1": first, "connector-load-2": second,
		"connector-load-3": first, "connector-load-4": second,
	} {
		target := services[name].Environment["IOT_CONNECTOR_DEVICE__TARGET"]
		require.Equal(t, "dns:///"+hostGateway+port, target, name)
	}
}

// 用独占测试目录和仅能观察参数的 Docker 替身覆盖拒绝路径，不能连到宿主 Docker。
func TestEnvironmentIsolation(t *testing.T) {
	for _, tc := range []struct{ name, project, host, owner, volumes, daily, gateway, want string }{
		{name: "ok", project: "starling-load-ci"},
		{name: "daily", project: "starling", want: "IOT_LOAD_PROJECT"},
		{name: "remote", project: "starling-load", host: "tcp://127.0.0.1:2375", want: "本机 Docker"},
		{name: "foreign", project: "starling-load", owner: "/other/deploy/compose", want: "没有关联"},
		{name: "orphan", project: "starling-load", volumes: "retained", want: "没有关联"},
		{name: "public", project: "starling-load", gateway: "192.0.2.9", want: "私网"},
		{name: "invalid", project: "starling-load", gateway: "172.16.0.512", want: "无效"},
		{name: "leadingZero", project: "starling-load", gateway: "10.000.0.1", want: "无效"},
		{name: "conflict", project: "starling-load", daily: "running", want: "仍在运行"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			compose := filepath.Join(dir, "deploy", "compose")
			require.NoError(t, os.MkdirAll(compose, 0o700))
			cfg := "COMPOSE_PROJECT_NAME=starling\n"
			require.NoError(t, privateWrite(filepath.Join(compose, ".env"), []byte(cfg)))
			script := installEnvironment(t, dir)
			sh := `#!/bin/sh
set -eu
case "$1 $2" in
 "context inspect") echo unix:///var/run/docker.sock ;;
 "ps -a") echo "$OWNER" ;;
 "ps -q") echo "$DAILY" ;;
 "volume ls") echo "$VOLUMES" ;;
 *) exit 4 ;;
esac
`

			require.NoError(t, os.WriteFile(filepath.Join(dir, "docker"), []byte(sh), 0o700))
			action := "check"
			if tc.gateway != "" {
				action = "up"
			}
			cmd := exec.CommandContext(t.Context(), "bash", script, action)
			cmd.Dir = dir
			cmd.Env = []string{
				"PATH=" + dir + ":/usr/bin:/bin", "IOT_LOAD_PROJECT=" + tc.project,
				"IOT_LOAD_GATEWAY=" + tc.gateway, "DOCKER_HOST=" + tc.host, "OWNER=" + tc.owner,
				"DAILY=" + tc.daily, "VOLUMES=" + tc.volumes,
			}
			output, err := cmd.CombinedOutput()
			if tc.want == "" {
				require.NoError(t, err)
				require.Empty(t, strings.TrimSpace(string(output)))
			} else {
				require.Error(t, err)
				require.Contains(t, string(output), tc.want)
			}
			require.NoDirExists(t, filepath.Join(dir, "tmp", "load"))
		})
	}
}

// 每份脚本均复制进临时工作树。仅允许受控的 Docker 和 Go 替身，拒绝其余参数。
func installEnvironment(t *testing.T, dir string) string {
	t.Helper()
	content, err := os.ReadFile("environment.sh")
	require.NoError(t, err)
	path := filepath.Join(dir, "test", "load", "pipeline", "environment.sh")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
	require.NoError(t, privateWrite(path, content))
	check := filepath.Join("deploy", "compose", "check-ports.sh")
	content, err = os.ReadFile(filepath.Join("..", "..", "..", check))
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(check)), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, check), content, 0o700))
	return path
}

// 复用卷时，必须等已有流都选出主节点再启动 nats-init。替身只返回本轮快照，
// 不向宿主 Docker 发请求。空卷则应一次通过，不能等待还没有创建的流。
func TestEnvironmentStreamRecovery(t *testing.T) {
	const empty = `{"streams":0,"meta_cluster":{"cluster_size":3,"leader":"nats"}}`
	const existing = `{"streams":1,"meta_cluster":{"cluster_size":3,"leader":"nats"},"account_details":[{"stream_detail":[{"name":"AUDIT","cluster":{"leader":"nats-2"}}]}]}`
	for _, tc := range []struct {
		name, first string
		retry       bool
	}{
		{"empty", empty, false},
		{"density", empty, false},
		{"port-conflict", empty, false},
		{"recovered", existing, false},
		{"metadata", strings.Replace(empty, `"nats"`, `""`, 1), true},
		{"incomplete", strings.Replace(empty, `"streams":0`, `"streams":1`, 1), true},
		{"electing", strings.Replace(existing, `"nats-2"`, `""`, 1), true},
		{"partial", strings.Replace(existing, `"cluster_size":3`, `"cluster_size":2`, 1), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			script := installEnvironment(t, dir)
			compose := filepath.Join(dir, "deploy", "compose")
			require.NoError(t, os.MkdirAll(compose, 0o700))
			require.NoError(t, privateWrite(filepath.Join(compose, ".env"), []byte("COMPOSE_PROJECT_NAME=daily\n")))
			const docker = `#!/bin/sh
set -eu
case "$1 $2" in
 "ps -a"|"volume ls"|"ps -q") exit 0 ;;
 "compose -p") test "$3" = starling-load-check
    case "$*" in
      *"docker-compose.density.yaml"*) test "${IOT_LOAD_CONNECTOR_DENSITY:-0}" = 1 ;;
      *) test "${IOT_LOAD_CONNECTOR_DENSITY:-0}" = 0 ;;
    esac ;;
 *) exit 2 ;;
esac
case "$*" in
 *" config --no-env-resolution --format json")
   echo ports >>log
   printf '{"services":{"nats":{"ports":[{"published":"4222"}]},"rule-eval":{"ports":[{"host_ip":"127.0.0.1","published":"%s"}]}}}\n' "$PORT" ;;
 *" config --services") printf '%s\n' nats nats-2 nats-3 nats-init ;;
 *" up -d --wait --wait-timeout 60 nats nats-2 nats-3") echo cluster >>log ;;
 *" exec -T nats wget "*"jsz?streams=true")
   echo probe >>log
   if [ -f retried ]; then echo "$READY"; else echo "$FIRST"; fi ;;
 *" up -d --wait --wait-timeout 60 nats nats-2 nats-3 nats-init") echo init >>log ;;
 *" exec -T postgres "*) echo grant >>log ;;
 *) exit 3 ;;
esac
`
			const pause = "#!/bin/sh\nset -eu\ntest ! -e retried\ntouch retried\n"
			for name, text := range map[string]string{"docker": docker, "sleep": pause} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(text), 0o700))
			}
			cmd := exec.CommandContext(t.Context(), "bash", script, "up")
			cmd.Dir = dir
			port := "18080"
			if tc.name == "port-conflict" {
				port = "4222"
			}
			cmd.Env = []string{
				"PATH=" + dir + ":/usr/bin:/bin", "IOT_LOAD_PROJECT=starling-load-check",
				"IOT_LOAD_GATEWAY=127.0.0.1", "DOCKER_HOST=unix:///nonexistent",
				"IOT_LOAD_TIMEOUT=60", "IOT_LOAD_INIT_SERVICES=", "FIRST=" + tc.first, "READY=" + existing, "PORT=" + port,
			}
			if tc.name == "density" {
				cmd.Env = append(cmd.Env, "IOT_LOAD_CONNECTOR_DENSITY=1")
			}
			out, err := cmd.CombinedOutput()
			if tc.name == "port-conflict" {
				require.Error(t, err)
				require.Contains(t, string(out), "宿主端口冲突")
				log, err := os.ReadFile(filepath.Join(dir, "log"))
				require.NoError(t, err)
				require.Equal(t, "ports\n", string(log), "冲突时不得启动任何服务")
				return
			}
			require.NoError(t, err, string(out))
			log, err := os.ReadFile(filepath.Join(dir, "log"))
			require.NoError(t, err)
			probes := "probe\n"
			if tc.retry {
				probes += "probe\n"
			}
			require.Equal(t, "ports\ncluster\n"+probes+"init\ngrant\n", string(log))
		})
	}
}

func cleanFixture(t *testing.T, mode string) (string, *exec.Cmd) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "isolated worktree")
	script := installEnvironment(t, dir)
	for _, name := range []string{"deploy/compose", "tmp/load", "test/tmp/load", "../outside/load"} {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, name), 0o700))
	}
	for file, value := range map[string]string{
		"deploy/compose/.env":      "COMPOSE_PROJECT_NAME=daily\n",
		"tmp/load/project":         "starling-load-unittest\n",
		"tmp/load/nats.env":        "placeholder",
		"tmp/load/smoke.json":      "{}",
		"test/tmp/load/sentinel":   "test",
		"../outside/load/sentinel": "outside",
	} {
		require.NoError(t, privateWrite(filepath.Join(dir, file), []byte(value)))
	}
	docker := `#!/bin/sh
set -eu
test "$PWD" = "$ROOT"
case "$1 $2" in
 "ps -a"|"volume ls") ;;
 "ps -q") test "$4" = "label=com.docker.compose.project=daily"; echo demo ;;
 "compose -p")
  test "$3" = starling-load-unittest
  test "$5" = "$ROOT/deploy/compose"
  case "$*" in *" down --volumes --remove-orphans") echo down >> "$ROOT/log";; *) exit 5;; esac ;;
 *) exit 4 ;;
esac
`
	goStub := `#!/bin/sh
set -eu
test "$PWD" = "$ROOT/test"
test "$IOT_LOAD_ACTION" = revoke
test "$IOT_LOAD_ROOT" = "$ROOT"
test "$IOT_LOAD_PROJECT" = starling-load-unittest
echo revoke >> "$ROOT/log"
case "$MODE" in
 fail) exit 7 ;;
 owner) echo other > "$ROOT/tmp/load/project" ;;
 swap) mv "$ROOT/tmp" "$ROOT/saved"; ln -s "$ROOT/../outside" "$ROOT/tmp" ;;
esac
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "docker"), []byte(docker), 0o700))
	goPath := filepath.Join(dir, "go-stub")
	require.NoError(t, os.WriteFile(goPath, []byte(goStub), 0o700))
	cmd := exec.CommandContext(t.Context(), "bash", script, "clean")
	cmd.Dir = dir
	cmd.Env = []string{
		"PATH=" + dir + ":/usr/bin:/bin", "GO=" + goPath, "ROOT=" + dir, "MODE=" + mode,
		"IOT_LOAD_PROJECT=starling-load-unittest", "IOT_LOAD_GATEWAY=127.0.0.1", "DOCKER_HOST=unix:///nonexistent",
	}
	return dir, cmd
}

func TestEnvironmentCleanAfterRevoke(t *testing.T) {
	for _, mode := range []string{"success", "fail", "owner", "swap", "wrong-directory"} {
		t.Run(mode, func(t *testing.T) {
			dir, cmd := cleanFixture(t, mode)
			if mode == "wrong-directory" {
				cmd.Dir = filepath.Join(dir, "test")
			}
			output, err := cmd.CombinedOutput()
			if mode == "success" {
				require.NoError(t, err, string(output))
				require.NoDirExists(t, filepath.Join(dir, "tmp", "load"))
			} else {
				require.Error(t, err)
				if mode == "swap" {
					require.Contains(t, string(output), "符号链接")
					require.FileExists(t, filepath.Join(dir, "saved", "load", "smoke.json"))
				} else {
					require.FileExists(t, filepath.Join(dir, "tmp", "load", "smoke.json"))
				}
			}
			require.FileExists(t, filepath.Join(dir, "test", "tmp", "load", "sentinel"))
			require.FileExists(t, filepath.Join(dir, "..", "outside", "load", "sentinel"))
			if mode == "wrong-directory" {
				require.Contains(t, string(output), "仓库根目录")
				require.NoFileExists(t, filepath.Join(dir, "log"))
				return
			}
			actions, err := os.ReadFile(filepath.Join(dir, "log"))
			require.NoError(t, err)
			require.Equal(t, "down\nrevoke\n", string(actions))
		})
	}
}

func TestEnvironmentRejectsSymlinks(t *testing.T) {
	for _, name := range []string{
		"tmp", "tmp/load", "tmp/load.lock", "tmp/load/project", "tmp/load/smoke.json", "tmp/load/nats.env", "tmp/load/nats.env.new",
	} {
		t.Run(name, func(t *testing.T) {
			dir, cmd := cleanFixture(t, "success")
			link := filepath.Join(dir, name)
			if _, err := os.Lstat(link); err == nil {
				require.NoError(t, os.Rename(link, filepath.Join(dir, "original")))
			}
			require.NoError(t, os.Symlink(filepath.Join(dir, "..", "outside"), link))
			output, err := cmd.CombinedOutput()
			require.Error(t, err)
			require.Contains(t, string(output), "符号链接")
			require.NoFileExists(t, filepath.Join(dir, "log"))
			require.FileExists(t, filepath.Join(dir, "..", "outside", "load", "sentinel"))
			require.FileExists(t, filepath.Join(dir, "test", "tmp", "load", "sentinel"))
		})
	}
}

func TestEnvironmentCleanWithoutSmoke(t *testing.T) {
	dir, cmd := cleanFixture(t, "success")
	work := filepath.Join(dir, "tmp", "load")
	require.NoError(t, os.Remove(filepath.Join(work, "smoke.json")))
	outside := filepath.Join(dir, "..", "outside")
	require.NoError(t, os.Symlink(outside, filepath.Join(work, "linked-report")))
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, string(output))
	require.NoDirExists(t, work)
	require.FileExists(t, filepath.Join(outside, "load", "sentinel"))
	require.FileExists(t, filepath.Join(dir, "test", "tmp", "load", "sentinel"))
	actions, err := os.ReadFile(filepath.Join(dir, "log"))
	require.NoError(t, err)
	require.Equal(t, "down\n", string(actions))
}
