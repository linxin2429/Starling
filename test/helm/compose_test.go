//go:build helm

package helm_test

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json/v2"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type (
	composeService struct {
		Labels      map[string]string `json:"labels"`
		GracePeriod string            `json:"stop_grace_period"`
		CPUs        float64           `json:"cpus"`
		Memory      string            `json:"mem_limit"`
		MemorySwap  string            `json:"memswap_limit"`
		Deploy      struct {
			Replicas int `json:"replicas"`
		} `json:"deploy"`
		Ports []struct {
			IP        string `json:"host_ip"`
			Published string `json:"published"`
		} `json:"ports"`
		Networks  map[string]struct{} `json:"networks"`
		DependsOn map[string]struct {
			Condition string `json:"condition"`
		} `json:"depends_on"`
		Command     []string          `json:"command"`
		Environment map[string]string `json:"environment"`
		Secrets     []struct {
			Source string `json:"source"`
		} `json:"secrets"`
		Volumes []struct {
			Source   string `json:"source"`
			Target   string `json:"target"`
			ReadOnly bool   `json:"read_only"`
		} `json:"volumes"`
	}
)

type composeConfig struct {
	Networks map[string]struct {
		Internal bool `json:"internal"`
	} `json:"networks"`
	Services map[string]composeService `json:"services"`
}

// composeEnvFile 匹配两份编排中 env_file 引用的生成文件。
var composeEnvFile = regexp.MustCompile(`(?:\./data/secrets|\.\./\.\./tmp/load)/[\w./-]+\.env\b`)

// envFileMarker 返回写入替身口令文件的变量名。Compose 把 env_file 并入服务环境，由此判断服务是否引用了该文件。
// 各版本的 config 输出不一定包含 env_file 字段，2.38 会省略它。
func envFileMarker(ref string) string {
	return "TEST_ENV_FILE" + strings.NewReplacer("/", "_", ".", "_", "-", "_").Replace(ref)
}

func (s *composeService) usesEnvFile(ref string) bool {
	_, ok := s.Environment[envFileMarker(ref)]
	return ok
}

func renderCompose(t *testing.T, overrides ...string) composeConfig {
	t.Helper()
	return renderComposeFiles(t, []string{"--profile", "*"}, overrides...)
}

func renderComposeFiles(t *testing.T, profiles []string, overrides ...string) composeConfig {
	t.Helper()
	// 把编排复制到同层级的临时目录，env_file 换成只含标记的替身。检查不依赖 make env 和压测环境的产物，也不读取本地口令。
	root := t.TempDir()
	project := filepath.Join(root, "deploy", "compose")
	configs, err := filepath.Abs("../../configs")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(project, 0o700))
	require.NoError(t, os.Symlink(configs, filepath.Join(root, "configs")))
	for _, name := range []string{".env.example", "docker-compose.yaml", "docker-compose.load.yaml", "docker-compose.density.yaml"} {
		source, err := os.ReadFile("../../deploy/compose/" + name)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(project, name), source, 0o600))
		for _, ref := range composeEnvFile.FindAllString(string(source), -1) {
			path := filepath.Join(project, ref)
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
			require.NoError(t, os.WriteFile(path, []byte(envFileMarker(ref)+"=1\n"), 0o600))
		}
	}
	// 必须检查 Compose 完成 extends、YAML 合并与 !reset 后的结果。
	args := append([]string{"compose", "--env-file", ".env.example", "-f", "docker-compose.yaml"}, profiles...)
	args = append(args, "config", "--format", "json")
	cmd := exec.CommandContext(t.Context(), "docker", args...)
	cmd.Dir = project
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "TMPDIR=" + os.Getenv("TMPDIR")}, overrides...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, stderr.String())

	var cfg composeConfig
	require.NoError(t, json.Unmarshal(out, &cfg))
	return cfg
}

func TestComposeConnectorDensity(t *testing.T) {
	t.Parallel()
	cfg := renderComposeFiles(t, []string{
		"-f", "docker-compose.load.yaml", "-f", "docker-compose.density.yaml",
		"--profile", "infra", "--profile", "demo", "--profile", "observability",
	}, "IOT_LOAD_GATEWAY=172.17.0.1")
	for _, name := range []string{"connector-load-1", "connector-load-2", "connector-load-3", "connector-load-4"} {
		svc := cfg.Services[name]
		env := svc.Environment
		require.Equal(t, "1", svc.Labels["starling.load.connector-density"])
		require.Equal(t, "4000", env["IOT_CONNECTOR_REAPER__RATE"], name)
		require.Equal(t, "4", env["GOMAXPROCS"], name)
		require.Equal(t, "4294967296", svc.Memory, name)
		if name == "connector-load-1" {
			require.Equal(t, 4.0, svc.CPUs)
			require.Equal(t, svc.Memory, svc.MemorySwap, "密度试验不能用交换空间扩充内存")
			require.Equal(t, "2432MiB", env["GOMEMLIMIT"])
			require.Equal(t, "100000", env["IOT_CONNECTOR_MQTT__MAX_CONNECTIONS"])
			require.Equal(t, "1000", env["IOT_CONNECTOR_CONN_EVENTS__DRAIN_RATE"])
		} else {
			require.Equal(t, "2816MiB", env["GOMEMLIMIT"])
			require.NotContains(t, env, "IOT_CONNECTOR_MQTT__MAX_CONNECTIONS")
			require.NotContains(t, env, "IOT_CONNECTOR_CONN_EVENTS__DRAIN_RATE")
		}
	}
}

// TestComposeClusterConfig 只读取叠加配置，绝不启动容器或向服务发起请求。
func TestComposeClusterConfig(t *testing.T) {
	t.Parallel()
	cfg := renderComposeFiles(t, []string{"-f", "docker-compose.load.yaml", "--profile", "infra", "--profile", "demo", "--profile", "observability"}, "IOT_LOAD_GATEWAY=172.17.0.1")
	ota := cfg.Services["ota"]
	require.Equal(t, 2, ota.Deploy.Replicas)
	for _, name := range []string{"nats", "nats-2", "nats-3"} {
		peer := cfg.Services[name]
		require.True(t, peer.usesEnvFile("./data/secrets/p4/nats.env"), name)
		require.False(t, peer.usesEnvFile("./data/secrets/p4/s3.env"), name)
	}
	require.Empty(t, ota.Ports)
	require.Equal(t, "nats://nats:4222,nats://nats-2:4222,nats://nats-3:4222", ota.Environment["IOT_OTA_NATS__SERVERS"])
	for _, name := range []string{"connector-load-1", "connector-load-2", "connector-load-3", "connector-load-4"} {
		env := cfg.Services[name].Environment
		require.NotContains(t, cfg.Services[name].Labels, "starling.load.connector-density")
		require.NotContains(t, env, "IOT_CONNECTOR_MQTT__MAX_CONNECTIONS")
		require.NotContains(t, env, "IOT_CONNECTOR_CONN_EVENTS__DRAIN_RATE")
		require.NotContains(t, env, "IOT_CONNECTOR_REAPER__RATE")
	}
	require.Contains(t, cfg.Services["postgres"].Command, "max_connections=1000")
	require.Equal(t, 2, cfg.Services["iam-egress"].Deploy.Replicas)
	init := cfg.Services["nats-init"]
	require.Equal(t, []string{"nats", "init", "--replicas=3"}, init.Command)
	require.Equal(t, "171798691840", init.Environment["IOT_IOTCTL_STREAM_BUDGET_BYTES"])
	eval := cfg.Services["rule-eval"].Environment
	require.Equal(t, "4", eval["IOT_RULE_WORKFLOW__ARCHIVE_RPC_PER_SECOND"])
	require.Equal(t, "549755813888", eval["IOT_RULE_WORKFLOW__ARCHIVE_RESERVED_BYTES"])
	require.NotContains(t, cfg.Services["rule-sink-default"].Environment, "IOT_RULE_WORKFLOW__ARCHIVE_RESERVED_BYTES")
	require.Equal(t, "262144", init.Environment["IOT_IOTCTL_P3__BLOCK_SIZE"])
	for _, node := range []string{"nats", "nats-2", "nats-3"} {
		require.Equal(t, "service_healthy", init.DependsOn[node].Condition, node)
		svc := cfg.Services[node]
		mounts := svc.Volumes
		require.True(t, svc.usesEnvFile("./data/secrets/p3/nats.env"), node)
		found := false
		for _, mount := range mounts {
			if mount.Target == "/etc/nats/nats-server.conf" {
				require.True(t, mount.ReadOnly)
				require.True(t, strings.HasSuffix(mount.Source, "/p3/nats-load.conf"))
				found = true
			}
		}
		require.True(t, found, node)
	}
	for _, name := range append(rolloutWorkloads(), "script-r0") {
		require.Equal(t, 2, cfg.Services[name].Deploy.Replicas, name)
	}
	// 多个副本不能映射同一个宿主端口。
	for name := range cfg.Services {
		if cfg.Services[name].Deploy.Replicas > 1 {
			require.Empty(t, cfg.Services[name].Ports, name)
		}
	}
	for name, slot := range map[string]string{"processor": "0", "processor-2": "1", "data-writer": ""} {
		env := cfg.Services[name].Environment
		prefix := "IOT_PROCESSOR_INGEST__"
		if name == "data-writer" {
			prefix = "IOT_DATA_WRITER__INGEST__"
			require.Equal(t, init.Environment["IOT_IOTCTL_NATS__SERVERS"], env[prefix+"PLAN_MAINTAINER_NATS__SERVERS"])
		} else {
			require.Equal(t, slot, env[prefix+"VERIFY_SLOT"])
			secret := "nats_" + strings.ReplaceAll(name, "-", "_") + "_password"
			require.Equal(t, "/run/secrets/"+secret, env["IOT_PROCESSOR_NATS__PASSWORD_FILE"])
			for _, item := range cfg.Services[name].Secrets {
				if strings.HasPrefix(item.Source, "nats_") {
					require.Equal(t, secret, item.Source)
				}
			}
		}
		require.Equal(t, "3", env[prefix+"REPLICAS"])
		require.Equal(t, init.Environment["IOT_IOTCTL_P3__BLOCK_SIZE"], env[prefix+"BLOCK_SIZE"])
		require.Equal(t, init.Environment["IOT_IOTCTL_P3__SOURCE_EPOCH_FILE"], env[prefix+"SOURCE_EPOCH_FILE"])
		require.Equal(t, init.Environment["IOT_IOTCTL_P3__BASELINE_PATH"], env[prefix+"BASELINE_PATH"])
	}
	checkComposeIsolation(t, cfg)
	checkComposeShutdown(t, cfg)
	checkRecoveryIsolation(t, cfg)
}

// Compose 的停止宽限须覆盖所有业务单元，叠加配置中的新副本也要逐个核对。
func checkComposeShutdown(t *testing.T, cfg composeConfig) {
	t.Helper()
	for name := range cfg.Services {
		if !slices.Equal(cfg.Services[name].Command, []string{"serve"}) || name == "obsdemo" {
			continue
		}
		want := 45 * time.Second
		switch {
		case name == "alarm" || name == "data-api" || name == "ota":
			want = 150 * time.Second
		case name == "data-writer" || strings.HasPrefix(name, "rule-") || strings.HasPrefix(name, "script-r"):
			want = 60 * time.Second
		case name == "apigw" || name == "command" || name == "push":
			want = 50 * time.Second
		case strings.HasPrefix(name, "connector-"):
			want = 180 * time.Second
		}
		got, err := time.ParseDuration(cfg.Services[name].GracePeriod)
		require.NoError(t, err, name)
		require.Equal(t, want, got, name)
	}
}

func checkComposeIsolation(t *testing.T, cfg composeConfig) {
	t.Helper()
	for name, network := range map[string]string{"rule-sink-default": "rule-outbound", "notify-egress": "notify-outbound", "script-r0": "rule-script"} {
		require.True(t, cfg.Networks[network].Internal)
		require.Equal(t, []string{network}, slices.Collect(maps.Keys(cfg.Services[name].Networks)), name)
		require.Empty(t, cfg.Services[name].Ports)
	}
	require.True(t, cfg.Networks["iam-outbound"].Internal)
	require.Empty(t, cfg.Services["iam-egress"].Ports)
	require.Contains(t, cfg.Services["local-ingress"].Networks, "iam-outbound")
	require.Equal(t, []string{"iam-outbound"}, slices.Collect(maps.Keys(cfg.Services["iam-egress"].Networks)))
	require.Contains(t, cfg.Services["iam"].Networks, "iam-outbound")
	for _, role := range []string{"local-ingress", "rule-eval", "notify-api", "alarm"} {
		for _, port := range cfg.Services[role].Ports {
			require.Equal(t, "127.0.0.1", port.IP)
		}
	}
}

// 两个 connector 节点在 Compose 中独立声明，Helm 则用同一个副本模板。
func composeWorkloads() []string {
	return append(slices.DeleteFunc(workloads(), func(s string) bool {
		return s == "connector"
	}), "connector-1", "connector-2")
}

// 不限并行度时，三个 NATS 进程会用满空闲核逐条唤醒，挤占同机的其他服务。空值表示交给运行时自动选择。
func TestComposeNATSParallelism(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		override []string
		want     string
	}{
		"默认": {want: "3"},
		"覆盖": {override: []string{"IOT_LOAD_NATS_PROCS=6"}, want: "6"},
		"自动": {override: []string{"IOT_LOAD_NATS_PROCS="}, want: ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := renderComposeFiles(t, []string{"-f", "docker-compose.load.yaml", "--profile", "infra"},
				append(tc.override, "IOT_LOAD_GATEWAY=172.17.0.1")...)
			for _, node := range []string{"nats", "nats-2", "nats-3"} {
				procs, ok := cfg.Services[node].Environment["GOMAXPROCS"]
				require.True(t, ok, node)
				require.Equal(t, tc.want, procs, node)
			}
		})
	}
}

func TestComposeTenantRollout(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	for _, tc := range []struct {
		name, internal, external string
	}{
		{"example", "*", "019ba570-0000-7000-8000-000000000001"},
		{"internal", tenant, ""},
		{"disabled", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var overrides []string
			if tc.name != "example" {
				overrides = []string{
					"IOT_P3_ROLLOUT_INTERNAL=" + tc.internal, "IOT_P3_ROLLOUT_EXTERNAL=" + tc.external,
					"IOT_P3_RULE_CONFIG=" + filepath.Join(root, "rule.yaml"),
					"IOT_P3_COMMAND_CONFIG=" + filepath.Join(root, "command.yaml"),
				}
			}
			cfg := renderCompose(t, overrides...)
			for _, name := range rolloutWorkloads() {
				checkTenantRollout(t, name, cfg.Services[name].Environment, tc.internal, tc.external)
			}
			for _, name := range []string{"rule-eval", "rule-migrate", "command", "command-migrate"} {
				path := cfg.Services[name].Volumes[0]
				require.True(t, path.ReadOnly)
				if tc.name == "example" || strings.HasSuffix(name, "-migrate") {
					require.NotEqual(t, root, filepath.Dir(path.Source))
				} else {
					require.Equal(t, filepath.Join(root, serviceName(name)+".yaml"), path.Source)
				}
			}
		})
	}
}

func purgeWorkload(name string) bool {
	switch name {
	case "iam", "product", "device", "pki", "command", "scheduler", "alarm", "rule-eval", "notify-api", "data-writer", "ota":
		return true
	}
	return false
}

func TestComposeMigrationAccess(t *testing.T) {
	t.Parallel()
	cfg := renderCompose(t)
	checkComposeIsolation(t, cfg)
	checkComposeShutdown(t, cfg)
	checkRecoveryIsolation(t, cfg)
	names := func(s composeService) []string {
		result := make([]string, 0, len(s.Secrets))
		for _, item := range s.Secrets {
			result = append(result, item.Source)
		}
		return result
	}
	for _, name := range []string{"iam", "alarm", "device", "data-writer", "data-api"} {
		require.Equal(t, "service_completed_successfully", cfg.Services[name].DependsOn["s3-init"].Condition, name)
	}
	for name, svc := range cfg.Services {
		if name == "purge-pg-init" {
			require.ElementsMatch(t, []string{"pg_superuser_password", "pg_purge_password"}, names(svc))
			continue
		}
		key := "IOT_" + strings.ToUpper(serviceName(name)) + "_PURGE__DB__PASSWORD_FILE"
		if purgeWorkload(name) {
			require.Contains(t, names(svc), "pg_purge_password", name)
			require.Equal(t, "/run/secrets/pg_purge_password", svc.Environment[key], name)
		} else {
			require.NotContains(t, names(svc), "pg_purge_password", name)
			require.NotContains(t, svc.Environment, key, name)
		}
	}
	for _, name := range []string{"command", "processor", "apigw"} {
		require.Equal(t, "service_completed_successfully", cfg.Services[name].DependsOn["p3-consumers-ready"].Condition, name)
	}
	ota := cfg.Services["ota"]
	require.Len(t, ota.Ports, 2)
	for _, name := range []string{"nats", "nats-box"} {
		peer := cfg.Services[name]
		require.True(t, peer.usesEnvFile("./data/secrets/p4/nats.env"), name)
		require.False(t, peer.usesEnvFile("./data/secrets/p4/s3.env"), name)
	}
	for _, port := range ota.Ports {
		require.Equal(t, "127.0.0.1", port.IP)
	}
	for _, dependency := range []string{"ota-migrate", "nats-init"} {
		require.Equal(t, "service_completed_successfully", ota.DependsOn[dependency].Condition)
	}
	mounts := map[string]string{"NATS__PASSWORD": "nats_ota_password"}
	mounts["SERVICE_TOKEN__KEYS__OTADEV1__PRIVATE_KEY"] = "principal_otadev1_key"
	mounts["SIGNING__KEYS__OTA202601__PRIVATE_KEY"] = "ota202601_key"
	mounts["SIGNING__KEYS__OTA202601__PUBLIC_KEY"] = "ota202601_pub"
	for env, secret := range mounts {
		require.Equal(t, "/run/secrets/"+secret, ota.Environment["IOT_OTA_"+env+"_FILE"])
		require.Contains(t, names(ota), secret)
		for name, other := range cfg.Services {
			if name != "ota" {
				require.NotContains(t, names(other), secret, name)
			}
		}
	}
	for _, name := range append(migrationServices(), "ota") {
		m := cfg.Services[name+"-migrate"]
		require.Equal(t, []string{"migrate", "up"}, m.Command)
		require.ElementsMatch(t, []string{"pg_migrator_password", "dev-secret.sha256"}, names(m))
		prefix := "IOT_" + strings.ToUpper(name) + "_"
		require.Equal(t, map[string]string{
			prefix + "APP__DEV_SECRET_SHA256_FILE": "/run/secrets/dev-secret.sha256",
			prefix + "MIGRATE__PASSWORD_FILE":      "/run/secrets/pg_migrator_password",
		}, m.Environment)
	}
	for _, name := range []string{"scheduler", "rule", "alarm", "notify"} {
		job := cfg.Services[name+"-partitions"]
		require.Equal(t, []string{"migrate", "partitions"}, job.Command)
		require.ElementsMatch(t, names(cfg.Services[name+"-migrate"]), names(job))
		require.Equal(t, cfg.Services[name+"-migrate"].Environment, job.Environment)
	}
	for name, want := range map[string][]string{
		"notify-egress":     {"principal_notifyegressdev1_key"},
		"iam-egress":        {"principal_iamegressdev1_pub"},
		"rule-sink-default": {"pg_rule_sink_default_password", "nats_rule_sink_default_password", "principal_rulesinkdev1_key"},
		"script-r0":         {"principal_scriptr0dev1_key", "principal_ruledev1_pub"},
	} {
		require.ElementsMatch(t, append(want, "dev-secret.sha256"), names(cfg.Services[name]), name)
	}
	// 只有 IAM 与 command 的常驻进程需要迁移连接维护分区。检查展开后的每个副本和独立单元。
	for _, name := range append(composeWorkloads(), "ota") {
		s, ok := cfg.Services[name]
		require.True(t, ok, "缺少 %s", name)
		var migrationEnv []string
		for key := range s.Environment {
			if strings.Contains(key, "_MIGRATE__") {
				migrationEnv = append(migrationEnv, key)
			}
		}
		if name == "iam" || name == "command" {
			file := "IOT_" + strings.ToUpper(name) + "_MIGRATE__PASSWORD_FILE"
			require.Equal(t, []string{file}, migrationEnv, name)
			require.Contains(t, names(s), "pg_migrator_password", name)
			require.Equal(t, "/run/secrets/pg_migrator_password", s.Environment[file], name)
		} else {
			require.NotContains(t, names(s), "pg_migrator_password", name)
			require.Empty(t, migrationEnv, name)
		}
	}
	// 两个单元复用配置文件，但 NATS、Valkey 和 TDengine 的身份、口令以及 TDengine 端点独立。
	for _, role := range []struct{ unit, user, endpoint string }{
		{"api", "reader", "tdengine-reader-adapter:6041"},
		{"writer", "writer", "tdengine:6041"},
	} {
		workload := "data-" + role.unit
		s := cfg.Services[workload]
		require.Equal(t, role.unit, s.Environment["IOT_DATA_UNITS"])
		require.Equal(t, workload, s.Environment["IOT_DATA_NATS__USER"])
		require.Equal(t, workload, s.Environment["IOT_DATA_CACHE__USERNAME"])
		require.Equal(t, "iot_"+role.user, s.Environment["IOT_DATA_TDENGINE__USER"])
		require.Equal(t, role.endpoint, s.Environment["IOT_DATA_TDENGINE__ENDPOINTS"])
		mounts := []string{"dev-secret.sha256", "s3_data_" + role.unit + "_secret_key", "principal_datadev1_key"}
		for section, secret := range map[string]string{
			"NATS":     "nats_data_" + role.unit + "_password",
			"CACHE":    "valkey_data_" + role.unit + "_password",
			"TDENGINE": "tdengine_" + role.user + "_password",
		} {
			require.Equal(t, "/run/secrets/"+secret, s.Environment["IOT_DATA_"+section+"__PASSWORD_FILE"])
			mounts = append(mounts, secret)
		}
		if role.unit == "api" {
			mounts = append(mounts, "principal_apigwdev1_pub", "principal_ruledev1_pub", "pg_app_password", "pg_platform_password", "data_pagination_key")
		} else {
			mounts = append(mounts, "ingest_source_epoch", "latest_proof_epoch", "nats_ingest_plan_maintainer_password", "pg_data_writer_password", "pg_purge_password")
		}
		require.ElementsMatch(t, mounts, names(s), workload)
	}
	// IAM 工具作业保留其余配置与各自独立的附加凭据。
	const migrateFile = "IOT_IAM_MIGRATE__PASSWORD_FILE"
	iam := cfg.Services["iam"]
	base := names(iam)
	require.Contains(t, base, "iam_jwt_iamdev1")
	require.Contains(t, base, "pg_migrator_password")
	require.Equal(t, "/run/secrets/pg_migrator_password", iam.Environment[migrateFile])
	serveOnly := []string{"pg_migrator_password", "pg_purge_password", "principal_iamegressdev1_key", "s3_iam_secret_key", "principal_processordev1_pub", "principal_schedulerdev1_pub", "principal_otadev1_pub"}
	for _, field := range serveOnly {
		require.Contains(t, base, field)
	}
	base = slices.DeleteFunc(base, func(key string) bool { return slices.Contains(serveOnly, key) })
	for job, extra := range map[string]string{
		"iam-bootstrap":  "iam_bootstrap_password",
		"iam-seed":       "iam_seed_password",
		"iam-dek-rewrap": "pg_platform_password",
	} {
		s := cfg.Services[job]
		require.NotContains(t, base, extra)
		require.ElementsMatch(t, append([]string{extra}, base...), names(s), job)
		require.NotContains(t, s.Environment, migrateFile, job)
		want := maps.Clone(iam.Environment)
		delete(want, migrateFile)
		delete(want, "IOT_IAM_PURGE__DB__PASSWORD_FILE")
		for _, prefix := range []string{"EXTERNAL_IDENTITY__", "OSS__", "PRINCIPAL_TOKEN__KEYS__PROCESSORDEV1__", "PRINCIPAL_TOKEN__KEYS__OTADEV1__", "PRINCIPAL_TOKEN__KEYS__SCHEDULERDEV1__"} {
			maps.DeleteFunc(want, func(k, _ string) bool { return strings.HasPrefix(k, "IOT_IAM_"+prefix) })
		}
		if job == "iam-dek-rewrap" {
			want["IOT_IAM_DB_PLATFORM__DSN"] = "postgres://iam_platform@postgres:5432/iot_iam?sslmode=disable"
			want["IOT_IAM_DB_PLATFORM__PASSWORD_FILE"] = "/run/secrets/pg_platform_password"
		}
		require.True(t, maps.Equal(want, s.Environment), "%s 的环境变量与预期不符", job)
	}
}

// TestComposeServiceConfig 重建开发编排里的挂载与服务环境，只使用随机材料。
// 直接加载每个工作负载实际挂载的配置文件，覆盖角色切换和泄漏检查。
func TestComposeServiceConfig(t *testing.T) {
	t.Parallel()
	cfg := renderCompose(t)
	require.Contains(t, cfg.Services["postgres"].Command, "max_connections=500")
	require.Empty(t, cfg.Services["iam-egress"].Ports)
	require.Contains(t, cfg.Services["local-ingress"].Networks, "iam-outbound")
	for name, expected := range map[string][]string{"ota": {"19036", "19136"}, "local-ingress": {"19037", "19137"}} {
		ports := cfg.Services[name].Ports
		published := make([]string, 0, len(ports))
		for _, port := range ports {
			require.Equal(t, "127.0.0.1", port.IP, name)
			published = append(published, port.Published)
		}
		require.Subset(t, published, expected, name)
	}
	signing := map[string]string{"jwt": "iamdev1"}
	for _, service := range cfg.Services {
		for _, secret := range service.Secrets {
			if kid, ok := strings.CutPrefix(secret.Source, "principal_"); ok {
				kid, _, _ = strings.Cut(kid, "_")
				signing[kid] = kid
			}
		}
	}
	keys := signingKeys(t, signing)
	mqtt := mqttFiles(t)
	for _, name := range composeWorkloads() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			svc := cfg.Services[name]
			service := serviceName(name)
			if strings.HasPrefix(name, "connector-") {
				service = "connector"
			}
			dir := t.TempDir()
			mounts := map[string]string{}
			for _, secret := range svc.Secrets {
				item := secret.Source
				require.True(t, filepath.IsLocal(item))
				f := filepath.Join(dir, item)
				require.NoError(t, os.WriteFile(f, composeCredential(t, item, keys, mqtt), 0o600))
				mounts["/run/secrets/"+item] = f
			}
			var config string
			for _, vol := range svc.Volumes {
				require.True(t, vol.ReadOnly)
				switch vol.Target {
				case "/etc/iot/" + service + ".yaml":
					config = vol.Source
					root, err := filepath.Abs("../../configs")
					require.NoError(t, err)
					source, err := filepath.EvalSymlinks(filepath.Dir(config))
					require.NoError(t, err)
					require.Equal(t, root, source)
				case "/var/lib/starling":
					f := filepath.Join(dir, "baseline.json")
					require.NoError(t, os.WriteFile(f, ingestFiles(t, 4096)["baseline.json"], 0o600))
					mounts[vol.Target+"/ingest/baseline.json"] = f
				default:
					t.Fatalf("工作负载 %s 未声明挂载点 %s", name, vol.Target)
				}
			}
			require.NotEmpty(t, config)
			if service == "connector" {
				// MQTT 证书路径直接写在 YAML 中，临时配置仅将绝对挂载路径映射到本次测试目录。
				data, err := os.ReadFile(config)
				require.NoError(t, err)
				config = filepath.Join(dir, "connector.yaml")
				data = []byte(strings.ReplaceAll(string(data), "/run/secrets/", dir+"/"))
				require.NoError(t, os.WriteFile(config, data, 0o600))
			}
			env := make([]string, 0, len(svc.Environment))
			for key, value := range svc.Environment {
				if strings.HasSuffix(key, "_FILE") || strings.HasSuffix(key, "__BASELINE_PATH") {
					require.Contains(t, mounts, value)
					value = mounts[value]
				}
				env = append(env, key+"="+value)
			}
			loaded, err := load(service, config, env)
			require.NoError(t, err)
			grace, err := time.ParseDuration(svc.GracePeriod)
			require.NoError(t, err, name)
			checkProcessShutdown(t, name, loaded, grace)
			require.Equal(t, "dev", loaded.Env)
			require.Equal(t, ":9090", loaded.Admin.Addr)
		})
	}
}

func composeCredential(t *testing.T, name string, keys map[string]string, mqtt map[string][]byte) []byte {
	t.Helper()
	switch name {
	case "mqtt_tls_cert":
		return mqtt["tls.crt"]
	case "mqtt_tls_key":
		return mqtt["tls.key"]
	case "mqtt_client_ca":
		return mqtt["ca.crt"]
	case "iam_jwt_iamdev1":
		return []byte(keys["IAMDEV1__PRIVATE_KEY"])
	case "pki_kek_primary":
		return []byte("1")
	case "ingest_source_epoch":
		return []byte(sourceEpoch)
	case "latest_proof_epoch":
		return []byte(proofEpoch)
	}
	if key, ok := strings.CutPrefix(name, "principal_"); ok {
		kid, usage, ok := strings.Cut(key, "_")
		require.True(t, ok)
		property := strings.ToUpper(kid) + map[string]string{"key": "__PRIVATE_KEY", "pub": "__PUBLIC_KEY"}[usage]
		require.Contains(t, keys, property)
		return []byte(keys[property])
	}
	if strings.HasSuffix(name, "_kek") {
		b := make([]byte, 32)
		_, err := rand.Read(b)
		require.NoError(t, err)
		return []byte("1:" + base64.StdEncoding.EncodeToString(b))
	}
	return []byte(credential(t, keys, name))
}
