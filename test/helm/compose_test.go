//go:build helm

package helm_test

import (
	"encoding/json/v2"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestComposeMigrationAccess(t *testing.T) {
	t.Parallel()
	file, err := filepath.Abs("../../deploy/compose/docker-compose.yaml")
	require.NoError(t, err)
	source, err := os.ReadFile(file)
	require.NoError(t, err)
	// Compose 2.38 带 --no-env-resolution 时仍要求 env_file 存在。在临时项目目录中放置同名空文件，
	// 检查不依赖 make env 的产物。
	project := t.TempDir()
	for _, name := range regexp.MustCompile(`\./data/secrets/[\w./-]+\.env\b`).FindAllString(string(source), -1) {
		path := filepath.Join(project, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, nil, 0o600))
	}
	// 必须检查 Compose 完成 extends、YAML 合并与 !reset 后的结果。只解析示例，不加载本地口令文件。
	cmd := exec.CommandContext(t.Context(), "docker", "compose", "--file", file, "--project-directory", project,
		"--env-file", filepath.Join(filepath.Dir(file), ".env.example"),
		"--profile", "*", "config", "--no-env-resolution", "--format", "json")
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, stderr.String())

	type service struct {
		Command     []string          `json:"command"`
		Environment map[string]string `json:"environment"`
		Secrets     []struct {
			Source string `json:"source"`
		} `json:"secrets"`
	}
	var cfg struct {
		Services map[string]service `json:"services"`
	}
	require.NoError(t, json.Unmarshal(out, &cfg))
	names := func(s service) []string {
		result := make([]string, 0, len(s.Secrets))
		for _, item := range s.Secrets {
			result = append(result, item.Source)
		}
		return result
	}
	for _, name := range migrationServices() {
		m := cfg.Services[name+"-migrate"]
		require.Equal(t, []string{"migrate", "up"}, m.Command)
		require.ElementsMatch(t, []string{"pg_migrator_password", "dev-secret.sha256"}, names(m))
		prefix := "IOT_" + strings.ToUpper(name) + "_"
		require.Equal(t, map[string]string{
			prefix + "APP__DEV_SECRET_SHA256_FILE": "/run/secrets/dev-secret.sha256",
			prefix + "MIGRATE__PASSWORD_FILE":      "/run/secrets/pg_migrator_password",
		}, m.Environment)
	}
	// 只有 IAM 与 command 的常驻进程需要迁移连接维护分区。检查展开后的每个副本和独立单元。
	for _, name := range append(workloads(), "connector-1", "connector-2") {
		if name == "connector" {
			continue // Compose 单列两个节点
		}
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
		mounts := []string{"dev-secret.sha256", "pg_app_password", "principal_datadev1_key"}
		for section, secret := range map[string]string{
			"NATS":     "nats_data_" + role.unit + "_password",
			"CACHE":    "valkey_data_" + role.unit + "_password",
			"TDENGINE": "tdengine_" + role.user + "_password",
		} {
			require.Equal(t, "/run/secrets/"+secret, s.Environment["IOT_DATA_"+section+"__PASSWORD_FILE"])
			mounts = append(mounts, secret)
		}
		if role.unit == "api" {
			mounts = append(mounts, "principal_apigwdev1_pub", "pg_platform_password", "data_pagination_key")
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
	base = slices.DeleteFunc(base, func(key string) bool { return key == "pg_migrator_password" })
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
		if job == "iam-dek-rewrap" {
			want["IOT_IAM_DB_PLATFORM__DSN"] = "postgres://iam_platform@postgres:5432/iot_iam?sslmode=disable"
			want["IOT_IAM_DB_PLATFORM__PASSWORD_FILE"] = "/run/secrets/pg_platform_password"
		}
		require.True(t, maps.Equal(want, s.Environment), "%s 的环境变量与预期不符", job)
	}
}
