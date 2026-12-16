//go:build helm

// Package helm_test 用服务自身的配置加载入口验证 Helm 渲染结果，无需连接集群或读取真实凭据。
package helm_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/conf"
	apigw "github.com/linxin2429/Starling/services/apigw/conf"
	device "github.com/linxin2429/Starling/services/device/conf"
	iam "github.com/linxin2429/Starling/services/iam/conf"
	pki "github.com/linxin2429/Starling/services/pki/conf"
	product "github.com/linxin2429/Starling/services/product/conf"
)

const chart = "../../deploy/helm/starling"

type containerSpec struct {
	Name         string
	Args         []string
	Env          []struct{ Name, Value string }
	VolumeMounts []struct {
		Name string
		Path string `yaml:"mountPath"`
	} `yaml:"volumeMounts"`
}

type podSpec struct {
	Containers []containerSpec
	Volumes    []struct {
		Name   string
		Secret struct {
			Name  string `yaml:"secretName"`
			Items []struct{ Key, Path string }
		}
		ConfigMap struct {
			Items []struct{ Key, Path string }
		} `yaml:"configMap"`
	}
}

type resource struct {
	Kind string
	Spec struct {
		Template struct{ Spec podSpec }
		Target   struct{ Name string }
		Data     []struct {
			SecretKey string                         `yaml:"secretKey"`
			RemoteRef struct{ Key, Property string } `yaml:"remoteRef"`
		}
	}
}

type release struct {
	KeyIDs  map[string]string `yaml:"keyIDs"`
	pods    map[string]podSpec
	jobs    map[string]podSpec
	secrets map[string]map[string]string
}

func chartServices() []string {
	return []string{iam.Name, product.Name, device.Name, pki.Name, apigw.Name}
}

func TestServiceConfig(t *testing.T) {
	t.Parallel()
	services := chartServices()
	for _, env := range []string{app.EnvStaging, app.EnvProd} {
		t.Run(env, func(t *testing.T) {
			t.Parallel()
			r := render(t, env)
			keys := signingKeys(t, r.KeyIDs)
			require.Len(t, r.pods, len(services))
			require.Len(t, r.jobs, len(services)-1)
			require.Len(t, r.secrets, len(r.pods)+len(r.jobs))
			for _, service := range services {
				t.Run(service, func(t *testing.T) {
					t.Parallel()
					cfg := serviceFile(t, service, r.KeyIDs)
					vars, files := r.project(t, r.pods[service], keys)
					loaded, err := load(service, cfg, vars)
					require.NoError(t, err)
					require.Equal(t, service, loaded.Name)
					require.Equal(t, env, loaded.Env)
					require.True(t, loaded.StrictSecrets())
					// 将每个值分别加入拒绝清单，确认真实加载器把每份投影读到了预期的字段，
					// 包括口令可选的 DB、NATS 等。可捕获拼错变量名后静默忽略的情况。
					checkFingerprints(t, service, cfg, vars, files)
					if service != apigw.Name {
						checkMigration(t, r, service, cfg, env)
					}
				})
			}
		})
	}
}

func render(t *testing.T, env string, overrides ...string) release {
	t.Helper()
	r := release{pods: map[string]podSpec{}, jobs: map[string]podSpec{}, secrets: map[string]map[string]string{}}
	values, err := os.ReadFile(chart + "/values.yaml")
	require.NoError(t, err)
	require.NoError(t, yaml.Unmarshal(values, &r))
	args := []string{"template", "p1", chart}
	prefix := "starling/staging"
	if env == app.EnvProd {
		prefix = "p1/prod"
		args = append(args, "--set-string", "environment=prod", "--set-string", "externalSecrets.prefix="+prefix)
		for _, name := range chartServices() {
			digest := fmt.Sprintf("image.digests.%s=sha256:%x", name, sha256.Sum256([]byte(name)))
			args = append(args, "--set-string", digest)
		}
		// 生产使用另一组 kid，确保模板和配置不会暗中依赖预发布默认值。
		for name := range r.KeyIDs {
			r.KeyIDs[name] = "next" + name
			args = append(args, "--set-string", "keyIDs."+name+"="+r.KeyIDs[name])
		}
	}
	for _, override := range overrides {
		args = append(args, "--set-string", override)
	}
	r.read(t, args, prefix, "serve")
	args[1] = "p1-access"
	r.read(t, append(args, "--set-string", "migrationAccessFor=p1"), prefix, "migrate")
	return r
}

func (r release) read(t *testing.T, args []string, prefix, role string) {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "helm", args...).Output()
	if e, ok := errors.AsType[*exec.ExitError](err); ok {
		t.Fatalf("helm template 失败：%s", e.Stderr)
	}
	require.NoError(t, err)
	decoder := yaml.NewDecoder(bytes.NewReader(out))
	for {
		var doc resource
		err := decoder.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		switch doc.Kind {
		case "Deployment", "Job":
			pod := doc.Spec.Template.Spec
			require.Len(t, pod.Containers, 1)
			c := pod.Containers[0]
			pods, expected := r.pods, []string{"serve"}
			if doc.Kind == "Job" {
				pods, expected = r.jobs, []string{"migrate", "up"}
			}
			require.Equal(t, expected, c.Args)
			require.NotContains(t, pods, c.Name)
			pods[c.Name] = pod
		case "ExternalSecret":
			service := strings.TrimSuffix(strings.TrimPrefix(doc.Spec.Target.Name, "p1-"), "-migrate")
			require.Contains(t, chartServices(), service)
			props := map[string]string{}
			for _, field := range doc.Spec.Data {
				require.Equal(t, prefix+"/"+service+"/"+role, field.RemoteRef.Key)
				require.NotContains(t, props, field.SecretKey)
				props[field.SecretKey] = field.RemoteRef.Property
			}
			require.NotContains(t, r.secrets, doc.Spec.Target.Name)
			r.secrets[doc.Spec.Target.Name] = props
		}
	}
}

// project 按 ExternalSecret 的属性、Secret 卷的投影路径和挂载目录还原 *_FILE。
// 只有真实存在于卷中的文件可被使用，绝不按环境变量名称补造缺失值。
func (r release) project(t *testing.T, pod podSpec, keys map[string]string) ([]string, map[string]string) {
	t.Helper()
	require.Len(t, pod.Containers, 1)
	container := pod.Containers[0]
	service := container.Name
	mounts := map[string]string{}
	for _, mount := range container.VolumeMounts {
		mounts[mount.Name] = mount.Path
	}
	dir := t.TempDir()
	var configPath string
	paths := map[string]string{}
	files := map[string]string{}
	for _, volume := range pod.Volumes {
		for _, item := range volume.ConfigMap.Items {
			if item.Key == service+".yaml" {
				configPath = path.Join(mounts[volume.Name], item.Path)
			}
		}
		if volume.Secret.Name == "" {
			continue
		}
		require.Contains(t, mounts, volume.Name)
		props := r.secrets[volume.Secret.Name]
		for _, item := range volume.Secret.Items {
			property := props[item.Key]
			require.Equal(t, item.Key, property)
			require.True(t, filepath.IsLocal(property))
			file := filepath.Join(dir, property)
			require.NoError(t, os.WriteFile(file, []byte(credential(t, keys, property)+"\n"), 0o600))
			paths[path.Join(mounts[volume.Name], item.Path)] = file
			files[property] = file
		}
	}
	require.Equal(t, "/etc/iot/"+service+".yaml", configPath)
	vars := make([]string, 0, len(container.Env))
	for _, variable := range container.Env {
		value := variable.Value
		if strings.HasSuffix(variable.Name, "_FILE") {
			require.Contains(t, paths, value, "%s", variable.Name)
			value = paths[value]
		}
		vars = append(vars, variable.Name+"="+value)
	}
	return vars, files
}

func load(service, file string, vars []string) (app.Config, error) {
	opt := conf.WithEnviron(func() []string { return vars })
	switch service {
	case iam.Name:
		c, err := iam.LoadConfig(file, opt)
		return c.App, err
	case apigw.Name:
		c, err := apigw.LoadConfig(file, opt)
		return c.App, err
	case device.Name:
		c, err := device.LoadConfig(file, opt)
		return c.App, err
	case product.Name:
		c, err := product.LoadConfig(file, opt)
		return c.App, err
	case pki.Name:
		c, err := pki.LoadConfig(file, opt)
		return c.App, err
	default:
		return app.Config{}, fmt.Errorf("未登记服务 %q", service)
	}
}

// checkMigration 验证独立访问层产生的迁移凭据足以加载四个作业。
func checkMigration(t *testing.T, r release, service, cfg, env string) {
	t.Helper()
	vars, files := r.project(t, r.jobs[service], nil)
	require.Len(t, files, 2)
	require.Contains(t, files, "APP__DEV_SECRET_SHA256")
	require.Contains(t, files, "MIGRATE__PASSWORD")
	loaded, err := loadMigration(service, cfg, vars)
	require.NoError(t, err)
	require.Equal(t, env, loaded.Env)
	checkDenied(t, service, cfg, vars, files, loadMigration)
}

func loadMigration(service, file string, vars []string) (app.Config, error) {
	opt := conf.WithEnviron(func() []string { return vars })
	switch service {
	case iam.Name:
		c, err := iam.LoadMigration(file, opt)
		return c.App, err
	case product.Name:
		c, err := product.LoadMigration(file, opt)
		return c.App, err
	case device.Name:
		c, err := device.LoadMigration(file, opt)
		return c.App, err
	case pki.Name:
		c, err := pki.LoadMigration(file, opt)
		return c.App, err
	default:
		return app.Config{}, fmt.Errorf("未登记迁移服务 %q", service)
	}
}

func checkFingerprints(t *testing.T, service, cfg string, vars []string, files map[string]string) {
	t.Helper()
	const list = "APP__DEV_SECRET_SHA256"
	require.Contains(t, files, list)
	require.Contains(t, files, "NATS__PASSWORD")
	if service != apigw.Name {
		require.Contains(t, files, "DB__PASSWORD")
	}
	switch service {
	case iam.Name:
		require.Contains(t, files, "DB_DEK__PASSWORD")
		require.Contains(t, files, "MIGRATE__PASSWORD")
	case device.Name, pki.Name:
		require.Contains(t, files, "DB_PLATFORM__PASSWORD")
	}
	checkDenied(t, service, cfg, vars, files, load)
}

func checkDenied(t *testing.T, service, cfg string, vars []string, files map[string]string, read func(string, string, []string) (app.Config, error)) {
	t.Helper()
	const list = "APP__DEV_SECRET_SHA256"
	for key, file := range files {
		if key == list {
			continue
		}
		value, err := os.ReadFile(file)
		require.NoError(t, err)
		secret := bytes.TrimRight(value, "\r\n")
		digest := fmt.Sprintf("%x\n", sha256.Sum256(secret))
		require.NoError(t, os.WriteFile(files[list], []byte(digest), 0o600))
		_, err = read(service, cfg, vars)
		field := strings.ToLower(strings.ReplaceAll(key, "__", "."))
		require.ErrorContains(t, err, field+": 命中禁止使用的密钥指纹")
		require.False(t, strings.Contains(err.Error(), string(secret)), "%s 的错误泄露了凭据", field)
	}
}
