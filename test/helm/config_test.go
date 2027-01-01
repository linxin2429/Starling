//go:build helm

// Package helm_test 用服务自身的配置加载入口验证 Helm 渲染结果，无需连接集群或读取真实凭据。
package helm_test

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	alarm "github.com/linxin2429/Starling/services/alarm/conf"
	apigw "github.com/linxin2429/Starling/services/apigw/conf"
	command "github.com/linxin2429/Starling/services/command/conf"
	connector "github.com/linxin2429/Starling/services/connector/conf"
	data "github.com/linxin2429/Starling/services/data/conf"
	device "github.com/linxin2429/Starling/services/device/conf"
	iam "github.com/linxin2429/Starling/services/iam/conf"
	notify "github.com/linxin2429/Starling/services/notify/conf"
	pki "github.com/linxin2429/Starling/services/pki/conf"
	processor "github.com/linxin2429/Starling/services/processor/conf"
	product "github.com/linxin2429/Starling/services/product/conf"
	push "github.com/linxin2429/Starling/services/push/conf"
	rule "github.com/linxin2429/Starling/services/rule/conf"
	scheduler "github.com/linxin2429/Starling/services/scheduler/conf"
	script "github.com/linxin2429/Starling/services/script/conf"
)

const chart = "../../deploy/helm/starling"

type containerSpec struct {
	Name string
	Args []string
	Env  []struct {
		Name, Value string
		ValueFrom   struct {
			FieldRef struct {
				Path string `yaml:"fieldPath"`
			} `yaml:"fieldRef"`
		} `yaml:"valueFrom"`
	}
	VolumeMounts []struct {
		Name        string
		Path        string `yaml:"mountPath"`
		SubPathExpr string `yaml:"subPathExpr"`
	} `yaml:"volumeMounts"`
}

type (
	item    struct{ Key, Path string }
	podSpec struct {
		GracePeriod int `yaml:"terminationGracePeriodSeconds"`
		Containers  []containerSpec
		Volumes     []struct {
			Name   string
			Secret struct {
				Name  string `yaml:"secretName"`
				Items []item
			}
			ConfigMap struct {
				Items []item
			} `yaml:"configMap"`
		}
	}
)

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
	return []string{
		iam.Name, product.Name, device.Name, pki.Name, apigw.Name, connector.Name, scheduler.Name,
		data.Name, push.Name, command.Name, processor.Name, script.Name, rule.Name, notify.Name, alarm.Name,
	}
}

// 配置加载后再核对实际进程时限，防止共享配置覆盖另一个单元的退出预算。
func checkProcessShutdown(t *testing.T, name string, cfg app.Config, grace time.Duration) {
	t.Helper()
	timeout := 30 * time.Second
	switch {
	case name == "data-api" || name == "alarm":
		timeout = 120 * time.Second
	case name == "data-writer" || strings.HasPrefix(name, "rule-") || strings.HasPrefix(name, "script-r"):
		timeout = 45 * time.Second
	case name == "notify-api" || name == "notify-egress":
		require.Equal(t, 5*time.Second, cfg.Shutdown.DrainDelay, name)
	case name == "apigw" || name == "command" || name == "push":
		timeout = 40 * time.Second
	case strings.HasPrefix(name, "connector"):
		timeout = 150 * time.Second
	}
	require.Equal(t, timeout, cfg.Shutdown.Timeout, name)
	require.Less(t, cfg.Shutdown.DrainDelay+cfg.Shutdown.Timeout, grace, name)
}

func TestServiceConfig(t *testing.T) {
	t.Parallel()
	services := workloads()
	for _, env := range []string{app.EnvStaging, app.EnvProd} {
		t.Run(env, func(t *testing.T) {
			t.Parallel()
			r := render(t, env)
			keys := signingKeys(t, r.KeyIDs)
			require.Len(t, r.pods, len(services))
			require.Len(t, r.jobs, len(migrationServices()))
			require.Len(t, r.secrets, len(r.pods)+len(r.jobs)+2)
			for _, workload := range services {
				t.Run(workload, func(t *testing.T) {
					t.Parallel()
					service := serviceName(workload)
					cfg := serviceFile(t, workload, r.KeyIDs)
					vars, files := r.project(t, r.pods[workload], keys)
					loaded, err := load(service, cfg, vars)
					require.NoError(t, err)
					identity := service
					if workload == "notify-egress" || workload == "iam-egress" {
						identity = workload
					}
					require.Equal(t, identity, loaded.Name)
					require.Equal(t, env, loaded.Env)
					require.True(t, loaded.StrictSecrets())
					require.Equal(t, ":9090", loaded.Admin.Addr)
					require.True(t, loaded.Telemetry.Enabled)
					require.Equal(t, "otel-collector.monitoring.svc:4317", loaded.Telemetry.Endpoint)
					checkProcessShutdown(t, workload, loaded, time.Duration(r.pods[workload].GracePeriod)*time.Second)
					// 将每个值分别加入拒绝清单，确认真实加载器把每份投影读到了预期的字段，
					// 包括口令可选的 DB、NATS 等。可捕获拼错变量名后静默忽略的情况。
					checkRuntime(t, workload, cfg, vars, r.KeyIDs["iam"])
					if slices.Contains(rolloutWorkloads(), workload) {
						prefix := "IOT_" + strings.ToUpper(service) + "_ROLLOUT__"
						for _, key := range []string{"INTERNAL=*", "EXTERNAL=" + tenant} {
							_, err := load(service, cfg, append(slices.Clip(vars), prefix+key))
							require.ErrorContains(t, err, "rollout.")
						}
					}
					checkFingerprints(t, workload, cfg, vars, files)
				})
			}
			for _, service := range migrationServices() {
				t.Run(service+"-migrate", func(t *testing.T) {
					t.Parallel()
					checkMigration(t, r, service, migrationFile(t, service), env)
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
		args = append(args, "--set-string", "environment=prod", "--set-string", "externalSecrets.prefix="+prefix, "--set-string", "sink.groups.default.tenants={"+tenant+"}")
		for _, name := range chartServices() {
			digest := fmt.Sprintf("image.digests.%s=sha256:%x", name, sha256.Sum256([]byte(name)))
			args = append(args, "--set-string", digest)
		}
		// 生产使用另一组 kid，确保模板和配置不会暗中依赖预发布默认值。
		for name := range r.KeyIDs {
			r.KeyIDs[name] = "next" + strings.ReplaceAll(name, "-", "")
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
		case "Deployment", "StatefulSet", "Job":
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
			service := strings.TrimPrefix(doc.Spec.Target.Name, "p1-")
			if role == "migrate" {
				require.True(t, strings.HasSuffix(service, "-migrate"))
				service = strings.TrimSuffix(service, "-migrate")
				require.Contains(t, migrationServices(), service)
			} else if service != "ingest-plan-maintainer" && service != "processor-slots" {
				require.Contains(t, chartServices(), serviceName(service))
			}
			props := map[string]string{}
			for _, field := range doc.Spec.Data {
				remote := service
				if service == "processor-slots" {
					remote = "processor-" + strings.TrimPrefix(field.SecretKey, "slot-")
					require.Equal(t, "NATS__PASSWORD", field.RemoteRef.Property)
				}
				require.Equal(t, prefix+"/"+remote+"/"+role, field.RemoteRef.Key)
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
	service := serviceName(container.Name)
	mounts := map[string]string{}
	for _, mount := range container.VolumeMounts {
		mounts[mount.Name] = mount.Path
		if mount.Name == "nats-slot" {
			require.Equal(t, "slot-$(IOT_PROCESSOR_INGEST__VERIFY_SLOT)", mount.SubPathExpr)
		} else {
			require.Empty(t, mount.SubPathExpr)
		}
	}
	dir := t.TempDir()
	var configPath string
	paths := map[string]string{}
	files := map[string]string{}
	for _, volume := range pod.Volumes {
		mount, ok := mounts[volume.Name]
		require.True(t, ok)
		switch volume.Name {
		case "config":
			require.Len(t, volume.ConfigMap.Items, 1)
			cfg := volume.ConfigMap.Items[0]
			require.Equal(t, service+".yaml", cfg.Key)
			configPath = path.Join(mount, cfg.Path)
		case "ingest":
			values := ingestFiles(t, 1048576)
			for _, item := range volume.ConfigMap.Items {
				require.Contains(t, values, item.Key)
				file := filepath.Join(dir, item.Key)
				require.NoError(t, os.WriteFile(file, values[item.Key], 0o600))
				paths[path.Join(mount, item.Path)] = file
			}
		case "credentials", "maintenance", "nats-slot":
			props, exists := r.secrets[volume.Secret.Name]
			require.True(t, exists)
			require.Len(t, volume.Secret.Items, len(props))
			for _, item := range volume.Secret.Items {
				property := props[item.Key]
				if volume.Name == "nats-slot" {
					require.Equal(t, item.Key, item.Path)
					require.Equal(t, "NATS__PASSWORD", property)
					if item.Key != "slot-0" {
						continue
					}
				} else {
					require.Equal(t, item.Key, property)
				}
				if volume.Name == "maintenance" {
					property = "WRITER__INGEST__PLAN_MAINTAINER_" + property
				}
				source := property
				if kid, ok := strings.CutPrefix(property, "EXTERNAL_IDENTITY__PRINCIPAL_KEY__"); ok {
					// 键名携带 kid，配置项与卷内路径不含。
					source, property = "EXTERNAL_IDENTITY__KEYS__"+kid+"__PRIVATE_KEY", item.Path
				}
				require.True(t, filepath.IsLocal(property))
				file := filepath.Join(dir, property)
				require.NoError(t, os.WriteFile(file, []byte(credential(t, keys, source)+"\n"), 0o600))
				if volume.Name == "nats-slot" {
					paths[mount] = file
				} else {
					paths[path.Join(mount, item.Path)] = file
				}
				files[property] = file
			}
		case "mqtt-tls", "mqtt-policy":
			require.Equal(t, connector.Name, service)
			items := slices.Concat(volume.Secret.Items, volume.ConfigMap.Items)
			for _, item := range items {
				require.True(t, filepath.IsLocal(item.Key))
				paths[path.Join(mount, item.Path)] = filepath.Join(dir, item.Key)
			}
		default:
			t.Fatalf("工作负载 %s 有未声明的卷 %s", container.Name, volume.Name)
		}
	}
	if service == connector.Name {
		for key, value := range mqttFiles(t) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, key), value, 0o600))
		}
		files["MQTT__TLS__KEY_PATH"] = filepath.Join(dir, "tls.key")
		files["MQTT__TLS__CLIENT_CA_PATH"] = filepath.Join(dir, "ca.crt")
	}
	require.Equal(t, "/etc/iot/"+service+".yaml", configPath)
	vars := make([]string, 0, len(container.Env))
	for _, variable := range container.Env {
		value := variable.Value
		if ref := variable.ValueFrom.FieldRef.Path; ref != "" {
			switch variable.Name {
			case "IOT_PROCESSOR_INGEST__VERIFY_SLOT":
				require.Equal(t, "metadata.labels['apps.kubernetes.io/pod-index']", ref)
				value = "0"
			case "IOT_CONNECTOR_NODE__NAME":
				require.Equal(t, "metadata.uid", ref)
				value = idgen.NewString()
			default:
				t.Fatalf("未登记的字段注入 %s", ref)
			}
		}
		if variable.Name == "IOT_PROCESSOR_NATS__USER" {
			require.Contains(t, vars, "IOT_PROCESSOR_INGEST__VERIFY_SLOT=0")
			value = strings.ReplaceAll(value, "$(IOT_PROCESSOR_INGEST__VERIFY_SLOT)", "0")
		}
		if strings.HasSuffix(variable.Name, "_FILE") || strings.HasSuffix(variable.Name, "_PATH") {
			require.Contains(t, paths, value, "%s", variable.Name)
			value = paths[value]
		}
		vars = append(vars, variable.Name+"="+value)
	}
	return vars, files
}

func checkRuntime(t *testing.T, workload, file string, vars []string, iamKey string) {
	t.Helper()
	opt := conf.WithEnviron(func() []string { return vars })
	services := func(bus mq.Config, kv *cache.Config) {
		t.Helper()
		natsUser, cacheUser := workload, workload
		if workload == "processor" {
			natsUser = "processor-0"
		}
		if workload == "rule-eval" {
			cacheUser = "rule"
		}
		require.Equal(t, natsUser, bus.User)
		require.Equal(t, []string{"nats://nats.messaging.svc:4222"}, bus.Servers)
		if kv != nil {
			require.Equal(t, cacheUser, kv.Username)
			require.Equal(t, []string{"valkey.databases.svc:6379"}, kv.Addrs)
		}
	}
	pools := func(dsns ...string) {
		t.Helper()
		for _, dsn := range dsns {
			require.Contains(t, dsn, "@pgbouncer.databases.svc:6432/iot_"+serviceName(workload)+"?")
		}
	}
	// 与 NetworkPolicy 校验共用调用清单，同时校验每个客户端实际解析出的目标。
	// 即使配置库静默忽略拼错的环境变量，示例中的 Compose 短名也不能通过检查。
	check := func(targets map[string]string) {
		t.Helper()
		expected := make(map[string]string)
		for _, dest := range calls()[workload] {
			expected[dest] = "dns:///p1-" + dest + ":9000"
		}
		require.Equal(t, expected, targets)
	}
	const jwks = "http://p1-iam:8080/.well-known/jwks.json"
	switch workload {
	case iam.EgressName:
		c, err := iam.LoadEgress(file, opt)
		require.NoError(t, err)
		require.Equal(t, ":9000", c.GRPC.Addr)
		require.Len(t, c.PrincipalToken.Keys, 1)
		require.Contains(t, c.PrincipalToken.Keys, iamKey)
	case iam.Name:
		c, err := iam.LoadConfig(file, opt)
		require.NoError(t, err)
		check(map[string]string{"iam-egress": c.ExternalIdentity.EgressAddr})
		require.Equal(t, "iot-iam", c.OSS.AccessKey)
		require.Equal(t, iamKey, c.ExternalIdentity.KeyID)
		services(c.NATS, &c.Cache)
		pools(c.DB.DSN, c.DBDEK.DSN)
		require.Contains(t, c.Migrate.DSN, "@postgres.databases.svc:5432/iot_iam?")
		require.Equal(t, ":9000", c.GRPC.Addr)
		require.Equal(t, ":8080", c.HTTP.Addr)
	case apigw.Name:
		c, err := apigw.LoadConfig(file, opt)
		require.NoError(t, err)
		services(c.NATS, &c.Cache)
		require.Equal(t, ":8080", c.HTTP.Addr)
		destinations := calls()[workload]
		require.Len(t, c.Backends, len(destinations))
		for _, dest := range destinations {
			require.Equal(t, "dns:///p1-"+dest+":9000", c.Backends[serviceName(dest)].Target)
		}
		require.Equal(t, jwks, c.JWKS.URL)
		require.Equal(t, "dns:///p1-iam:9000", c.IAMInternal.Target)
		require.Equal(t, 33*time.Second, c.MaxRequestTimeout())
		require.Greater(t, c.HTTP.ShutdownTimeout, c.MaxRequestTimeout())
		require.Greater(t, c.App.Shutdown.Timeout, c.HTTP.ShutdownTimeout)
	case device.Name:
		c, err := device.LoadConfig(file, opt)
		require.NoError(t, err)
		services(c.NATS, nil)
		pools(c.DB.DSN, c.DBPlatform.DSN)
		require.Equal(t, "https://seaweedfs-s3.storage.svc:8333", c.OSS.Endpoint)
		require.Equal(t, ":9000", c.GRPC.Addr)
		check(map[string]string{"iam": c.IAM.Target, "product": c.Product.Target})
		require.EqualValues(t, 24, c.DB.MaxConns)
		total := c.DB.MaxConns + c.DBPlatform.MaxConns + c.QueryPoolConfig().MaxConns +
			c.InternalPoolConfig().MaxConns + c.DEKPoolConfig().MaxConns
		require.EqualValues(t, 46, total)
	case pki.Name:
		c, err := pki.LoadConfig(file, opt)
		require.NoError(t, err)
		services(c.NATS, nil)
		pools(c.DB.DSN, c.DBPlatform.DSN)
		require.Equal(t, ":9000", c.GRPC.Addr)
		check(map[string]string{"iam": c.IAM.Target, "device": c.Device.Target})
	case product.Name:
		c, err := product.LoadConfig(file, opt)
		require.NoError(t, err)
		services(c.NATS, nil)
		pools(c.DB.DSN)
		require.Equal(t, ":9000", c.GRPC.Addr)
		check(map[string]string{
			"iam": c.IAM.Target, "device": c.Device.Target,
			"script-p0": c.Script.Pools["p0"].Target, "script-p1": c.Script.Pools["p1"].Target,
		})
	case processor.Name:
		c, err := processor.LoadConfig(file, opt)
		require.NoError(t, err)
		require.Equal(t, sourceEpoch, c.Ingest.SourceEpoch)
		require.EqualValues(t, 1048576, c.Ingest.BlockSize)
		require.EqualValues(t, 0, c.Ingest.VerifySlot)
		require.Equal(t, 3, c.Ingest.Replicas)
		require.FileExists(t, c.Ingest.BaselinePath)
		services(c.NATS, &c.Cache)
		require.Equal(t, ":9000", c.GRPC.Addr)
		check(map[string]string{
			"product": c.Product.Target, "scheduler": c.Scheduler.Target,
			"script-p0": c.Script.Pools["p0"].Target, "script-p1": c.Script.Pools["p1"].Target,
		})
		require.Equal(t, 8, c.NATS.Partitions)
	case command.Name:
		c, err := command.LoadConfig(file, opt)
		require.NoError(t, err)
		services(c.NATS, &c.Cache)
		pools(c.DB.DSN, c.DBPlatform.DSN)
		require.Contains(t, c.Migrate.DSN, "@postgres.databases.svc:5432/iot_command?")
		require.Equal(t, ":9000", c.GRPC.Addr)
		check(map[string]string{
			"iam": c.IAM.Target, "device": c.Device.Target, "product": c.Product.Target, "scheduler": c.Scheduler.Target, "rule-eval": c.Rule.Target,
			"script-p0": c.Script.Pools["p0"].Target, "script-p1": c.Script.Pools["p1"].Target,
		})
		require.Equal(t, 8, c.NATS.Partitions)
	case push.Name:
		c, err := push.LoadConfig(file, opt)
		require.NoError(t, err)
		services(c.NATS, nil)
		require.Equal(t, ":8080", c.HTTP.Addr)
		check(map[string]string{"iam": c.IAM.Target, "device": c.Device.Target})
		require.Equal(t, jwks, c.JWKS.URL)
	case scheduler.Name:
		c, err := scheduler.LoadConfig(file, opt)
		require.NoError(t, err)
		services(c.NATS, &c.Cache)
		pools(c.DB.DSN, c.DBPlatform.DSN)
		require.Equal(t, ":9000", c.GRPC.Addr)
		require.True(t, c.DBPlatform.AllowPlatform)
	case "script-p0", "script-p1", "script-r0":
		c, err := script.LoadConfig(file, opt)
		require.NoError(t, err)
		require.Equal(t, ":9000", c.GRPC.Addr)
		if workload == "script-r0" {
			check(map[string]string{"rule-eval": c.Rule.Target})
		} else {
			check(map[string]string{"product": c.Product.Target})
		}
		require.Equal(t, strings.TrimPrefix(workload, "script-"), c.Pool.Name)
	case "data-api", "data-writer":
		c, err := data.LoadConfig(file, opt)
		require.NoError(t, err)
		require.Equal(t, []string{strings.TrimPrefix(workload, "data-")}, c.Units)
		services(c.NATS, &c.Cache)
		pools(c.DB.DSN)
		require.Equal(t, 8, c.NATS.Partitions)
		targets := map[string]string{"iam": c.IAM.Target, "product": c.Product.Target}
		require.Equal(t, "iot-"+workload, c.OSS.AccessKey)
		require.Equal(t, "https://seaweedfs-s3.storage.svc:8333", c.OSS.Endpoint)
		user := "reader"
		if workload == "data-writer" {
			require.Contains(t, c.DB.DSN, "postgres://data_writer_app@")
			require.Equal(t, proofEpoch, c.Latest.ProofEpoch)
			require.Equal(t, sourceEpoch, c.Writer.Ingest.SourceEpoch)
			require.EqualValues(t, 1048576, c.Writer.Ingest.BlockSize)
			require.Equal(t, 3, c.Writer.Ingest.Replicas)
			require.FileExists(t, c.Writer.Ingest.BaselinePath)
			require.Equal(t, "ingest-plan-maintainer", c.Writer.Ingest.PlanMaintainerNATS.User)
			require.Equal(t, c.NATS.Servers, c.Writer.Ingest.PlanMaintainerNATS.Servers)
			require.NotEqual(t, c.NATS.Password, c.Writer.Ingest.PlanMaintainerNATS.Password)
			user = "writer"
			require.Empty(t, c.DBPlatform.Password)
			require.Empty(t, c.PrincipalToken.Keys)
		} else {
			targets["device"] = c.Device.Target
			targets["scheduler"] = c.Scheduler.Target
			pools(c.DBPlatform.DSN)
			require.Equal(t, ":9000", c.GRPC.Addr)
		}
		check(targets)
		require.Equal(t, "iot_"+user, c.TDengine.User)
		require.Equal(t, []string{
			"taosadapter-" + user + "-a.databases.svc:6041",
			"taosadapter-" + user + "-b.databases.svc:6041",
		}, c.TDengine.Endpoints)
	case alarm.Name:
		c, err := alarm.LoadConfig(file, opt)
		require.NoError(t, err)
		services(c.NATS, nil)
		pools(c.DB.DSN, c.DBPlatform.DSN, c.DEKDB.DSN)
		require.Equal(t, "iot-alarm", c.OSS.AccessKey)
		require.Equal(t, "https://seaweedfs-s3.storage.svc:8333", c.OSS.Endpoint)
		check(map[string]string{"iam": c.IAM.Target, "device": c.Device.Target, "product": c.Product.Target, "scheduler": c.Scheduler.Target, "notify-api": c.Notify.Target, "rule-eval": c.Rule.Target})
	case "rule-eval", "rule-sink-default":
		c, err := rule.LoadConfig(file, opt)
		require.NoError(t, err)
		services(c.NATS, c.Cache)
		pools(c.DB.DSN)
		if workload == "rule-eval" {
			require.Equal(t, "eval", c.Units)
			require.Equal(t, 40, c.Workflow.ArchiveRPCPerSecond)
			require.Equal(t, int64(5120)<<30, c.Workflow.ArchiveReservedBytes)
			require.Equal(t, proofEpoch, c.Latest.ProofEpoch)
			require.Equal(t, ":8080", c.Subscription.WSAddr)
			pools(c.DBPlatform.DSN, c.DEKDB.DSN)
			check(map[string]string{"iam": c.IAM.Target, "device": c.Device.Target, "product": c.Product.Target, "command": c.Command.Target, "scheduler": c.Scheduler.Target, "alarm": c.Alarm.Target, "data-api": c.Data.Target, "notify-api": c.Notify.Target, "script-r0": c.Script.Pools["r0"].Target})
		} else {
			require.Equal(t, "sink", c.Units)
			require.Equal(t, "default", c.Sink.Group)
			require.Nil(t, c.Cache)
			check(map[string]string{"rule-eval": c.Rule.Target})
		}
	case "notify-api", "notify-egress":
		c, err := notify.LoadConfig(file, opt)
		require.NoError(t, err)
		if workload == "notify-api" {
			require.Equal(t, "api", c.Units)
			services(c.NATS, nil)
			pools(c.DB.DSN, c.DBPlatform.DSN, c.DEKDB.DSN)
			check(map[string]string{"iam": c.IAM.Target, "alarm": c.Alarm.Target, "rule-eval": c.Rule.Target})
		} else {
			require.Equal(t, "egress", c.Units)
			require.Empty(t, c.NATS.Password)
			require.Empty(t, c.DB.Password)
			check(map[string]string{"notify-api": c.Notify.Target})
		}
	case connector.Name:
		c, err := connector.LoadConfig(file, opt)
		require.NoError(t, err)
		services(c.NATS, &c.Cache)
		require.Equal(t, ":9000", c.GRPC.Addr)
		check(map[string]string{
			"iam": c.IAM.Target, "device": c.Device.Target, "product": c.Product.Target, "pki": c.PKI.Target,
		})
		require.Equal(t, ":8883", c.MQTT.TLSAddr)
		require.Equal(t, ":8084", c.MQTT.WSSAddr)
		require.Empty(t, c.MQTT.TCPAddr)
		require.Empty(t, c.MQTT.WSAddr)
		require.Equal(t, 1, c.Registry.WaitReplicas)
		require.Empty(t, c.NATS.Password)
		require.NotEmpty(t, c.NATSSigning.Seed)
		require.FileExists(t, c.Admission.BlocklistPath)
		_, err = tls.LoadX509KeyPair(c.MQTT.TLS.CertPath, c.MQTT.TLS.KeyPath)
		require.NoError(t, err)
	default:
		t.Fatalf("未校验工作负载 %s", workload)
	}
}

func load(service, file string, vars []string) (app.Config, error) {
	opt := conf.WithEnviron(func() []string { return vars })
	switch service {
	case iam.Name:
		if slices.Contains(vars, "IOT_IAM_UNITS=egress") {
			c, err := iam.LoadEgress(file, opt)
			return c.App, err
		}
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
	case connector.Name:
		c, err := connector.LoadConfig(file, opt)
		return c.App, err
	case processor.Name:
		c, err := processor.LoadConfig(file, opt)
		return c.App, err
	case command.Name:
		c, err := command.LoadConfig(file, opt)
		return c.App, err
	case data.Name:
		c, err := data.LoadConfig(file, opt)
		return c.App, err
	case push.Name:
		c, err := push.LoadConfig(file, opt)
		return c.App, err
	case scheduler.Name:
		c, err := scheduler.LoadConfig(file, opt)
		return c.App, err
	case script.Name:
		c, err := script.LoadConfig(file, opt)
		return c.App, err
	case alarm.Name:
		c, err := alarm.LoadConfig(file, opt)
		return c.App, err
	case rule.Name:
		c, err := rule.LoadConfig(file, opt)
		return c.App, err
	case notify.Name:
		c, err := notify.LoadConfig(file, opt)
		return c.App, err
	default:
		return app.Config{}, fmt.Errorf("未登记服务 %q", service)
	}
}

// checkMigration 验证独立访问层产生的迁移凭据足以加载十个作业。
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
	case data.Name:
		c, err := data.LoadMigration(file, opt)
		return c.App, err
	case command.Name:
		c, err := command.LoadMigration(file, opt)
		return c.App, err
	case scheduler.Name:
		c, err := scheduler.LoadMigration(file, opt)
		return c.App, err
	case alarm.Name:
		c, err := alarm.LoadMigration(file, opt)
		return c.App, err
	case rule.Name:
		c, err := rule.LoadMigration(file, opt)
		return c.App, err
	case notify.Name:
		c, err := notify.LoadMigration(file, opt)
		return c.App, err
	default:
		return app.Config{}, fmt.Errorf("未登记迁移服务 %q", service)
	}
}

func checkFingerprints(t *testing.T, workload, cfg string, vars []string, files map[string]string) {
	t.Helper()
	service := serviceName(workload)
	if workload == "notify-egress" || workload == "iam-egress" {
		require.NotContains(t, files, "DB__PASSWORD")
		require.NotContains(t, files, "NATS__PASSWORD")
		checkDenied(t, service, cfg, vars, files, load)
		return
	}
	const list = "APP__DEV_SECRET_SHA256"
	require.Contains(t, files, list)
	switch service {
	case connector.Name:
		require.Contains(t, files, "NATS_SIGNING__SEED")
	case script.Name:
		require.NotContains(t, files, "NATS__PASSWORD")
	default:
		require.Contains(t, files, "NATS__PASSWORD")
	}
	if slices.Contains(migrationServices(), service) {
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
		reason := "命中禁止使用的密钥指纹"
		if key == "MQTT__TLS__CLIENT_CA_PATH" {
			block, _ := pem.Decode(secret)
			require.NotNil(t, block)
			secret = block.Bytes
			reason = "CA 命中禁用指纹"
		}
		digest := fmt.Sprintf("%x\n", sha256.Sum256(secret))
		require.NoError(t, os.WriteFile(files[list], []byte(digest), 0o600))
		_, err = read(service, cfg, vars)
		field := strings.ToLower(strings.ReplaceAll(key, "__", "."))
		require.ErrorContains(t, err, field+": "+reason)
		require.False(t, strings.Contains(err.Error(), string(secret)), "%s 的错误泄露了凭据", field)
	}
}

// TestScriptPoolConfig 从实际部署参数装载专属池，防止 UUID、带连字符的池名或排空列表被配置解析器忽略。
func TestScriptPoolConfig(t *testing.T) {
	t.Parallel()
	r := render(t, app.EnvProd, "script.pools={shared,large-1}", "script.dedicated."+tenant+"=large-1",
		"script.standbyPools={p3}", "script.drainingPools={p0,p1}")
	keys := signingKeys(t, r.KeyIDs)
	vars, _ := r.project(t, r.pods[product.Name], keys)
	c, err := product.LoadConfig(serviceFile(t, product.Name, r.KeyIDs), conf.WithEnviron(func() []string { return vars }))
	require.NoError(t, err)
	require.Len(t, c.Script.Pools, 2)
	require.Equal(t, "dns:///p1-script-large-1:9000", c.Script.Pools["large-1"].Target)
	require.Equal(t, "dns:///p1-script-shared:9000", c.Script.Pools["shared"].Target)
	require.Len(t, c.Script.Dedicated, 1)
	cmdVars, _ := r.project(t, r.pods[command.Name], keys)
	cmd, err := command.LoadConfig(serviceFile(t, command.Name, r.KeyIDs), conf.WithEnviron(func() []string { return cmdVars }))
	require.NoError(t, err)
	procVars, _ := r.project(t, r.pods[processor.Name], keys)
	proc, err := processor.LoadConfig(serviceFile(t, processor.Name, r.KeyIDs), conf.WithEnviron(func() []string { return procVars }))
	require.NoError(t, err)
	require.Equal(t, c.Script.Pools, cmd.Script.Pools)
	require.Equal(t, c.Script.Dedicated, cmd.Script.Dedicated)
	require.Equal(t, c.Script.Pools, proc.Script.Pools)
	require.Equal(t, c.Script.Dedicated, proc.Script.Dedicated)
	require.Equal(t, []string{"p0", "p1"}, proc.Script.DrainingPools)
	for id, pool := range c.Script.Dedicated {
		require.Equal(t, tenant, id.String())
		require.Equal(t, "large-1", pool)
	}
}
