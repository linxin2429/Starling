//go:build helm

package helm_test

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

// 结构检查验证 Helm 能渲染、但 Kubernetes 的 OpenAPI 无法表达的跨资源约束。
type object = map[string]any

func workloads() []string {
	return []string{
		"iam", "iam-egress", "product", "device", "pki", "apigw", "scheduler", "command",
		"processor", "connector", "data-api", "data-writer", "script-p0", "script-p1", "push",
		"script-r0", "rule-eval", "rule-sink-default", "alarm", "notify-api", "notify-egress",
	}
}

func migrationServices() []string {
	return []string{"iam", "product", "device", "pki", "scheduler", "command", "data", "rule", "alarm", "notify"}
}

func serviceName(workload string) string {
	switch {
	case workload == "iam-egress":
		return "iam"
	case strings.HasPrefix(workload, "script-"):
		return "script"
	case strings.HasPrefix(workload, "rule-"):
		return "rule"
	case strings.HasPrefix(workload, "notify-"):
		return "notify"
	case workload == "data-api", workload == "data-writer":
		return "data"
	default:
		return workload
	}
}

func issuer(workload string) string {
	if workload == "script-r0" || workload == "notify-egress" || strings.HasPrefix(workload, "rule-sink-") {
		return workload
	}
	return serviceName(workload)
}

func workloadKey(workload string) string {
	if workload == "processor" {
		return "StatefulSet/p1-processor"
	}
	return "Deployment/p1-" + workload
}

func renderObjects(t *testing.T, name string, flags ...string) map[string]object {
	t.Helper()
	args := append([]string{"template", name, chart}, flags...)
	out, err := exec.CommandContext(t.Context(), "helm", args...).Output()
	if e, ok := errors.AsType[*exec.ExitError](err); ok {
		t.Fatalf("helm template 失败：%s", e.Stderr)
	}
	require.NoError(t, err)
	objects := map[string]object{}
	decoder := yaml.NewDecoder(bytes.NewReader(out))
	for {
		var obj object
		err := decoder.Decode(&obj)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		key := obj["kind"].(string) + "/" + field(t, obj, "metadata.name").(string)
		require.NotContains(t, objects, key)
		objects[key] = obj
	}
	return objects
}

func field(t *testing.T, value any, path string) any {
	t.Helper()
	for key := range strings.SplitSeq(path, ".") {
		switch m := value.(type) {
		case object:
			require.Contains(t, m, key, path)
			value = m[key]
		case []any:
			i, err := strconv.Atoi(key)
			require.NoError(t, err, path)
			require.Less(t, i, len(m), path)
			value = m[i]
		default:
			t.Fatalf("无法读取字段 %s，节点 %s 类型 %T", path, key, value)
		}
	}
	return value
}

func TestWorkloads(t *testing.T) {
	t.Parallel()
	all := renderObjects(t, "p1")
	// 每个常驻工作负载七个对象，另有十个迁移 Job、四个分区维护 CronJob 和两个入口。
	// 处理器的网络标识、槽凭据和维护连接额外独立投影。
	require.Len(t, all, 7*len(workloads())+len(migrationServices())+4+2+3)
	for _, workload := range workloads() {
		name := "p1-" + workload
		t.Run(workload, func(t *testing.T) {
			t.Parallel()
			deploy := all[workloadKey(workload)]
			pod := checkPod(t, all, deploy, name)
			svc := all["Service/"+name]
			selector := field(t, deploy, "spec.selector.matchLabels")
			require.Equal(t, selector, field(t, svc, "spec.selector"))
			require.Equal(t, selector, field(t, all["PodDisruptionBudget/"+name], "spec.selector.matchLabels"))
			require.Equal(t, 1, field(t, all["PodDisruptionBudget/"+name], "spec.maxUnavailable"))
			monitor := all["ServiceMonitor/"+name]
			require.Equal(t, selector, field(t, monitor, "spec.selector.matchLabels"))
			shortName := workload
			if serviceName(workload) == "script" {
				shortName = "script"
				require.Equal(t, "None", field(t, svc, "spec.clusterIP"))
			}
			label := field(t, monitor, "spec.jobLabel").(string)
			require.Equal(t, shortName, field(t, svc, "metadata.labels").(object)[label])
			require.Equal(t, shortName, field(t, monitor, "spec.endpoints.0.relabelings.0.replacement"))
			require.Equal(t, "service", field(t, monitor, "spec.endpoints.0.relabelings.0.targetLabel"))
			require.Equal(t, workload, field(t, monitor, "spec.endpoints.0.relabelings.1.replacement"))
			require.Equal(t, "workload", field(t, monitor, "spec.endpoints.0.relabelings.1.targetLabel"))
			require.Equal(t, "admin", field(t, monitor, "spec.endpoints.0.port"))
			require.Equal(t, "/metrics", field(t, monitor, "spec.endpoints.0.path"))
			require.NotContains(t, deploy["spec"], "replicas")
			for probe, route := range map[string]string{"livenessProbe": "/healthz", "startupProbe": "/healthz", "readinessProbe": "/readyz"} {
				require.Equal(t, object{"path": route, "port": "admin"}, field(t, pod, "containers.0."+probe+".httpGet"))
			}
			require.Equal(t, "starling/"+serviceName(workload)+":starling", field(t, pod, "containers.0.image"))
			checkPorts(t, workload, svc, pod, all["Service/p1-mqtt"])
			checkScaling(t, workload, all)
			checkNetwork(t, workload, all)
			checkCredentials(t, workload, all["ExternalSecret/"+name])
			checkResources(t, workload, deploy)
		})
	}
	checkEntrypoints(t, all)
}

func TestMigrationAccess(t *testing.T) {
	t.Parallel()
	all := renderObjects(t, "p1")
	access := renderObjects(t, "access", "--set-string", "migrationAccessFor=p1")
	require.Len(t, access, 2*len(migrationServices()))
	for key := range access {
		require.NotContains(t, all, key)
	}
	maps.Copy(all, access)
	for weight, service := range migrationServices() {
		t.Run(service, func(t *testing.T) {
			t.Parallel()
			name := "p1-" + service + "-migrate"
			job := all["Job/"+name]
			pod := checkPod(t, all, job, name)
			require.Equal(t, "starling/"+service+":starling", field(t, pod, "containers.0.image"))
			require.Equal(t, "Never", field(t, pod, "restartPolicy"))
			annotations := field(t, job, "metadata.annotations").(object)
			require.Equal(t, "pre-install,pre-upgrade", annotations["helm.sh/hook"])
			require.Equal(t, strconv.Itoa(weight), annotations["helm.sh/hook-weight"])
			require.Equal(t, "before-hook-creation,hook-succeeded", annotations["helm.sh/hook-delete-policy"])
			require.Len(t, field(t, all["ExternalSecret/"+name], "spec.data"), 2)
			policy := all["NetworkPolicy/"+name]
			require.Empty(t, field(t, policy, "spec.ingress"))
			require.ElementsMatch(t, []string{
				"kube-system/kube-dns:53/TCP", "kube-system/kube-dns:53/UDP", "databases/postgres:5432/TCP",
			}, connections(t, policy, "egress"))
		})
	}
}

func checkPod(t *testing.T, all map[string]object, workload object, name string) object {
	t.Helper()
	want := field(t, workload, "spec.template.metadata.labels")
	require.Equal(t, "staging", want.(object)["starling.io/environment"])
	policy := all["NetworkPolicy/"+name]
	require.Equal(t, want, field(t, policy, "spec.podSelector.matchLabels"))
	require.ElementsMatch(t, []string{"Ingress", "Egress"}, field(t, policy, "spec.policyTypes"))
	pod := field(t, workload, "spec.template.spec").(object)
	require.Equal(t, false, field(t, pod, "automountServiceAccountToken"))
	require.Equal(t, true, field(t, pod, "securityContext.runAsNonRoot"))
	require.Equal(t, 65532, field(t, pod, "securityContext.fsGroup"))
	require.Equal(t, "RuntimeDefault", field(t, pod, "securityContext.seccompProfile.type"))
	c := field(t, pod, "containers.0")
	require.Equal(t, false, field(t, c, "securityContext.allowPrivilegeEscalation"))
	require.Equal(t, true, field(t, c, "securityContext.readOnlyRootFilesystem"))
	require.ElementsMatch(t, []string{"ALL"}, field(t, c, "securityContext.capabilities.drop"))
	for _, kind := range []string{"requests", "limits"} {
		for _, key := range []string{"cpu", "memory"} {
			require.NotEmpty(t, field(t, c, "resources."+kind+"."+key))
		}
	}
	require.Equal(t, name+"-config", field(t, pod, "volumes.0.configMap.name"))
	require.Equal(t, name, field(t, pod, "volumes.1.secret.secretName"))
	require.Equal(t, 0o400, field(t, pod, "volumes.1.secret.defaultMode"))
	require.Equal(t, name, field(t, all["ExternalSecret/"+name], "spec.target.name"))
	for _, m := range field(t, c, "volumeMounts").([]any) {
		require.Equal(t, true, field(t, m, "readOnly"))
		require.NotContains(t, m, "subPath")
	}
	return pod
}

func TestRejectUnsafeValues(t *testing.T) {
	t.Parallel()
	for _, override := range []string{
		"environment=dev",
		"environment=prod",
		"environment=prod,externalSecrets.prefix=p1/prod",
		"image.digests.iam=invalid",
		"image.password=forbidden",
		"autoscaling.minReplicas=1",
		"autoscaling.maxReplicas=2,autoscaling.minReplicas=3",
		"keyIDs.device=iam1",
		"keyIDs.device=invalid-id",
		"migrationAccessFor=Not-DNS",
		"peers.postgres.port=0",
		"peers.tdengineReader.hosts={single}",
		"peers.tdengineWriter.hosts={same,same}",
		"peers.tdengineWriter.hosts={taosadapter-reader-a.databases.svc,other}",
		"peers.tdengineReader.name=taosadapter-writer",
		"peers.tdengineReader.name=postgres",
		"peers.tdengineWriter.name=pgbouncer",
		"readerAccessFor=p1,readerClientNamespace=iot",
		"readerClientNamespace=iot",
		"writerAccessFor=p1,writerClientNamespace=iot",
		"writerClientNamespace=iot",
		"writerJobName=td-maintenance",
		"migrationAccessFor=p1,writerJobName=InvalidJob",
		"script.pools={p0,p0}",
		"script.standbyPools={p0}",
		"script.drainingPools={p1}",
		"script.dedicated.badtenant=p0",
		"script.dedicated.00000000-0000-0000-0000-000000000000=p0",
		"script.dedicated." + tenant + "=unknown",
		"script.pools={p0},script.dedicated." + tenant + "=p0",
		"workloadScaling.command.maxReplicas=5",
		"workloadScaling.processor.maxReplicas=2,workloadScaling.processor.minReplicas=3",
		"workloadScaling.data-writer.maxReplicas=5",
		"workloadScaling.connector.maxReplicas=6",
		"connector.terminationGracePeriodSeconds=179",
		"ingress.idleTimeoutSeconds=74",
		"ingress.host=bad..name",
		"keda.monitoringEndpoint=nats:65536",
		"keda.lagThreshold.processor-uplink=0",
	} {
		t.Run(override, func(t *testing.T) {
			t.Parallel()
			reject(t, "--set", override)
		})
	}
}

func reject(t *testing.T, flags ...string) {
	t.Helper()
	args := append([]string{"template", "p1", chart}, flags...)
	_, err := exec.CommandContext(t.Context(), "helm", args...).Output()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Contains(t, string(exit.Stderr), "Error")
}
