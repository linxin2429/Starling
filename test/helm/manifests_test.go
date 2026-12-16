//go:build helm

package helm_test

import (
	"bytes"
	"errors"
	"io"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

// 结构检查验证 Helm 能渲染、但 Kubernetes 的 OpenAPI 无法表达的跨资源约束。
type object = map[string]any

func manifests(t *testing.T) map[string]object {
	t.Helper()
	objects := map[string]object{}
	for _, flags := range [][]string{
		{"template", "p1", chart},
		{"template", "access", chart, "--set-string", "migrationAccessFor=p1"},
	} {
		out, err := exec.CommandContext(t.Context(), "helm", flags...).Output()
		require.NoError(t, err)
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
	all := manifests(t)
	require.Len(t, all, 47)
	for _, svc := range []string{"iam", "product", "device", "pki", "apigw"} {
		name := "p1-" + svc
		t.Run(svc, func(t *testing.T) {
			t.Parallel()
			deploy := all["Deployment/"+name]
			pod := checkPod(t, all, deploy, name)
			selector := field(t, deploy, "spec.selector.matchLabels")
			require.Equal(t, selector, field(t, all["Service/"+name], "spec.selector"))
			require.Equal(t, selector, field(t, all["PodDisruptionBudget/"+name], "spec.selector.matchLabels"))
			require.Equal(t, selector, field(t, all["ServiceMonitor/"+name], "spec.selector.matchLabels"))
			monitor := all["ServiceMonitor/"+name]
			require.Equal(t, "app.kubernetes.io/name", field(t, monitor, "spec.jobLabel"))
			require.Equal(t, svc, field(t, monitor, "spec.endpoints.0.relabelings.0.replacement"))
			require.Equal(t, "service", field(t, monitor, "spec.endpoints.0.relabelings.0.targetLabel"))
			require.Equal(t, name, field(t, all["HorizontalPodAutoscaler/"+name], "spec.scaleTargetRef.name"))
			require.NotContains(t, deploy["spec"], "replicas")
			for probe, route := range map[string]string{"livenessProbe": "/healthz", "startupProbe": "/healthz", "readinessProbe": "/readyz"} {
				require.Equal(t, object{"path": route, "port": "admin"}, field(t, pod, "containers.0."+probe+".httpGet"))
			}
			// 服务端和容器端口名称及编号保持一致。
			require.Equal(t, "ClusterIP", field(t, all["Service/"+name], "spec.type"))
			ports := field(t, all["Service/"+name], "spec.ports").([]any)
			require.Len(t, field(t, pod, "containers.0.ports"), len(ports))
			for i, p := range ports {
				containerPort := field(t, pod, "containers.0.ports."+strconv.Itoa(i))
				require.Equal(t, field(t, p, "targetPort"), field(t, containerPort, "name"))
				require.Equal(t, field(t, p, "port"), field(t, containerPort, "containerPort"))
			}
			if svc == "apigw" {
				require.NotContains(t, all, "Job/"+name+"-migrate")
				return
			}
			migration := name + "-migrate"
			job := all["Job/"+migration]
			checkPod(t, all, job, migration)
			require.Equal(t, "pre-install,pre-upgrade", field(t, job, "metadata.annotations").(object)["helm.sh/hook"])
			require.Len(t, field(t, all["ExternalSecret/"+migration], "spec.data"), 2)
			policy := all["NetworkPolicy/"+migration]
			require.Empty(t, field(t, policy, "spec.ingress"))
			require.Len(t, field(t, policy, "spec.egress"), 2)
			require.Equal(t, 5432, field(t, policy, "spec.egress.1.ports.0.port"))
		})
	}
}

func checkPod(t *testing.T, all map[string]object, workload object, name string) object {
	t.Helper()
	want := field(t, workload, "spec.template.metadata.labels")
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
	} {
		t.Run(override, func(t *testing.T) {
			t.Parallel()
			cmd := exec.CommandContext(t.Context(), "helm", "template", "p1", chart, "--set", override)
			_, err := cmd.Output()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			require.Contains(t, string(exit.Stderr), "Error")
		})
	}
}
