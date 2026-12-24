//go:build integration && e2e

package data_test

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
)

const (
	chart       = "../../../deploy/helm/starling"
	appName     = "app.kubernetes.io/name"
	appInstance = "app.kubernetes.io/instance"
	appRole     = "app.kubernetes.io/component"
	jobName     = "batch.kubernetes.io/job-name"
	job         = "td-maintenance"
	adapterPort = 6041
	reader      = "taosadapter-reader"
	writer      = "taosadapter-writer"
)

type object = map[string]any

type client struct {
	namespace, name string
	labels          object
}

type networkPlan struct {
	app, db                                string
	clients                                []client
	outbound, readerIngress, writerIngress []object
}

// 取自实际 Deployment 的模板标签与两份 release 的完整 NetworkPolicy。
// 不在测试集群安装业务、密钥、ServiceMonitor 或其他 Chart 资源。
func plan(t *testing.T) networkPlan {
	t.Helper()
	prefix := "da9-" + idgen.Compact(idgen.New())
	p := networkPlan{app: prefix + "-app", db: prefix + "-db"}
	config := "peers.tdengineReader.namespace=" + p.db + ",peers.tdengineWriter.namespace=" + p.db
	var api, write object
	for _, manifest := range render(t, "da9", p.app, config, "network.yaml", "services.yaml") {
		switch manifest["kind"] {
		case "NetworkPolicy":
			p.outbound = append(p.outbound, manifest)
		case "Deployment":
			labels := manifest["spec"].(object)["template"].(object)["metadata"].(object)["labels"].(object)
			name := labels[appName].(string)
			require.NotEmpty(t, name)
			require.Equal(t, "da9", labels[appInstance])
			require.Equal(t, "serve", labels[appRole])
			p.clients = append(p.clients, client{p.app, name, labels})
			switch name {
			case "data-api":
				api = labels
			case "data-writer":
				write = labels
			}
		}
	}
	require.NotEmpty(t, api)
	require.NotEmpty(t, write)
	require.Len(t, p.outbound, len(p.clients))
	// 逐一改变命名空间、release 与角色，验证读写入站规则的各项条件必须同时成立。
	for _, labels := range []object{api, write} {
		name := labels[appName].(string)
		p.clients = append(p.clients, client{p.db, name + "-other-namespace", labels})
		for label, value := range map[string]string{appInstance: "other-release", appRole: "migrate"} {
			variant := maps.Clone(labels)
			variant[label] = value
			p.clients = append(p.clients, client{p.app, name + "-" + value, variant})
		}
	}
	// TD-54 允许临时运维 Job 访问写端。探针只复制标签，不启动真正的运维命令。
	maintenance := object{appName: "iotctl", appInstance: "da9", jobName: job}
	p.clients = append(p.clients, client{p.app, job, maintenance}, client{p.db, job + "-other-namespace", maintenance})
	for label, value := range map[string]string{appInstance: "other-release", appName: "other-app", jobName: "other-job"} {
		variant := maps.Clone(maintenance)
		variant[label] = value
		p.clients = append(p.clients, client{p.app, job + "-" + value, variant})
	}
	p.readerIngress = render(t, "reader", p.db, config+",readerAccessFor=da9,readerClientNamespace="+p.app, "reader-access.yaml")
	p.writerIngress = render(t, "writer", p.db, config+",writerAccessFor=da9,writerClientNamespace="+p.app+",writerJobName="+job, "writer-access.yaml")
	jobRules := render(t, "jobs", p.app, config+",migrationAccessFor=da9,writerJobName="+job, "writer-job.yaml")
	require.Len(t, p.readerIngress, 1)
	require.Len(t, p.writerIngress, 1)
	require.Len(t, jobRules, 1)
	p.outbound = append(p.outbound, jobRules...)
	for _, group := range [][]object{p.readerIngress, p.writerIngress, p.outbound} {
		for _, manifest := range group {
			require.Equal(t, "networking.k8s.io/v1", manifest["apiVersion"])
			require.Equal(t, "NetworkPolicy", manifest["kind"])
			require.Empty(t, manifest["metadata"].(object)["namespace"])
		}
	}
	return p
}

func render(t *testing.T, release, namespace, values string, templates ...string) []object {
	t.Helper()
	args := make([]string, 0, 9+2*len(templates))
	args = append(args, "template", release, chart, "--kubeconfig", os.DevNull, "--namespace", namespace, "--set", values)
	for _, name := range templates {
		args = append(args, "--show-only", "templates/"+name)
	}
	out, err := exec.CommandContext(t.Context(), "helm", args...).Output()
	if failure, ok := errors.AsType[*exec.ExitError](err); ok {
		t.Fatalf("helm template: %s", failure.Stderr)
	}
	require.NoError(t, err)
	decoder := yaml.NewDecoder(bytes.NewReader(out))
	var objects []object
	for {
		var manifest object
		err := decoder.Decode(&manifest)
		if errors.Is(err, io.EOF) {
			return objects
		}
		require.NoError(t, err)
		if manifest != nil {
			objects = append(objects, manifest)
		}
	}
}

// 探针只需在 adapter 端口返回 Pod 名。所有 Pod 共用同一受限模板，
// 不挂载凭据、不使用宿主网络，并以 HTTP 就绪检查确认监听器可用。
func probe(name string, labels object) object {
	return object{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": object{"name": name, "labels": labels},
		"spec": object{
			"automountServiceAccountToken":  false,
			"restartPolicy":                 "Never",
			"terminationGracePeriodSeconds": 1,
			"securityContext": object{
				"runAsNonRoot": true, "runAsUser": 65532, "runAsGroup": 65532, "fsGroup": 65532,
				"seccompProfile": object{"type": "RuntimeDefault"},
			},
			"volumes": []object{{"name": "www", "emptyDir": object{}}},
			"containers": []object{{
				"name": "probe", "image": testutil.BusyBoxImage,
				"command":      []string{"sh", "-ec", listen},
				"volumeMounts": []object{{"name": "www", "mountPath": "/www"}},
				"securityContext": object{
					"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true,
					"capabilities": object{"drop": []string{"ALL"}},
				},
				"readinessProbe": object{"httpGet": object{"port": adapterPort, "path": "/id"}, "periodSeconds": 1},
				"resources": object{
					"requests": object{"cpu": "5m", "memory": "4Mi"},
					"limits":   object{"cpu": "100m", "memory": "16Mi"},
				},
			}},
		},
	}
}

func (p networkPlan) pods() map[string][]object {
	pods := map[string][]object{p.db: {probe(reader, object{appName: reader}), probe(writer, object{appName: writer})}}
	for _, c := range p.clients {
		pods[c.namespace] = append(pods[c.namespace], probe(c.name, c.labels))
	}
	return pods
}

// TestNetworkPolicyPlan 单独执行时只运行 helm template，不读取 kubeconfig 或访问集群。
func TestNetworkPolicyPlan(t *testing.T) {
	p := plan(t)
	pods := p.pods()
	require.Len(t, pods, 2)
	require.Len(t, pods[p.db], 5)
	for ns, group := range pods {
		names := map[string]bool{}
		for _, pod := range group {
			meta := pod["metadata"].(object)
			name := meta["name"].(string)
			require.False(t, names[name], "探针名重复 %s/%s", ns, name)
			names[name] = true
			require.Equal(t, "Pod", pod["kind"])
			spec := pod["spec"].(object)
			require.Equal(t, false, spec["automountServiceAccountToken"])
			require.Empty(t, spec["hostNetwork"])
		}
		if ns == p.app {
			for _, name := range []string{"data-api", "data-writer", "device", "data-api-other-release", "data-writer-migrate", job, job + "-other-job"} {
				require.True(t, names[name], "应用命名空间缺探针 %s", name)
			}
		} else {
			for _, name := range []string{reader, writer, "data-api-other-namespace", "data-writer-other-namespace", job + "-other-namespace"} {
				require.True(t, names[name], "数据库命名空间缺探针 %s", name)
			}
		}
	}

	peer := func(labels object) object {
		return object{
			"namespaceSelector": object{"matchLabels": object{"kubernetes.io/metadata.name": p.app}},
			"podSelector":       object{"matchLabels": labels},
		}
	}
	ingress := func(policy object, endpoint string) []any {
		rule := policy["spec"].(object)
		require.Equal(t, object{"matchLabels": object{appName: endpoint}}, rule["podSelector"])
		return rule["ingress"].([]any)[0].(object)["from"].([]any)
	}
	api := peer(object{appName: "data-api", appInstance: "da9", appRole: "serve"})
	write := peer(object{appName: "data-writer", appInstance: "da9", appRole: "serve"})
	maintenance := peer(object{appName: "iotctl", appInstance: "da9", jobName: job})
	require.Equal(t, []any{api}, ingress(p.readerIngress[0], reader))
	require.ElementsMatch(t, []any{write, maintenance}, ingress(p.writerIngress[0], writer))
	defaultWriter := render(t, "writer", p.db, "peers.tdengineWriter.namespace="+p.db+",writerAccessFor=da9,writerClientNamespace="+p.app, "writer-access.yaml")
	require.Len(t, defaultWriter, 1)
	require.Equal(t, []any{write}, ingress(defaultWriter[0], writer), "默认不授予运维 Job 权限")
	t.Logf("运行计划含 %d 个客户端、%d 条应用策略、读写两条入站策略", len(p.clients), len(p.outbound))
}
