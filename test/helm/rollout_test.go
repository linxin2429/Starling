//go:build helm

package helm_test

import (
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const tenant = "019bdc3e-7c00-7089-85a6-a194291c231a"

func envVars(t *testing.T, deploy object) map[string]string {
	t.Helper()
	vars := map[string]string{}
	for _, item := range field(t, deploy, "spec.template.spec.containers.0.env").([]any) {
		name := field(t, item, "name").(string)
		require.NotContains(t, vars, name)
		if name == "IOT_PROCESSOR_INGEST__VERIFY_SLOT" {
			require.Equal(t, "metadata.labels['apps.kubernetes.io/pod-index']", field(t, item, "valueFrom.fieldRef.fieldPath"))
			continue
		}
		if name == "IOT_CONNECTOR_NODE__NAME" {
			require.Equal(t, "metadata.uid", field(t, item, "valueFrom.fieldRef.fieldPath"))
			continue
		}
		vars[name] = field(t, item, "value").(string)
	}
	return vars
}

func checkPorts(t *testing.T, workload string, svc, pod, mqtt object) {
	t.Helper()
	want := map[string]int{"admin": 9090}
	switch workload {
	case "iam", "rule-eval":
		want["http"] = 8080
		want["grpc"] = 9000
	case "push", "apigw":
		want["http"] = 8080
	case "data-writer", "notify-egress", "rule-sink-default":
		// 写入和外发单元只提供管理端口。
	default:
		want["grpc"] = 9000
	}
	require.Equal(t, "ClusterIP", field(t, svc, "spec.type"))
	checkServicePorts(t, svc, want)
	if workload == "connector" {
		device := map[string]int{"mqtt-tls": 8883, "mqtt-wss": 8084}
		checkServicePorts(t, mqtt, device)
		require.Equal(t, "LoadBalancer", field(t, mqtt, "spec.type"))
		require.Equal(t, "Local", field(t, mqtt, "spec.externalTrafficPolicy"))
		require.Equal(t, field(t, svc, "spec.selector"), field(t, mqtt, "spec.selector"))
		require.Equal(t, "mqtt", field(t, mqtt, "metadata.labels").(object)["app.kubernetes.io/component"])
		maps.Copy(want, device)
	}
	ports := field(t, pod, "containers.0.ports").([]any)
	require.Len(t, ports, len(want))
	for _, p := range ports {
		name := field(t, p, "name").(string)
		require.Equal(t, want[name], field(t, p, "containerPort"))
		delete(want, name)
	}
	require.Empty(t, want)
}

func checkServicePorts(t *testing.T, service object, want map[string]int) {
	t.Helper()
	want = maps.Clone(want)
	for _, p := range field(t, service, "spec.ports").([]any) {
		name := field(t, p, "name").(string)
		require.Equal(t, name, field(t, p, "targetPort"))
		require.Equal(t, want[name], field(t, p, "port"))
		delete(want, name)
	}
	require.Empty(t, want)
}

func checkEntrypoints(t *testing.T, all map[string]object) {
	t.Helper()
	ingress := all["Ingress/p1-api"]
	require.Equal(t, "api.starling.example", field(t, ingress, "spec.rules.0.host"))
	require.Equal(t, "api.starling.example", field(t, ingress, "spec.tls.0.hosts.0"))
	require.Equal(t, "starling-api-tls", field(t, ingress, "spec.tls.0.secretName"))
	annotations := field(t, ingress, "metadata.annotations").(object)
	require.Equal(t, "p1-push", annotations["nginx.org/websocket-services"])
	require.Equal(t, "false", annotations["nginx.org/proxy-buffering"])
	require.Equal(t, "off", annotations["nginx.org/proxy-next-upstream"])
	require.Equal(t, "true", annotations["nginx.org/ssl-redirect"])
	require.Equal(t, "90s", annotations["nginx.org/proxy-read-timeout"])
	require.Equal(t, "90s", annotations["nginx.org/proxy-send-timeout"])
	require.Equal(t, []any{
		object{"path": "/api/v1/realtime/", "pathType": "Prefix", "backend": object{"service": object{
			"name": "p1-push", "port": object{"number": 8080},
		}}},
		object{"path": "/api/", "pathType": "Prefix", "backend": object{"service": object{
			"name": "p1-apigw", "port": object{"number": 8080},
		}}},
	}, field(t, ingress, "spec.rules.0.http.paths"))
	deploy := all["Deployment/p1-connector"]
	pod := field(t, deploy, "spec.template.spec")
	require.Equal(t, "starling-mqtt-tls", field(t, pod, "volumes.2.secret.secretName"))
	require.Equal(t, 0o400, field(t, pod, "volumes.2.secret.defaultMode"))
	require.Equal(t, "starling-mqtt-policy", field(t, pod, "volumes.3.configMap.name"))
	vars := envVars(t, deploy)
	for _, key := range []string{"TCP", "WS"} {
		name := "IOT_CONNECTOR_MQTT__" + key + "_ADDR"
		require.Contains(t, vars, name)
		require.Empty(t, vars[name])
	}
	require.Equal(t, ":8883", vars["IOT_CONNECTOR_MQTT__TLS_ADDR"])
	require.Equal(t, ":8084", vars["IOT_CONNECTOR_MQTT__WSS_ADDR"])
	require.Equal(t, "1", vars["IOT_CONNECTOR_REGISTRY__WAIT_REPLICAS"])
}

func checkScaling(t *testing.T, workload string, all map[string]object) {
	t.Helper()
	name := "p1-" + workload
	consumers := map[string]map[string]string{
		"processor":         {"processor-uplink": "UPLINK"},
		"command":           {"command-reply": "EVENTS", "command-status": "EVENTS", "command-timer": "TIMERS"},
		"data-writer":       {"data-writer-tdengine": "EVENTS", "data-writer-latest": "EVENTS", "data-ingest-receipt": "INGEST_RECEIPTS", "data-rule-exec": "RULE_EXEC"},
		"rule-eval":         {"rule-eval": "EVENTS", "rule-sub-index": "SUB"},
		"rule-sink-default": {"rule-sink-default": "SINK_default"},
		"notify-api":        {"notify-send": "NOTIFY"},
	}
	if streams, ok := consumers[workload]; ok {
		require.NotContains(t, all, "HorizontalPodAutoscaler/"+name)
		scale := all["ScaledObject/"+name]
		require.Equal(t, name, field(t, scale, "spec.scaleTargetRef.name"))
		require.Equal(t, 2, field(t, scale, "spec.minReplicaCount"))
		maximum := 4
		triggers := field(t, scale, "spec.triggers").([]any)
		if workload == "processor" {
			require.Equal(t, "StatefulSet", field(t, scale, "spec.scaleTargetRef.kind"))
		}
		if workload == "rule-eval" || workload == "rule-sink-default" || workload == "notify-api" {
			maximum = 8
			if workload == "rule-eval" {
				maximum = 16
			}
			require.Equal(t, object{"type": "cpu", "metricType": "Utilization", "metadata": object{"value": "70"}}, triggers[len(triggers)-1])
			triggers = triggers[:len(triggers)-1]
		}
		require.Equal(t, maximum, field(t, scale, "spec.maxReplicaCount"))
		if envVars(t, all[workloadKey(workload)])[telemetryKey(workload)] == "true" {
			triggers = checkTelemetryTriggers(t, workload, triggers)
		}
		checkTriggers(t, triggers, streams)
		return
	}
	require.NotContains(t, all, "ScaledObject/"+name)
	hpa := all["HorizontalPodAutoscaler/"+name]
	minimum, maximum, cpu, count := 2, 6, 70, 1
	switch workload {
	case "connector":
		minimum, maximum, count = 4, 5, 2
		require.Equal(t, "iot_connector_connections", field(t, hpa, "spec.metrics.1.pods.metric.name"))
		require.Equal(t, "25000", field(t, hpa, "spec.metrics.1.pods.target.averageValue"))
		require.Equal(t, "AverageValue", field(t, hpa, "spec.metrics.1.pods.target.type"))
	case "data-api", "iam-egress":
		maximum = 4
	case "alarm":
		maximum = 8
	case "notify-egress":
		maximum = 16
	case "script-p0", "script-p1", "script-r0":
		cpu = 60
	}
	require.Equal(t, name, field(t, hpa, "spec.scaleTargetRef.name"))
	require.Equal(t, minimum, field(t, hpa, "spec.minReplicas"))
	require.Equal(t, maximum, field(t, hpa, "spec.maxReplicas"))
	require.Len(t, field(t, hpa, "spec.metrics"), count)
	require.Equal(t, "cpu", field(t, hpa, "spec.metrics.0.resource.name"))
	require.Equal(t, cpu, field(t, hpa, "spec.metrics.0.resource.target.averageUtilization"))
}

func checkTriggers(t *testing.T, triggers []any, consumers map[string]string) {
	t.Helper()
	var want []string
	have := make([]string, 0, len(triggers))
	for consumer, stream := range consumers {
		if stream != "EVENTS" && stream != "UPLINK" {
			want = append(want, consumer+"/"+stream)
			continue
		}
		for p := range 8 {
			want = append(want, consumer+"/"+stream+"_"+strconv.Itoa(p))
		}
	}
	for _, trigger := range triggers {
		require.Equal(t, "nats-jetstream", field(t, trigger, "type"))
		metadata := field(t, trigger, "metadata").(object)
		require.Equal(t, "nats.messaging.svc:8222", metadata["natsServerMonitoringEndpoint"])
		require.Equal(t, "IOT", metadata["account"])
		require.Equal(t, "false", metadata["useHttps"])
		lag, err := strconv.Atoi(metadata["lagThreshold"].(string))
		require.NoError(t, err)
		require.Positive(t, lag)
		have = append(have, metadata["consumer"].(string)+"/"+metadata["stream"].(string))
	}
	require.ElementsMatch(t, want, have)
}

func checkResources(t *testing.T, name string, deploy object) {
	t.Helper()
	type limit struct{ cpu, memory, heap string }
	limits := map[string]limit{
		"command":           {"1", "512Mi", "400MiB"},
		"push":              {"4", "1536Mi", "1228MiB"},
		"script-p0":         {"4", "2Gi", "640MiB"},
		"script-p1":         {"4", "2Gi", "640MiB"},
		"script-r0":         {"4", "2Gi", "640MiB"},
		"rule-eval":         {"4", "8Gi", "6400MiB"},
		"rule-sink-default": {"2", "2Gi", "1600MiB"},
		"alarm":             {"4", "4Gi", "3200MiB"},
		"notify-api":        {"4", "4Gi", "3200MiB"},
		"notify-egress":     {"2", "1Gi", "800MiB"},
		"iam-egress":        {"1", "512Mi", "400MiB"},
		"data-api":          {"4", "2Gi", "1600MiB"},
		"data-writer":       {"2", "2Gi", "1600MiB"},
		"processor":         {"2", "3Gi", "2400MiB"},
		"connector":         {"4", "4Gi", "2816MiB"},
	}
	pod := field(t, deploy, "spec.template.spec")
	if want, ok := limits[name]; ok {
		require.Equal(t, want.cpu, field(t, pod, "containers.0.resources.limits.cpu"))
		require.Equal(t, want.memory, field(t, pod, "containers.0.resources.limits.memory"))
		require.Equal(t, want.heap, envVars(t, deploy)["GOMEMLIMIT"])
	}
	if name == "push" {
		require.Equal(t, object{"cpu": "1", "memory": "512Mi"}, field(t, pod, "containers.0.resources.requests"))
	}
	grace := 60
	switch name {
	case "alarm", "data-api":
		grace = 150
	case "notify-api", "notify-egress":
		grace = 45
	case "connector":
		grace = 180
	}
	require.Equal(t, grace, field(t, pod, "terminationGracePeriodSeconds"))
	if slices.Contains([]string{"connector", "script-r0", "rule-eval", "rule-sink-default", "alarm", "notify-api", "notify-egress"}, name) {
		affinity := field(t, pod, "affinity.podAntiAffinity.requiredDuringSchedulingIgnoredDuringExecution.0")
		require.Equal(t, "kubernetes.io/hostname", field(t, affinity, "topologyKey"))
		require.Equal(t, field(t, deploy, "spec.selector"), field(t, affinity, "labelSelector"))
	}
	switch name {
	case "processor":
		require.Equal(t, "p1-processor-instances", field(t, deploy, "spec.serviceName"))
		require.Equal(t, "Parallel", field(t, deploy, "spec.podManagementPolicy"))
		require.Equal(t, "RollingUpdate", field(t, deploy, "spec.updateStrategy.type"))
		require.NotContains(t, deploy["spec"], "strategy")
	case "connector", "command", "data-writer", "data-api", "rule-eval", "rule-sink-default", "alarm", "notify-api":
		require.Equal(t, object{"maxUnavailable": 1, "maxSurge": 0}, field(t, deploy, "spec.strategy.rollingUpdate"))
	default:
		require.Equal(t, object{"maxUnavailable": 0, "maxSurge": 1}, field(t, deploy, "spec.strategy.rollingUpdate"))
	}
}

func TestDeploymentOverrides(t *testing.T) {
	t.Parallel()
	all := renderObjects(t, "p1", "--set", "ingress.realtime=false,connector.plaintextTCP=true,dataPlanePriorityClass=data-plane",
		"--set", "script.pools={p2,large-1},script.standbyPools={p3},script.drainingPools={p0},script.dedicated."+tenant+"=large-1")
	ingress := all["Ingress/p1-api"]
	require.NotContains(t, field(t, ingress, "metadata.annotations"), "nginx.org/websocket-services")
	require.Len(t, field(t, ingress, "spec.rules.0.http.paths"), 1)
	require.Equal(t, "p1-apigw", field(t, ingress, "spec.rules.0.http.paths.0.backend.service.name"))
	checkServicePorts(t, all["Service/p1-mqtt"], map[string]int{"mqtt": 1883, "mqtt-tls": 8883, "mqtt-wss": 8084})
	connections := connections(t, all["NetworkPolicy/p1-connector"], "ingress")
	require.Contains(t, connections, "*:1883/TCP")
	require.NotContains(t, connections, "*:8083/TCP")
	env := envVars(t, all["Deployment/p1-connector"])
	require.Equal(t, ":1883", env["IOT_CONNECTOR_MQTT__TCP_ADDR"])
	for _, name := range []string{"connector", "processor"} {
		require.Equal(t, "data-plane", field(t, all[workloadKey(name)], "spec.template.spec.priorityClassName"))
	}
	require.NotContains(t, field(t, all["Deployment/p1-command"], "spec.template.spec"), "priorityClassName")
	require.NotContains(t, all, "Deployment/p1-script-p1")
	for _, pool := range []string{"p0", "large-1", "p2", "p3"} {
		key := "/p1-script-" + pool
		for _, kind := range []string{"Service", "Deployment", "PodDisruptionBudget", "ServiceMonitor", "HorizontalPodAutoscaler", "ExternalSecret", "NetworkPolicy"} {
			require.Contains(t, all, kind+key)
		}
		require.Equal(t, pool, envVars(t, all["Deployment"+key])["IOT_SCRIPT_POOL__NAME"])
	}
	for _, name := range []string{"product", "command", "processor"} {
		env := envVars(t, all[workloadKey(name)])
		prefix := "IOT_" + strings.ToUpper(name) + "_SCRIPT__"
		require.Equal(t, "large-1", env[prefix+"DEDICATED__"+strings.ToUpper(tenant)])
		for _, pool := range []string{"large-1", "p2"} {
			attrs := prefix + "POOLS__" + strings.ToUpper(pool) + "__"
			require.Equal(t, "dns:///p1-script-"+pool+":9000", env[attrs+"TARGET"])
			require.Equal(t, "2s", env[attrs+"TIMEOUT"])
			require.Equal(t, "1", env[attrs+"MAX_ATTEMPTS"])
		}
		require.NotContains(t, env, prefix+"POOLS__P0__TARGET")
		require.NotContains(t, env, prefix+"POOLS__P3__TARGET")
		if name == "processor" {
			require.Equal(t, "p0", env[prefix+"DRAINING_POOLS"])
		} else {
			require.NotContains(t, env, prefix+"DRAINING_POOLS")
		}
	}
}

func TestCanaryDigests(t *testing.T) {
	t.Parallel()
	baseline := "sha256:" + strings.Repeat("a", 64)
	next := "sha256:" + strings.Repeat("b", 64)
	all := renderObjects(t, "p1", "--set-string", "image.digests.data="+baseline+",image.digests.script="+baseline,
		"--set-string", "image.canary.script-p1="+next+",image.canary.data-writer="+next)
	for name, digest := range map[string]string{
		"script-p0": baseline, "script-p1": next, "data-api": baseline, "data-writer": next,
	} {
		require.Equal(t, "starling/"+serviceName(name)+"@"+digest, field(t, all[workloadKey(name)], "spec.template.spec.containers.0.image"))
	}
	require.Equal(t, "starling/data@"+next, field(t, all["Job/p1-data-migrate"], "spec.template.spec.containers.0.image"))
	reject(t, "--set-string", "image.canary.script-unknown="+next)
	reject(t, "--set-string", "image.canary.data-api="+next)
}

// TestWriterBootstrap 检查首次部署的依赖闭包，确保写端建立 durable 之前没有 EVENTS 发布者。
func TestWriterBootstrap(t *testing.T) {
	t.Parallel()
	const stage = "writerBootstrap=true"
	bootstrap := renderObjects(t, "p1", "--set", stage)
	full := renderObjects(t, "p1", "--is-upgrade")
	selected := []string{"iam", "iam-egress", "product", "device", "pki", "scheduler", "data-writer", "script-p0", "script-p1"}
	deps := calls()
	require.Len(t, bootstrap, 7*len(selected)+len(migrationServices())+4+1)
	for _, service := range migrationServices() {
		key := "Job/p1-" + service + "-migrate"
		require.Equal(t, full[key], bootstrap[key])
	}
	for _, name := range selected {
		scaler := "HorizontalPodAutoscaler"
		if name == "data-writer" {
			scaler = "ScaledObject"
		}
		kinds := []string{scaler, "Deployment", "Service", "ServiceMonitor", "ExternalSecret", "PodDisruptionBudget"}
		for _, kind := range kinds {
			key := kind + "/p1-" + name
			require.Contains(t, bootstrap, key)
			require.Equal(t, full[key], bootstrap[key])
		}
		key := "NetworkPolicy/p1-" + name
		require.ElementsMatch(t, connections(t, full[key], "egress"), connections(t, bootstrap[key], "egress"))
		ingress := []string{"monitoring/prometheus:9090/TCP"}
		for _, source := range selected {
			if slices.Contains(deps[source], name) {
				ingress = append(ingress, source+":9000/TCP")
			}
		}
		require.ElementsMatch(t, ingress, connections(t, bootstrap[key], "ingress"))
	}
	for _, name := range []string{"processor", "command", "connector", "data-api", "push", "apigw", "script-r0", "rule-eval", "rule-sink-default", "alarm", "notify-api", "notify-egress"} {
		require.NotContains(t, bootstrap, workloadKey(name))
		require.Contains(t, full, workloadKey(name))
	}
	require.NotContains(t, bootstrap, "Ingress/p1-api")
	require.NotContains(t, bootstrap, "Service/p1-mqtt")
	reject(t, "--set", stage, "--is-upgrade")
	reject(t, "--set", stage+",migrationAccessFor=p1")
	reject(t, "--namespace", "databases", "--set", stage+",readerAccessFor=p1,readerClientNamespace=iot")
}
