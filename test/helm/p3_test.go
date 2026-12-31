//go:build helm

package helm_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func rolloutWorkloads() []string {
	return []string{"rule-eval", "rule-sink-default", "notify-api", "notify-egress", "alarm", "data-api", "data-writer", "command"}
}

func checkTenantRollout(t *testing.T, name string, vars map[string]string, internal, external string) {
	t.Helper()
	prefix := "IOT_" + strings.ToUpper(serviceName(name)) + "_ROLLOUT__"
	for key, value := range map[string]string{"INTERNAL": internal, "EXTERNAL": external} {
		require.Contains(t, vars, prefix+key, name)
		require.Equal(t, value, vars[prefix+key], name)
	}
}

func TestTenantRollout(t *testing.T) {
	t.Parallel()
	const second = "019bdc3e-7c00-7089-85a6-a194291c231b"
	defaults := renderObjects(t, "p1")
	next := renderObjects(t, "p1", "--is-upgrade", "--set", "rollout.internal={"+tenant+","+second+"},rollout.external={"+second+"}")
	for _, name := range rolloutWorkloads() {
		checkTenantRollout(t, name, envVars(t, defaults[workloadKey(name)]), "", "")
		checkTenantRollout(t, name, envVars(t, next[workloadKey(name)]), tenant+","+second, second)
	}
	for _, service := range migrationServices() {
		for key := range envVars(t, next["Job/p1-"+service+"-migrate"]) {
			require.NotContains(t, key, "_ROLLOUT__")
		}
	}
}

func TestRuleArchiveBudget(t *testing.T) {
	t.Parallel()
	const (
		rpc     = "IOT_RULE_WORKFLOW__ARCHIVE_RPC_PER_SECOND"
		reserve = "IOT_RULE_WORKFLOW__ARCHIVE_RESERVED_BYTES"
	)
	all := renderObjects(t, "p1")
	eval := envVars(t, all[workloadKey("rule-eval")])
	require.Equal(t, "40", eval[rpc])
	require.Equal(t, "5497558138880", eval[reserve])
	for _, resource := range []string{workloadKey("rule-sink-default"), "Job/p1-rule-migrate"} {
		vars := envVars(t, all[resource])
		require.NotContains(t, vars, rpc)
		require.NotContains(t, vars, reserve)
	}
	next := renderObjects(t, "p1", "--is-upgrade", "--set", "archive.rpcPerSecond=4,archive.reservedBytes=549755813888")
	eval = envVars(t, next[workloadKey("rule-eval")])
	require.Equal(t, "4", eval[rpc])
	require.Equal(t, "549755813888", eval[reserve])
}

func TestWorkloadIsolation(t *testing.T) {
	t.Parallel()
	r := render(t, "prod", "rollout.internal={"+tenant+"},rollout.external={"+tenant+"}")
	keys := signingKeys(t, r.KeyIDs)
	// 两端配置都有效，跨角色挂载时必须拒绝。各单元的调用方、签发者和凭据没有交集。
	for _, pair := range [][2]string{{"rule-eval", "rule-sink-default"}, {"notify-api", "notify-egress"}, {"script-p0", "script-r0"}} {
		for i, name := range pair {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				service := serviceName(name)
				cfg := serviceFile(t, name, r.KeyIDs)
				vars, _ := r.project(t, r.pods[name], keys)
				_, err := load(service, cfg, vars)
				require.NoError(t, err)
				_, err = load(service, serviceFile(t, pair[1-i], r.KeyIDs), vars)
				require.Error(t, err)
				if name != "rule-sink-default" && name != "notify-egress" {
					return
				}
				prefix := "IOT_" + strings.ToUpper(service) + "_"
				for _, field := range []string{"DEK_DB__PASSWORD", "DB_PLATFORM__PASSWORD", "KMS__TRANSIT__TOKEN", "PAGINATION__KEY"} {
					_, err = load(service, cfg, append(slices.Clip(vars), prefix+field+"="+credential(t, keys, field)))
					require.Error(t, err, field)
				}
			})
		}
	}
}

func TestMaintenanceJobs(t *testing.T) {
	t.Parallel()
	all := renderObjects(t, "p1", "--is-upgrade")
	for index, service := range []string{"scheduler", "rule", "alarm", "notify"} {
		short := service
		if service == "scheduler" {
			short = "sched"
		}
		cron := all["CronJob/p1-part-"+short]
		require.Equal(t, fmt.Sprintf("%d 0 * * *", (index+1)*10), field(t, cron, "spec.schedule"))
		require.Equal(t, "Etc/UTC", field(t, cron, "spec.timeZone"))
		require.Equal(t, "Forbid", field(t, cron, "spec.concurrencyPolicy"))
		require.Equal(t, 3, field(t, cron, "spec.failedJobsHistoryLimit"))
		job := all["Job/p1-"+service+"-migrate"]
		template := field(t, cron, "spec.jobTemplate.spec.template")
		container := field(t, template, "spec.containers.0").(object)
		require.Equal(t, []any{"migrate", "partitions"}, container["args"])
		// 维护与迁移只能有子命令差异，凭据、镜像和网络授权完全一致。
		container["args"] = []any{"migrate", "up"}
		require.Equal(t, field(t, job, "spec.template"), template)
	}
}

func TestIngestIdentity(t *testing.T) {
	t.Parallel()
	all := renderObjects(t, "p1")
	require.NotContains(t, all, "Deployment/p1-processor")
	instances := all["Service/p1-processor-instances"]
	require.Equal(t, "None", field(t, instances, "spec.clusterIP"))
	require.Equal(t, "identity", field(t, instances, "metadata.labels").(object)["app.kubernetes.io/component"])
	proc := all[workloadKey("processor")]
	require.Equal(t, field(t, proc, "spec.template.metadata.labels"), field(t, instances, "spec.selector"))
	vars := envVars(t, proc)
	require.Equal(t, "processor-$(IOT_PROCESSOR_INGEST__VERIFY_SLOT)", vars["IOT_PROCESSOR_NATS__USER"])
	require.Equal(t, "/var/run/secrets/processor-slot/nats", vars["IOT_PROCESSOR_NATS__PASSWORD_FILE"])
	mount := field(t, proc, "spec.template.spec.containers.0.volumeMounts.3")
	require.Equal(t, vars["IOT_PROCESSOR_NATS__PASSWORD_FILE"], field(t, mount, "mountPath"))
	require.Equal(t, "slot-$(IOT_PROCESSOR_INGEST__VERIFY_SLOT)", field(t, mount, "subPathExpr"))
	slots := field(t, all["ExternalSecret/p1-processor-slots"], "spec.data").([]any)
	require.Len(t, slots, 4)
	for i, slot := range slots {
		require.Equal(t, fmt.Sprintf("slot-%d", i), field(t, slot, "secretKey"))
		require.Equal(t, fmt.Sprintf("starling/staging/processor-%d/serve", i), field(t, slot, "remoteRef.key"))
		require.Equal(t, "NATS__PASSWORD", field(t, slot, "remoteRef.property"))
	}
	for unit, want := range map[string][]string{
		"processor":   {"source_epoch", "baseline.json"},
		"data-writer": {"source_epoch", "baseline.json", "proof_epoch"},
		"rule-eval":   {"source_epoch", "proof_epoch"},
	} {
		vol := field(t, all[workloadKey(unit)], "spec.template.spec.volumes.2.configMap")
		require.Equal(t, "p1-ingest", field(t, vol, "name"))
		names := make([]string, 0, len(want))
		for _, pair := range field(t, vol, "items").([]any) {
			require.Equal(t, field(t, pair, "key"), field(t, pair, "path"))
			names = append(names, field(t, pair, "key").(string))
		}
		require.ElementsMatch(t, want, names)
	}
	writer := all[workloadKey("data-writer")]
	require.Equal(t, "p1-ingest-plan-maintainer", field(t, writer, "spec.template.spec.volumes.3.secret.secretName"))
	require.Equal(t, "ingest-plan-maintainer", envVars(t, writer)["IOT_DATA_WRITER__INGEST__PLAN_MAINTAINER_NATS__USER"])
}

func TestSubscriptionIngress(t *testing.T) {
	t.Parallel()
	all := renderObjects(t, "p1", "--set", "ingress.ruleSubscriptions=true,ingress.trustedProxies={10.23.4.1/32},subscriptions.tenants={"+tenant+"}")
	gateway := all["Ingress/p1-api"]
	require.Equal(t, "p1-push,p1-rule-eval", field(t, gateway, "metadata.annotations").(object)["nginx.org/websocket-services"])
	require.Equal(t, object{
		"path": "/ws/v1/ruleSubscriptions/", "pathType": "Prefix",
		"backend": object{"service": object{"name": "p1-rule-eval", "port": object{"number": 8080}}},
	}, field(t, gateway, "spec.rules.0.http.paths.0"))
	require.Contains(t, connections(t, all["NetworkPolicy/p1-rule-eval"], "ingress"), "nginx-ingress/nginx-ingress:8080/TCP")
	for workload, key := range map[string]string{"rule-eval": "IOT_RULE_SUBSCRIPTION", "push": "IOT_PUSH_HTTP_EDGE", "apigw": "IOT_APIGW_GATEWAY"} {
		vars := envVars(t, all[workloadKey(workload)])
		require.Equal(t, "10.23.4.1/32", vars[key+"__TRUSTED_PROXIES"])
	}
	require.Equal(t, tenant, envVars(t, all[workloadKey("rule-eval")])["IOT_RULE_SUBSCRIPTION__TENANTS"])
}

func TestExternalDeliveryGroups(t *testing.T) {
	t.Parallel()
	// 仅渲染，不解析域名、不向目标联网。IPv4 与 IPv6 必须各自绑定端口。
	all := renderObjects(t, "p1", "--is-upgrade",
		"--set", "keyIDs.rule-sink-east=sinkeast1,sink.groups.east.tenants={"+tenant+"}",
		"--set-json", `egress={"platformCIDRs":["10.0.0.0/8","fd00::/8"],"destinations":{"rule-sink-east":[{"cidr":"9.9.9.9/32","port":9093},{"cidr":"2606:4700::/32","port":5671}],"notify-egress":[{"cidr":"1.1.1.1/32","port":465}]}}`)
	const demo = "019ba570-0000-7000-8000-000000000001"
	for name, want := range map[string]string{"rule-sink-default": "default=" + demo, "rule-sink-east": "east=" + tenant, "rule-eval": "default=" + demo + ";east=" + tenant} {
		vars := envVars(t, all[workloadKey(name)])
		require.Equal(t, want, vars["IOT_RULE_SINK__BINDINGS"])
	}
	east := envVars(t, all[workloadKey("rule-sink-east")])
	require.Equal(t, "east", east["IOT_RULE_SINK__GROUP"])
	require.Equal(t, "rule-sink-east", east["IOT_RULE_NATS__USER"])
	require.Equal(t, "sinkeast1", east["IOT_RULE_SERVICE_TOKEN__ACTIVE"])
	require.Equal(t, "10.0.0.0/8,fd00::/8", east["IOT_RULE_SINK__DENY_CIDRS"])
	require.Equal(t, east["IOT_RULE_SINK__DENY_CIDRS"], envVars(t, all[workloadKey("notify-egress")])["IOT_NOTIFY_EGRESS__DENY_CIDRS"])
	require.Contains(t, envVars(t, all[workloadKey("rule-eval")]), "IOT_RULE_PRINCIPAL_TOKEN__KEYS__SINKEAST1__PUBLIC_KEY_FILE")
	triggers := field(t, all["ScaledObject/p1-rule-sink-east"], "spec.triggers").([]any)
	require.Len(t, triggers, 2)
	checkTriggers(t, triggers[:1], map[string]string{"rule-sink-east": "SINK_east"})
	for key, policy := range all {
		if !strings.HasPrefix(key, "NetworkPolicy/") {
			continue
		}
		var targets []string
		for _, rule := range field(t, policy, "spec.egress").([]any) {
			peer := field(t, rule, "to.0").(object)
			if _, ok := peer["ipBlock"]; !ok {
				continue
			}
			require.Len(t, peer, 1)
			require.Len(t, field(t, rule, "to"), 1)
			require.Len(t, field(t, rule, "ports"), 1)
			require.Equal(t, "TCP", field(t, rule, "ports.0.protocol"))
			targets = append(targets, fmt.Sprintf("%s:%d", field(t, peer, "ipBlock.cidr"), field(t, rule, "ports.0.port")))
		}
		switch key {
		case "NetworkPolicy/p1-rule-sink-east":
			require.ElementsMatch(t, []string{"9.9.9.9/32:9093", "2606:4700::/32:5671"}, targets)
		case "NetworkPolicy/p1-notify-egress":
			require.Equal(t, []string{"1.1.1.1/32:465"}, targets)
		default:
			require.Empty(t, targets, key)
		}
	}
}

func TestNoSinkGroups(t *testing.T) {
	t.Parallel()
	all := renderObjects(t, "p1", "--set", "sink.groups.default=null,keyIDs.rule-sink-default=null")
	for key := range all {
		require.NotContains(t, key, "rule-sink-")
	}
	vars := envVars(t, all[workloadKey("rule-eval")])
	require.Empty(t, vars["IOT_RULE_SINK__BINDINGS"])
	require.NotContains(t, vars, "IOT_RULE_PRINCIPAL_TOKEN__KEYS__RULESINKDEFAULT1__PUBLIC_KEY_FILE")
}

func TestServiceSigningRotation(t *testing.T) {
	t.Parallel()
	all := renderObjects(t, "p1", "--set", "additionalKeyIDs.issuers.rule={rule2},additionalKeyIDs.issuers.script-r0={scriptr02}")
	for _, name := range workloads() {
		vars := envVars(t, all[workloadKey(name)])
		prefix := "IOT_" + strings.ToUpper(serviceName(name)) + "_"
		for _, pair := range [][2]string{{"RULE1", "RULE2"}, {"SCRIPTR01", "SCRIPTR02"}} {
			public := prefix + "PRINCIPAL_TOKEN__KEYS__"
			_, old := vars[public+pair[0]+"__PUBLIC_KEY_FILE"]
			_, next := vars[public+pair[1]+"__PUBLIC_KEY_FILE"]
			require.Equal(t, old, next, name)
			require.NotContains(t, vars, prefix+"SERVICE_TOKEN__KEYS__"+pair[1]+"__PRIVATE_KEY_FILE")
		}
	}
}

func TestRejectUnsafeDelivery(t *testing.T) {
	t.Parallel()
	for _, override := range []string{
		"rollout.internal={*}",
		"rollout.external={*}",
		"rollout.internal={" + tenant + "," + tenant + "}",
		"rollout.external={" + tenant + "}",
		"rollout.internal={" + tenant + "},rollout.external={019ba570-0000-7000-8000-000000000001}",
		"sink.slotsPerGroup=1,sink.groups.default.tenants={" + tenant + ",019ba570-0000-7000-8000-000000000001}",
		"sink.groups.app.tenants={" + tenant + "},keyIDs.rule-sink-app=app2",
		"sink.groups.confirmed.tenants={" + tenant + "},keyIDs.rule-sink-confirmed=confirmed2",
		"sink.groups.a.tenants={" + tenant + "}",
		"sink.groups.default.tenants={*}",
		"sink.groups.east.tenants={019ba570-0000-7000-8000-000000000001},keyIDs.rule-sink-east=east1",
		"keyIDs.rule-sink-none=unused1",
		"subscriptions.tenants={*}",
		"archive.rpcPerSecond=0",
		"archive.rpcPerSecond=41",
		"archive.reservedBytes=0",
		"ingress.ruleSubscriptions=true,ingress.trustedProxies={10.0.0.0/8}",
		"ingress.ruleSubscriptions=true,subscriptions.tenants={" + tenant + "}",
		"ingress.trustedProxies={0.0.0.0/0}",
		"script.pools={p0,r0}",
		"script.rulePools={p0}",
		"objectIdentities.alarm=iot-device",
		"workloadScaling.rule-sink.maxReplicas=9",
		"workloadScaling.notify-api.maxReplicas=9",
		"workloadScaling.rule-eval.maxReplicas=17",
		"additionalKeyIDs.issuers.rule={alarm1}",
		"additionalKeyIDs.issuers.unknown={unused1}",
		"egress.destinations.notify-egress[0].cidr=9.9.9.9/32,egress.destinations.notify-egress[0].port=443",
	} {
		t.Run(override, func(t *testing.T) { t.Parallel(); reject(t, "--set", override) })
	}
	for _, cidr := range []string{
		"10.0.0.1/32", "127.0.0.1/32", "169.254.169.254/32", "168.63.129.16/32", "100.64.0.0/10", "203.0.113.1/32",
		"9.9.9.256/32", "09.0.0.0/8", "9.9.9.1/24", "9.9.9.9/33", "::1/128", "2001:db8::/32", "2002::/16",
		"2606::1::1/128", "2606:1::/129", "2606:1::/16", "9.9.0.0/16", "9.9.9.17/32", "2606:4700::/32", "2606:4700:100::1/128",
	} {
		t.Run(cidr, func(t *testing.T) {
			t.Parallel()
			reject(t, "--set-json", fmt.Sprintf(`egress={"platformCIDRs":["9.9.9.0/27","2606:4700:100::/48"],"destinations":{"notify-egress":[{"cidr":%q,"port":443}]}}`, cidr))
		})
	}
	for _, dest := range []string{"alarm", "notify-egress", "rule-sink-default", "rule-sink-absent"} {
		t.Run(dest, func(t *testing.T) {
			t.Parallel()
			port := 9093
			if dest == "rule-sink-default" {
				port = 465
			}
			reject(t, "--set-json", fmt.Sprintf(`egress={"platformCIDRs":["10.0.0.0/8"],"destinations":{%q:[{"cidr":"1.1.1.1/32","port":%d}]}}`, dest, port))
		})
	}
}
