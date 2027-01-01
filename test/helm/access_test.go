//go:build helm

package helm_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// 逐条核对信任边界。名称和端口来自各服务的设计附录，不读取 Chart 自身的调用表。
func calls() map[string][]string {
	return map[string][]string{
		"iam":               {"iam-egress"},
		"iam-egress":        {},
		"apigw":             {"command", "connector", "data-api", "device", "iam", "pki", "processor", "product", "rule-eval", "alarm", "notify-api"},
		"pki":               {"iam", "device"},
		"device":            {"iam", "product"},
		"product":           {"device", "iam", "script-p0", "script-p1"},
		"command":           {"rule-eval", "device", "iam", "product", "scheduler", "script-p0", "script-p1"},
		"processor":         {"product", "scheduler", "script-p0", "script-p1"},
		"scheduler":         {},
		"connector":         {"iam", "product", "device", "pki"},
		"script-p0":         {"product"},
		"script-p1":         {"product"},
		"script-r0":         {"rule-eval"},
		"rule-eval":         {"iam", "device", "product", "command", "alarm", "notify-api", "data-api", "scheduler", "script-r0"},
		"rule-sink-default": {"rule-eval"},
		"alarm":             {"iam", "product", "device", "rule-eval", "notify-api", "scheduler"},
		"notify-api":        {"iam", "alarm", "rule-eval"},
		"notify-egress":     {"notify-api"},
		"data-api":          {"iam", "product", "device", "scheduler"},
		"data-writer":       {"iam", "product"},
		"push":              {"iam", "device"},
	}
}

// connections 展开一条策略内的授权。额外的 selector、分开的 namespace/pod 选择器或未限制的端口均不能通过。
func connections(t *testing.T, policy object, direction string) []string {
	t.Helper()
	key := map[string]string{"ingress": "from", "egress": "to"}[direction]
	var result []string
	for _, entry := range field(t, policy, "spec."+direction).([]any) {
		rule := entry.(object)
		peer := "*"
		if _, ok := rule[key]; ok {
			require.Len(t, rule, 2)
			require.Len(t, rule[key], 1)
			peer = peerID(t, field(t, rule, key+".0").(object))
		} else {
			require.Len(t, rule, 1)
		}
		ports := field(t, rule, "ports").([]any)
		require.NotEmpty(t, ports)
		for _, port := range ports {
			require.Len(t, port, 2)
			result = append(result, fmt.Sprintf("%s:%d/%s", peer, field(t, port, "port"), field(t, port, "protocol")))
		}
	}
	return result
}

func peerID(t *testing.T, peer object) string {
	t.Helper()
	labels := field(t, peer, "podSelector.matchLabels").(object)
	const app = "app.kubernetes.io/name"
	if _, ok := peer["namespaceSelector"]; !ok {
		require.Equal(t, object{"podSelector": object{"matchLabels": object{
			app: labels[app], "app.kubernetes.io/component": "serve", "app.kubernetes.io/instance": "p1", "starling.io/environment": "staging",
		}}}, peer)
		return labels[app].(string)
	}
	space := field(t, peer, "namespaceSelector.matchLabels").(object)["kubernetes.io/metadata.name"].(string)
	key := app
	if space == "kube-system" {
		key = "k8s-app"
	}
	require.Equal(t, object{
		"namespaceSelector": object{"matchLabels": object{"kubernetes.io/metadata.name": space}},
		"podSelector":       object{"matchLabels": object{key: labels[key]}},
	}, peer)
	return space + "/" + labels[key].(string)
}

func checkNetwork(t *testing.T, name string, all map[string]object) {
	t.Helper()
	const (
		db     = "databases/pgbouncer:6432/TCP"
		direct = "databases/postgres:5432/TCP"
		cache  = "databases/valkey:6379/TCP"
		kms    = "security/openbao:8200/TCP"
		s3     = "storage/seaweedfs-s3:8333/TCP"
	)
	peers := map[string][]string{
		"iam":               {db, direct, cache, kms, s3},
		"apigw":             {cache},
		"pki":               {db, kms},
		"device":            {db, cache, kms, s3},
		"product":           {db, kms},
		"command":           {db, direct, cache},
		"processor":         {cache},
		"scheduler":         {db, cache},
		"connector":         {cache},
		"rule-eval":         {db, cache, kms},
		"rule-sink-default": {db},
		"alarm":             {db, kms, s3},
		"notify-api":        {db, kms},
		"data-writer":       {db, cache, s3, "databases/taosadapter-writer:6041/TCP"},
		"data-api":          {db, cache, s3, "databases/taosadapter-reader:6041/TCP"},
	}
	egress := []string{"kube-system/kube-dns:53/TCP", "kube-system/kube-dns:53/UDP", "monitoring/otel-collector:4317/TCP"}
	if serviceName(name) != "script" && name != "notify-egress" && name != "iam-egress" {
		egress = append(egress, "messaging/nats:4222/TCP")
	}
	egress = append(egress, peers[name]...)
	ingress := []string{"monitoring/prometheus:9090/TCP"}
	switch name {
	case "apigw", "push":
		ingress = append(ingress, "nginx-ingress/nginx-ingress:8080/TCP")
		egress = append(egress, "iam:8080/TCP")
	case "iam":
		ingress = append(ingress, "apigw:8080/TCP", "push:8080/TCP")
	case "connector":
		ingress = append(ingress, "*:8883/TCP", "*:8084/TCP")
	}
	deps := calls()
	for caller, targets := range deps {
		if slices.Contains(targets, name) {
			ingress = append(ingress, caller+":9000/TCP")
		}
	}
	env := envVars(t, all[workloadKey(name)])
	for _, target := range deps[name] {
		egress = append(egress, target+":9000/TCP")
		checkTarget(t, env, name, target)
	}
	policy := all["NetworkPolicy/p1-"+name]
	require.ElementsMatch(t, ingress, connections(t, policy, "ingress"))
	require.ElementsMatch(t, egress, connections(t, policy, "egress"))
}

func checkTarget(t *testing.T, env map[string]string, name, target string) {
	t.Helper()
	key := serviceName(target)
	if name == "apigw" {
		key = "backends__" + key
	} else if key == "script" {
		key = "script__pools__" + strings.TrimPrefix(target, "script-")
	}
	prefix := strings.ToUpper("iot_" + serviceName(name) + "_")
	want := "dns:///p1-" + target + ":9000"
	if name == "iam" {
		require.Equal(t, want, env[prefix+"EXTERNAL_IDENTITY__EGRESS_ADDR"])
		require.NotContains(t, env, prefix+"IAM__TARGET")
		return
	}
	require.Equal(t, want, env[prefix+strings.ToUpper(key)+"__TARGET"])
	if name == "apigw" && target == "iam" {
		require.Equal(t, want, env[prefix+"IAM_INTERNAL__TARGET"])
	}
	if (name == "apigw" || name == "push") && target == "iam" {
		require.Equal(t, "http://p1-iam:8080/.well-known/jwks.json", env[prefix+"JWKS__URL"])
	}
}

func checkCredentials(t *testing.T, name string, secret object) {
	t.Helper()
	const (
		nats     = "NATS__PASSWORD"
		cache    = "CACHE__PASSWORD"
		db       = "DB__PASSWORD"
		platform = "DB_PLATFORM__PASSWORD"
		migrate  = "MIGRATE__PASSWORD"
		kms      = "KMS__TRANSIT__TOKEN"
		page     = "PAGINATION__KEY"
		td       = "TDENGINE__PASSWORD"
	)
	grants := map[string][]string{
		"apigw": {nats, cache, "PRINCIPAL_TOKEN__KEYS__APIGW1__PRIVATE_KEY"},
		"iam": {
			nats, cache, db, kms, migrate, page, "CAPTCHA__KEY", "DB_DEK__PASSWORD", "LOGIN__KEY_HASH_KEY", "PII__HMAC_KEY",
			"JWT__KEYS__IAM1__PRIVATE_KEY", "REFRESH__KEYS__REFRESH1__KEY",
			"EXTERNAL_IDENTITY__PRINCIPAL_KEY__IAMEGRESS1", "OSS__SECRET_KEY",
			"PRINCIPAL_TOKEN__KEYS__PROCESSOR1__PUBLIC_KEY", "PRINCIPAL_TOKEN__KEYS__SCHEDULER1__PUBLIC_KEY",
			"PRINCIPAL_TOKEN__KEYS__OTA1__PUBLIC_KEY",
		},
		"product":           {nats, db, kms, page},
		"pki":               {nats, db, platform, kms, page},
		"device":            {nats, cache, db, platform, kms, page, "OSS__SECRET_KEY"},
		"scheduler":         {nats, db, platform, cache, page},
		"command":           {nats, db, platform, cache, page, migrate},
		"connector":         {cache, "NATS_SIGNING__SEED"},
		"processor":         {cache},
		"push":              {nats},
		"rule-eval":         {nats, cache, db, platform, kms, page, "DEK_DB__PASSWORD"},
		"rule-sink-default": {nats, db},
		"alarm":             {nats, db, platform, kms, page, "DEK_DB__PASSWORD", "OSS__SECRET_KEY"},
		"notify-api":        {nats, db, platform, kms, page, "DEK_DB__PASSWORD", "PII_HMAC_KEY"},
		"data-api":          {nats, cache, db, td, platform, page, "OSS__SECRET_KEY"},
		"data-writer":       {nats, cache, db, td, "OSS__SECRET_KEY"},
	}
	want := append([]string{"APP__DEV_SECRET_SHA256"}, grants[name]...)
	if purgeWorkload(name) {
		want = append(want, "PURGE__DB__PASSWORD")
	}
	if !slices.Contains([]string{"iam", "iam-egress", "apigw", "scheduler"}, name) {
		want = append(want, "SERVICE_TOKEN__KEYS__"+strings.ToUpper(strings.ReplaceAll(issuer(name), "-", ""))+"1__PRIVATE_KEY")
	}
	public := map[string]bool{}
	for caller, targets := range calls() {
		if slices.Contains(targets, name) {
			if caller == "iam" {
				public["PRINCIPAL_TOKEN__KEYS__IAMEGRESS1__PUBLIC_KEY"] = true
				continue
			}
			public["PRINCIPAL_TOKEN__KEYS__"+strings.ToUpper(strings.ReplaceAll(issuer(caller), "-", ""))+"1__PUBLIC_KEY"] = true
		}
	}
	want = slices.AppendSeq(want, maps.Keys(public))
	spec := field(t, secret, "spec").(object)
	require.NotContains(t, spec, "dataFrom")
	require.Equal(t, object{"name": "starling", "kind": "SecretStore"}, spec["secretStoreRef"])
	have := make([]string, 0, len(spec["data"].([]any)))
	for _, item := range spec["data"].([]any) {
		key := field(t, item, "secretKey").(string)
		require.Equal(t, key, field(t, item, "remoteRef.property"))
		require.Equal(t, "starling/staging/"+name+"/serve", field(t, item, "remoteRef.key"))
		have = append(have, key)
	}
	require.ElementsMatch(t, want, have)
}

func TestReaderAccess(t *testing.T) {
	t.Parallel()
	const namespace = "databases"
	access := renderObjects(t, "reader", "--namespace", namespace, "--set", "readerAccessFor=p1,readerClientNamespace=iot")
	require.Len(t, access, 1)
	require.Equal(t, object{
		"podSelector": object{"matchLabels": object{"app.kubernetes.io/name": "taosadapter-reader"}},
		"policyTypes": []any{"Ingress"},
		"ingress": []any{object{
			"from": []any{object{
				"namespaceSelector": object{"matchLabels": object{"kubernetes.io/metadata.name": "iot"}},
				"podSelector": object{"matchLabels": object{
					"app.kubernetes.io/name": "data-api", "app.kubernetes.io/instance": "p1", "starling.io/environment": "staging", "app.kubernetes.io/component": "serve",
				}},
			}},
			"ports": []any{object{"port": 6041, "protocol": "TCP"}},
		}},
	}, field(t, access["NetworkPolicy/p1-tdengine-reader"], "spec"))
	reject(t, "--namespace", namespace, "--set", "readerAccessFor=p1")
	reject(t, "--namespace", namespace, "--set", "readerAccessFor=p1,readerClientNamespace=iot,migrationAccessFor=p1")
	reject(t, "--namespace", namespace, "--set", "readerAccessFor=p1,readerClientNamespace=iot,writerJobName=td-maintenance")
}

func TestWriterAccess(t *testing.T) {
	t.Parallel()
	const (
		base = "writerAccessFor=p1,writerClientNamespace=iot"
		job  = ",writerJobName=td-maintenance"
	)
	for _, invalid := range []string{
		"writerAccessFor=p1",
		base + ",migrationAccessFor=p1",
		base + ",readerAccessFor=p1,readerClientNamespace=iot",
		base + ",writerBootstrap=true",
	} {
		reject(t, "--namespace", "databases", "--set", invalid)
	}
	// 两个 adapter 可以在不同的命名空间。初始化期间额外放行同一个受控 Job。
	name := "NetworkPolicy/p1-tdengine-writer"
	labels := object{
		"app.kubernetes.io/name": "iotctl", "app.kubernetes.io/instance": "p1", "starling.io/environment": "staging", "batch.kubernetes.io/job-name": "td-maintenance",
	}
	peer := func(selector object) object {
		return object{
			"namespaceSelector": object{"matchLabels": object{"kubernetes.io/metadata.name": "iot"}},
			"podSelector":       object{"matchLabels": selector},
		}
	}
	for _, extra := range []string{"", job} {
		from := []any{peer(object{
			"app.kubernetes.io/name": "data-writer", "app.kubernetes.io/instance": "p1", "starling.io/environment": "staging", "app.kubernetes.io/component": "serve",
		})}
		if extra != "" {
			from = append(from, peer(labels))
		}
		flags := base + extra + ",peers.tdengineWriter.namespace=tsdb"
		access := renderObjects(t, "writer", "--namespace", "tsdb", "--set", flags)
		require.Len(t, access, 1)
		require.Equal(t, object{
			"podSelector": object{"matchLabels": object{"app.kubernetes.io/name": "taosadapter-writer"}},
			"policyTypes": []any{"Ingress"},
			"ingress": []any{object{
				"from": from, "ports": []any{object{"port": 6041, "protocol": "TCP"}},
			}},
		}, field(t, access[name], "spec"))
	}
	flags := "migrationAccessFor=p1" + job + ",peers.tdengineWriter.namespace=tsdb"
	access := renderObjects(t, "access", "--namespace", "iot", "--set", flags)
	require.Len(t, access, 2*len(migrationServices())+1)
	policy := access["NetworkPolicy/p1-tdengine-accounts"]
	require.Equal(t, object{"matchLabels": labels}, field(t, policy, "spec.podSelector"))
	require.ElementsMatch(t, []string{"Ingress", "Egress"}, field(t, policy, "spec.policyTypes"))
	require.Empty(t, field(t, policy, "spec.ingress"))
	require.ElementsMatch(t, []string{
		"kube-system/kube-dns:53/TCP", "kube-system/kube-dns:53/UDP", "tsdb/taosadapter-writer:6041/TCP",
	}, connections(t, policy, "egress"))
}

func TestIdentityEgress(t *testing.T) {
	t.Parallel()
	const targets = "egress.platformCIDRs[0]=10.0.0.0/8,egress.destinations.iam-egress[0]."
	all := renderObjects(t, "p1", "--set", targets+"cidr=192.168.12.0/24,egress.destinations.iam-egress[0].port=636,additionalKeyIDs.issuers.iam[0]=iamegress2")
	env := envVars(t, all[workloadKey("iam-egress")])
	require.Contains(t, env, "IOT_IAM_PRINCIPAL_TOKEN__KEYS__IAMEGRESS1__PUBLIC_KEY_FILE")
	require.Contains(t, env, "IOT_IAM_PRINCIPAL_TOKEN__KEYS__IAMEGRESS2__PUBLIC_KEY_FILE")
	require.NotContains(t, env, "IOT_IAM_EXTERNAL_IDENTITY__PRINCIPAL_KEY_FILE")
	for _, name := range []string{"iam", "iam-egress"} {
		var dest []string
		for _, rule := range field(t, all["NetworkPolicy/p1-"+name], "spec.egress").([]any) {
			peer := field(t, rule, "to.0").(object)
			if _, ok := peer["ipBlock"]; ok {
				dest = append(dest, fmt.Sprintf("%s:%d", field(t, peer, "ipBlock.cidr"), field(t, rule, "ports.0.port")))
			}
		}
		if name == "iam" {
			require.Empty(t, dest)
		} else {
			require.Equal(t, []string{"192.168.12.0/24:636"}, dest)
		}
	}
	for _, bad := range []string{"10.1.0.0/16", "169.254.169.254/32", "127.0.0.1/32"} {
		reject(t, "--set", targets+"cidr="+bad+",egress.destinations.iam-egress[0].port=389")
	}
	reject(t, "--set", targets+"cidr=192.168.12.0/24,egress.destinations.iam-egress[0].port=5432")
	reject(t, "--set", "objectIdentities.device=iot-iam")
}

// TestIdentityEgressRotation 确认切换签发 kid 时私钥的远端属性一起变化。属性名不变时 ExternalSecret 不会立即同步，
// iam 会以新 kid 和旧私钥启动并照常就绪，调用却全部被拒绝。
func TestIdentityEgressRotation(t *testing.T) {
	t.Parallel()
	const mounted = "EXTERNAL_IDENTITY__PRINCIPAL_KEY"
	for kid, flags := range map[string]string{
		"iamegress1": "additionalKeyIDs.issuers.iam[0]=iamegress2",
		"iamegress2": "keyIDs.iam=iamegress2,additionalKeyIDs.issuers.iam[0]=iamegress1",
	} {
		t.Run(kid, func(t *testing.T) {
			t.Parallel()
			all := renderObjects(t, "p1", "--set", flags)
			want := mounted + "__" + strings.ToUpper(kid)
			var synced []string
			for _, item := range field(t, all["ExternalSecret/p1-iam"], "spec.data").([]any) {
				if key := field(t, item, "secretKey").(string); strings.HasPrefix(key, mounted) {
					require.Equal(t, key, field(t, item, "remoteRef.property"))
					synced = append(synced, key)
				}
			}
			require.Equal(t, []string{want}, synced)

			iam := all[workloadKey("iam")]
			env := envVars(t, iam)
			require.Equal(t, kid, env["IOT_IAM_EXTERNAL_IDENTITY__KEY_ID"])
			require.Equal(t, "/var/run/secrets/iot/"+mounted, env["IOT_IAM_EXTERNAL_IDENTITY__PRINCIPAL_KEY_FILE"])
			var projected []any
			for _, volume := range field(t, iam, "spec.template.spec.volumes").([]any) {
				if volume.(object)["name"] != "credentials" {
					continue
				}
				for _, item := range field(t, volume, "secret.items").([]any) {
					if item.(object)["path"] == mounted {
						projected = append(projected, item)
					}
				}
			}
			require.Equal(t, []any{object{"key": want, "path": mounted}}, projected)
		})
	}
}
