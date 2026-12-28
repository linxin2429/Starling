package cli_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestNATS(t *testing.T) {
	t.Parallel()
	url := mqtest.RunServer(t)
	h := newHarness(t, "IOT_IOTCTL_NATS__SERVERS="+url)

	assert.Contains(t, h.mustFail("nats", "status"), mq.ErrStreamMismatch.Error(), "尚未初始化")
	out := h.mustRun("nats", "init")
	assert.Contains(t, out, "副本数 1")
	for _, name := range []string{
		mq.StreamDomain, mq.StreamAudit, mq.StreamDLQ, mq.StreamTasks, "EVENTS_0", "EVENTS_7",
		mq.StreamTimers, mq.StreamScriptRetry, "UPLINK_0", "UPLINK_7", "TRACE_0", "TRACE_7",
		leader.DefaultBucket,
	} {
		assert.Contains(t, out, name)
	}
	assert.NotContains(t, out, "失败")
	h.mustRun("nats", "init", "--replicas", "1") // 幂等
	out = h.mustRun("nats", "status")
	assert.Contains(t, out, "MaxBytes=33554432 subjects=iot.up.7,iot.up.7.sim")
	assert.Contains(t, out, "MaxBytes=67108864 subjects=iot.scriptretry.>")
	assert.Contains(t, out, "MaxBytes=33554432 subjects=timer.>")
	assert.Contains(t, out, "MaxBytes=2684354560 subjects=audit.>")
	assert.Regexp(t, `kv\s+`+leader.DefaultBucket+`\s+就绪`, out)
	assert.NotContains(t, out, "失败")

	// 单节点无法满足 3 副本：逐项报告失败，退出码非 0。
	errOut := h.mustFail("nats", "init", "--replicas", "3")
	assert.Contains(t, errOut, "stream DOMAIN")
	h.mustFail("nats", "init", "--replicas", "0")
	h.mustFail("nats", "init", "--replicas", "6")
}

func TestNATSConfigAndConnect(t *testing.T) {
	t.Parallel()
	// 缺少 servers：在连接前报配置错误。
	assert.Contains(t, newHarness(t).mustFail("nats", "status"), "nats.servers")

	assert.Contains(t, newHarness(t, "IOT_IOTCTL_NATS__SERVERS=nats://nats:4222",
		"IOT_IOTCTL_EVENTS_MAX_BYTES=0").mustFail("nats", "init"), "events_max_bytes")

	// 未指定 --replicas 时按 env 选择副本数；经注入点取得配置。
	cfgFile := filepath.Join(t.TempDir(), "iotctl.yaml")
	yaml := "env: prod\nkms:\n  provider: transit\nnats:\n  servers: [\"nats://nats:4222\"]\n  user: iotctl\n"
	require.NoError(t, os.WriteFile(cfgFile, []byte(yaml), 0o600))
	// 低熵口令：满足生产环境的长度与弱口令检查，又不会被 gitleaks 判为疑似密钥
	h := newHarness(t, "IOT_IOTCTL_NATS__PASSWORD=nats-nats-nats-nats")
	var got mq.Config
	h.deps.ConnectNATS = func(_ context.Context, cfg mq.Config) (jetstream.JetStream, func(context.Context) error, error) {
		got = cfg
		return nil, nil, errors.New("connection refused")
	}
	code, out, errOut := h.run("-c", cfgFile, "nats", "init")
	assert.Equal(t, 1, code)
	assert.Contains(t, out, "副本数 3")
	assert.Contains(t, errOut, "connection refused")
	assert.Equal(t, []string{"nats://nats:4222"}, got.Servers)
	assert.Equal(t, "iotctl", got.User)
	assert.Equal(t, "nats-nats-nats-nats", got.Password)
	assert.Equal(t, "iotctl", got.Name)
	h.mustFail("-c", cfgFile, "nats", "status")

	// 关闭连接失败一并报告。
	url := mqtest.RunServer(t)
	closing := newHarness(t, "IOT_IOTCTL_NATS__SERVERS="+url)
	closing.deps.ConnectNATS = func(ctx context.Context, cfg mq.Config) (jetstream.JetStream, func(context.Context) error, error) {
		c, err := mq.Connect(ctx, cfg)
		if err != nil {
			return nil, nil, err
		}
		return c.JetStream(), func(ctx context.Context) error {
			return errors.Join(c.Close(ctx), errors.New("drain timeout"))
		}, nil
	}
	assert.Contains(t, closing.mustFail("nats", "init"), "关闭 NATS 连接")
}

func TestJWTKeyPair(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "keys")
	h := newHarness(t)
	out := h.mustRun("jwt", "keypair", "--dir", dir, "--kid", "iamdev1")
	assert.Contains(t, out, "kid=iamdev1")
	assert.Contains(t, out, filepath.Join(dir, "iamdev1.key"))
	assert.NotContains(t, out, "PRIVATE KEY", "不输出私钥")
	for _, name := range []string{"iamdev1.key", "iamdev1.pub"} {
		_, err := os.Stat(filepath.Join(dir, name))
		require.NoError(t, err)
	}
	assert.Contains(t, h.mustFail("jwt", "keypair", "--dir", dir, "--kid", "iamdev1"), "--force")
	h.mustRun("jwt", "keypair", "--dir", dir, "--kid", "iamdev1", "--force")
	h.mustFail("jwt", "keypair", "--dir", dir)
	h.mustFail("jwt", "keypair", "--dir", dir, "--kid", "IamDev1")
	h.mustFail("jwt", "keypair", "--kid", "iamdev1")
}

func TestNATSStreamBudget(t *testing.T) {
	t.Parallel()
	server := "IOT_IOTCTL_NATS__SERVERS=" + mqtest.RunServer(t)
	defaultPlan := newHarness(t, server)
	defaultPlan.mustRun("nats", "init")
	const larger = "IOT_IOTCTL_DOMAIN_MAX_BYTES=3221225472"
	limited := newHarness(t, server, larger, "IOT_IOTCTL_STREAM_BUDGET_BYTES=10737418240")
	assert.Contains(t, limited.mustFail("nats", "init"), "stream_budget_bytes")
	expanded := newHarness(t, server, larger, "IOT_IOTCTL_STREAM_BUDGET_BYTES=11811160064")
	assert.Contains(t, expanded.mustFail("nats", "status"), "DOMAIN MaxBytes 期望 3221225472，实际 2147483648")
	expanded.mustRun("nats", "init")
	assert.Contains(t, defaultPlan.mustFail("nats", "init"), "不能下调")
	expanded.mustRun("nats", "status")
}

func TestP3GuardEvidence(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	origin, proof := filepath.Join(dir, "baseline.json"), filepath.Join(dir, "guards.json")
	h := newHarness(t, "IOT_IOTCTL_NATS__SERVERS="+mqtest.RunServer(t),
		"IOT_IOTCTL_P3__SOURCE_EPOCH=0190f3c2-7a4b-7c3d-8e5f-0123456789aa",
		"IOT_IOTCTL_P3__BASELINE_PATH="+origin, "IOT_IOTCTL_STREAM_BUDGET_BYTES=21474836480")
	h.mustFail("nats", "guard-evidence")
	h.mustFail("nats", "guard-evidence", "--out", proof)
	out := h.mustRun("nats", "init")
	require.Contains(t, out, "PROC_PLAN_7")
	require.Contains(t, h.mustRun("nats", "status"), "PROC_GUARD")
	require.Contains(t, h.mustRun("nats", "guard-evidence", "--out", proof), "guard_last_seq=8")
	h.mustFail("nats", "guard-evidence", "--out", proof)
	b, err := ingest.ReadBaseline(origin)
	require.NoError(t, err)
	r, err := ingest.ReadGuardRecovery(proof, b)
	require.NoError(t, err)
	require.Equal(t, b.Guards, r.Guards)
}
