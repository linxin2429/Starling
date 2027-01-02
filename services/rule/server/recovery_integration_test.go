//go:build integration

package server

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/rule/conf"
	wd "github.com/linxin2429/Starling/services/rule/internal/data/workflow"
)

// 重建流之后，正在运行的副本照常就绪但不领取。按手册执行命令后不需要重新启动，就从新流继续。
// 命令使用仓库中的配置文件和执行单元的账号，不读取其余凭据，也不输出口令。
func TestSourceRecoveryCommand(t *testing.T) {
	s := &stack{iam: &iamPeer{}, tenant: idgen.NewString(), user: idgen.NewString(), device: idgen.NewString(), product: idgen.NewString()}
	c := s.config(t)
	ctx := t.Context()
	bus, err := mq.Connect(ctx, c.NATS)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, bus.Close(context.Background())) })
	pool, err := db.Open(ctx, c.DB)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	count := func(ctx context.Context, where string) int {
		n := -1
		_ = pool.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(ctx context.Context) error {
			return pool.Conn(ctx).Raw("SELECT count(*) FROM rule_source_progress WHERE " + where).Scan(&n).Error
		})
		return n
	}
	start := func() (*Handle, func()) {
		h, err := New(ctx, c, app.WithoutDefaultLogger())
		require.NoError(t, err)
		running, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- h.Run(running) }()
		t.Cleanup(stop)
		require.Eventually(t, func() bool { return h.app.Health().Readiness(running).Up() },
			30*time.Second, 50*time.Millisecond, "来源封存时也照常就绪")
		return h, func() { stop(); require.NoError(t, <-done) }
	}
	_, stop := start()
	require.Eventually(t, func() bool { return count(ctx, "gap_reason=''") == 5 }, 30*time.Second, 50*time.Millisecond)
	stop()
	opts := mq.StreamOptions{}
	for _, cfg := range requiredStreams(1) {
		if cfg.Name == mq.StreamDomain || cfg.Name == mq.StreamTimers || cfg.Name == "EVENTS_0" {
			require.NoError(t, bus.JetStream().DeleteStream(ctx, cfg.Name))
		}
	}
	require.NoError(t, mq.EnsureStreams(ctx, bus.JetStream(), mq.EventsStream(0, opts), mq.DomainStream(opts), mq.TimerStream(opts)))
	_, stop = start()
	require.Eventually(t, func() bool { return count(ctx, "gap_reason='STREAM_REPLACED'") == 5 },
		30*time.Second, 50*time.Millisecond)

	secret := idgen.NewString()
	file := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(file, []byte(secret), 0o600))
	dsn := filepath.Join(t.TempDir(), "pg")
	require.NoError(t, os.WriteFile(dsn, []byte(c.DB.Password), 0o600))
	t.Setenv(conf.EnvPrefix+"APP__ENV", "test")
	t.Setenv(conf.EnvPrefix+"DB__DSN", c.DB.DSN)
	t.Setenv(conf.EnvPrefix+"DB__PASSWORD_FILE", dsn)
	t.Setenv(conf.EnvPrefix+"NATS__SERVERS", c.NATS.Servers[0])
	t.Setenv(conf.EnvPrefix+"NATS__PASSWORD_FILE", file)
	t.Setenv(conf.EnvPrefix+"KMS__LOCAL__KEYS_FILE", filepath.Join(t.TempDir(), "absent"))
	type report struct {
		NATS string
		wd.SealedSources
	}
	run := func(args ...string) (report, string, error) {
		var out bytes.Buffer
		cmd := cli.NewRootCommand(cli.Spec{Name: "rule", Commands: []*cobra.Command{SourceRecoveryCommand()}, Out: &out})
		cmd.SetArgs(append([]string{"--config", "../../../configs/rule.yaml", "source-recovery"}, args...))
		err := cmd.ExecuteContext(t.Context())
		var got report
		if err == nil {
			require.NoError(t, json.Unmarshal(out.Bytes(), &got, json.MatchCaseInsensitiveNames(true)))
		}
		return got, out.String(), err
	}
	found, text, err := run("inspect")
	require.NoError(t, err)
	address, err := url.Parse(c.NATS.Servers[0])
	require.NoError(t, err)
	require.Equal(t, address.Host, found.NATS)
	require.Len(t, found.Sources, 5)
	for _, hidden := range []string{secret, c.DB.Password, "rule-eval:"} {
		require.NotContains(t, text, hidden)
	}
	_, _, err = run("apply", "--expect", found.Digest[:63]+"g", "--operator", "ops-1")
	require.Error(t, err)
	_, _, err = run("apply", "--expect", found.Digest, "--operator", "ops-1")
	require.NoError(t, err)
	done, _, err := run("apply", "--expect", found.Digest, "--operator", "ops-1")
	require.NoError(t, err)
	require.Empty(t, done.Sources)
	require.Zero(t, count(ctx, "gap_reason='STREAM_REPLACED'"))
	require.Equal(t, 5, count(ctx, "gap_reason='STREAM_RECOVERED'"))

	// 没有重新启动的副本重新核对后建立消费者并开始领取，位置从新流推进。
	require.Eventually(t, func() bool {
		_, err := bus.JetStream().Consumer(ctx, "EVENTS_0", "rule-eval")
		return err == nil
	}, time.Minute, 50*time.Millisecond)
	pub := mq.NewPublisher(bus, mq.PublisherOptions{Service: "processor"})
	tenant := idgen.New()
	_, err = pub.Publish(ctx, mq.Event{
		ID: idgen.New(), Tenant: tenant, Subject: mq.EventSubject(0, mq.EventTypeProp, tenant, idgen.New()),
		Type: mq.CETypePropertyReported, Time: time.Now(), Data: []byte{0xff},
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return count(ctx, "stream_name='EVENTS_0' AND completed=1 AND gap_reason='DEAD_LETTER'") == 1
	}, time.Minute, 100*time.Millisecond, "内容无法解码，按死信登记位置")
	stop()
}
