// Package cli 定义模拟器的命令、参数校验和退出码。
package cli

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"math"
	"time"

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/fleet"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/apps/simulator/internal/config"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/credfile"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/northbound"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/recordfile"
	"github.com/linxin2429/Starling/pkg/buildinfo"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/log"
)

const (
	ok        = 0
	failed    = 1
	badConfig = 2
	invalid   = 4
)

type command struct {
	configPath, scenarioPath, tag string
	runID, shard, startAt, dir    string
	loops, exit                   int
	clk                           clock.Clock
	out, errOut                   io.Writer
}

type action func(context.Context) (int, error)

// Execute 运行一次命令。stdout 只包含机器可读的结果；日志与诊断单独写入 stderr。
func Execute(ctx context.Context, args []string, out, errOut io.Writer) int {
	c := &command{clk: clock.Real(), out: out, errOut: errOut, exit: badConfig}
	root := c.root(ctx)
	root.SetArgs(args)
	root.SetOut(out)
	root.SetErr(errOut)
	if err := root.ExecuteContext(ctx); err != nil {
		logger, _, e := log.New(log.Config{Level: "info"}, errOut, slog.String(log.KeyService, "simulator"))
		if e == nil {
			logger.ErrorContext(ctx, "命令执行失败", log.Err(err))
		}
		if c.exit == ok {
			return failed
		}
		return c.exit
	}
	if c.exit == badConfig {
		return ok
	}
	return c.exit
}

func (c *command) runAction(ctx context.Context, action action) func(*cobra.Command, []string) error {
	return func(_ *cobra.Command, _ []string) error {
		var err error
		c.exit, err = action(ctx)
		return err
	}
}

func (c *command) root(ctx context.Context) *cobra.Command {
	root := &cobra.Command{Use: "simulator", Short: "生成并核对非生产环境设备负载", SilenceUsage: true, SilenceErrors: true}
	root.SetContext(ctx)
	root.CompletionOptions.DisableDefaultCmd = true
	root.PersistentFlags().StringVar(&c.configPath, "config", config.DefaultPath, "模拟器配置文件")
	for _, spec := range []struct{ name, help string }{
		{"provision", "建立产品、脚本与设备并保存凭据"}, {"validate", "检查场景、账号及设备凭据"}, {"run", "按分片执行场景"},
	} {
		sub := &cobra.Command{
			Use: spec.name, Short: spec.help, Args: cobra.NoArgs,
			RunE: c.runAction(ctx, func(ctx context.Context) (int, error) {
				return c.scenario(ctx, spec.name)
			}),
		}
		sub.Flags().StringVar(&c.scenarioPath, "scenario", "", "场景 YAML 文件")
		switch spec.name {
		case "provision":
			sub.Flags().StringVar(&c.tag, "tag", "", "压测批次标签")
		case "run":
			sub.Flags().StringVar(&c.shard, "shard", "0/1", "分片 i/n")
			sub.Flags().StringVar(&c.startAt, "start-at", "", "RFC 3339 建连起点")
			sub.Flags().StringVar(&c.runID, "run-id", "", "运行标识，多分片时必填")
			sub.Flags().IntVar(&c.loops, "script-loops-per-ms", 0, "每毫秒的脚本循环次数")
		}
		root.AddCommand(sub)
	}
	report := &cobra.Command{Use: "report", Short: "合并全部分片报告", Args: cobra.NoArgs, RunE: c.runAction(ctx, c.report)}
	report.Flags().StringVar(&c.dir, "run", "", "运行目录")
	root.AddCommand(report, c.verification(ctx))
	root.AddCommand(&cobra.Command{
		Use: "version", Short: "输出版本", Args: cobra.NoArgs,
		RunE: c.runAction(ctx, func(context.Context) (int, error) { return c.print(buildinfo.Get(), ok) }),
	})
	return root
}

func (c *command) print(v any, exit int) (int, error) {
	if err := json.MarshalWrite(c.out, v, json.Deterministic(true)); err != nil {
		return failed, err
	}
	if _, err := io.WriteString(c.out, "\n"); err != nil {
		return failed, err
	}
	return exit, nil
}

func (c *command) scenario(ctx context.Context, task string) (int, error) {
	sc, err := scenario.Read(c.scenarioPath)
	if err != nil {
		return badConfig, err
	}
	cfg, err := config.Load(c.configPath)
	if err != nil {
		return badConfig, err
	}
	routes, err := cfg.Routes()
	if err != nil {
		return badConfig, err
	}
	if err := sc.CheckAccess(routes, cfg.MQTT.AllowInsecureTransport); err != nil {
		return badConfig, err
	}
	tenants := map[string]string{}
	for alias, a := range cfg.Northbound.Accounts {
		tenants[alias] = a.TenantID
	}
	if task == "provision" && !validTag(c.tag) {
		return badConfig, errors.New("压测标签非法")
	}
	store, err := credfile.Open(cfg.CredentialsPath, task == "provision")
	if err != nil {
		return badConfig, err
	}
	defer store.Close()
	catalog, err := store.Load()
	if err != nil {
		return badConfig, err
	}
	if task == "provision" {
		code, e := c.provision(ctx, sc, cfg.Northbound, catalog, tenants, store)
		if e != nil {
			return code, e
		}
	}
	if err := catalog.Check(sc, tenants); err != nil {
		return badConfig, err
	}
	if err := validateCertificates(sc, catalog, store, c.clk.Now()); err != nil {
		return badConfig, err
	}
	if task == "run" {
		return c.run(ctx, sc, &cfg, catalog, store)
	}
	return c.print(map[string]any{"scenario": sc.Name, "devices": sc.Count(), "tag": catalog.Meta.Tag}, ok)
}

func validateCertificates(sc *scenario.Scenario, catalog *provision.Catalog,
	store *credfile.Store, now time.Time,
) error {
	for _, d := range sc.Demands() {
		if d.Auth != "x509" {
			continue
		}
		p := catalog.Find(d.Key)
		devices := catalog.Devices[p.ProductID]
		for i := range d.Count {
			if err := store.CheckCertificate(&devices[i], p.ProductKey, now); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *command) params(sc *scenario.Scenario, host string) (fleet.Params, error) {
	shard, err := scenario.ParseShard(c.shard)
	if err != nil {
		return fleet.Params{}, err
	}
	var start time.Time
	if c.startAt != "" {
		start, err = time.Parse(time.RFC3339Nano, c.startAt)
		if err != nil {
			return fleet.Params{}, err
		}
	}
	now := c.clk.Now()
	if err := shard.Check(now, start, c.runID); err != nil {
		return fleet.Params{}, err
	}
	if start.IsZero() {
		start = now.Add(10 * time.Second)
	}
	if c.loops < 0 || c.loops > math.MaxUint32/45 || sc.NeedsCalibration() && c.loops == 0 {
		return fleet.Params{}, errors.New("busy 场景需要可表示的正数 script-loops-per-ms")
	}
	id := c.runID
	if id == "" {
		id = idgen.NewString()
	}
	return fleet.Params{
		ID: id, Shard: shard, Start: start.Truncate(time.Millisecond), Version: buildinfo.Get().Version,
		Host: host,
	}, nil
}

func (c *command) report(context.Context) (int, error) {
	r, err := recordfile.Open(c.dir, false)
	if err != nil {
		return badConfig, err
	}
	defer r.Close()
	report, err := r.Report()
	if err != nil {
		return failed, err
	}
	if !report.Valid {
		return c.print(&report, invalid)
	}
	return c.print(&report, ok)
}

func (c *command) provision(ctx context.Context, sc *scenario.Scenario, cfg config.Northbound,
	catalog *provision.Catalog, tenants map[string]string, store *credfile.Store,
) (int, error) {
	if catalog.Meta.Tag != "" && catalog.Meta.Tag != c.tag {
		return badConfig, errors.New("已有凭据与标签不匹配")
	}
	client, e := northbound.New(cfg, c.clk, store)
	if e != nil {
		return badConfig, e
	}
	defer client.Close()
	if err := catalog.Prepare(ctx, c.tag, sc, tenants, client, store); err != nil {
		return failed, err
	}
	return ok, nil
}
func validTag(tag string) bool { return scenario.ValidName(tag) && len(tag) <= 32 }
