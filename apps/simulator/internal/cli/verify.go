package cli

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/verify"
	"github.com/linxin2429/Starling/apps/simulator/internal/config"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/northbound"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/recordfile"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/tdengine"
)

type verifyFlags struct {
	at, degraded string
	opts         verify.Options
}

func (c *command) verification(ctx context.Context) *cobra.Command {
	command := &cobra.Command{Use: "verify", Short: "对照运行记录、平台接口与只读时序数据"}
	for _, spec := range []struct{ kind, help string }{
		{"uplink", "核对属性、事件、超长属性与报文样本"},
		{"latest", "核对属性最新值"},
		{"downlink", "核对指令状态、设备执行次数与归档"},
		{"offline", "核对离线防抖"},
		{"presence", "核对实时在线集合"},
	} {
		f := verifyFlags{opts: verify.Options{Kind: spec.kind}}
		sub := &cobra.Command{
			Use: spec.kind, Short: spec.help, Args: cobra.NoArgs,
			RunE: c.runAction(ctx, func(ctx context.Context) (int, error) { return c.verify(ctx, &f) }),
		}
		sub.Flags().StringVar(&c.dir, "run", "", "运行目录")
		if spec.kind != "presence" {
			sub.Flags().DurationVar(&f.opts.Wait, "wait", 5*time.Minute, "异步写入等待时限")
		}
		if spec.kind == "presence" || spec.kind == "offline" {
			sub.Flags().StringVar(&f.at, "at", "", "RFC 3339 检查时刻")
		}
		if spec.kind == "presence" {
			sub.Flags().BoolVar(&f.opts.Watch, "watch", false, "只记录恢复过程")
		}
		if spec.kind == "offline" {
			sub.Flags().StringVar(&f.opts.Fault, "fault", "none", "故障类型 none / processor / scheduler / valkey")
			sub.Flags().StringVar(&f.degraded, "degraded", "", "scheduler=N,quota=N,product_config=N,session_read=N")
		}
		command.AddCommand(sub)
	}
	return command
}

func (f *verifyFlags) parse() error {
	if f.opts.Wait < 0 {
		return errors.New("等待时限不能为负")
	}
	if f.at != "" {
		at, err := time.Parse(time.RFC3339Nano, f.at)
		if err != nil {
			return err
		}
		f.opts.At = at
	}
	if f.opts.Kind != "offline" {
		return nil
	}
	if !slices.Contains([]string{"none", "processor", "scheduler", "valkey"}, f.opts.Fault) {
		return verify.ErrConfiguration
	}
	fields := []string{"scheduler", "quota", "product_config", "session_read"}
	f.opts.Degraded = map[string]int64{}
	for pair := range strings.SplitSeq(f.degraded, ",") {
		key, raw, _ := strings.Cut(pair, "=")
		n, err := strconv.ParseUint(raw, 10, 63)
		_, duplicate := f.opts.Degraded[key]
		if err != nil || duplicate || !slices.Contains(fields, key) {
			return errors.New("降级参数非法")
		}
		f.opts.Degraded[key] = int64(n)
	}
	if len(f.opts.Degraded) != len(fields) {
		return errors.New("降级参数缺失")
	}
	return nil
}

func (c *command) verify(ctx context.Context, f *verifyFlags) (int, error) {
	if err := f.parse(); err != nil {
		return badConfig, err
	}
	cfg, err := config.Load(c.configPath)
	if err != nil {
		return badConfig, err
	}
	kind := f.opts.Kind
	records, err := recordfile.Open(c.dir, kind == "offline" || kind == "presence")
	if err != nil {
		return badConfig, err
	}
	defer records.Close()
	db := map[string]string{}
	for _, account := range cfg.Northbound.Accounts {
		db[account.TenantID] = account.StorageDB
	}
	engine, err := verify.New(records.Runs, db, c.clk)
	if err != nil {
		return badConfig, err
	}
	engine.Records = records
	if engine.HasInvalidShard() {
		return c.check(ctx, engine, records, f.opts)
	}
	api, err := northbound.New(cfg.Northbound, c.clk, nil)
	if err != nil {
		return badConfig, err
	}
	defer api.Close()
	engine.API = api
	if kind != "presence" && kind != "latest" {
		if err := cfg.CheckReader(); err != nil {
			return badConfig, err
		}
		td, err := tdengine.Open(ctx, cfg.TDengine, c.clk)
		if err != nil {
			return failed, err
		}
		defer td.Close()
		engine.TD = td
	}
	if f.opts.Watch {
		f.opts.Progress = func(r *verify.Result) error { return records.SaveVerification("presence-watch", r) }
	}
	return c.check(ctx, engine, records, f.opts)
}

func (c *command) check(ctx context.Context, engine *verify.Engine, records *recordfile.Reader,
	opts verify.Options,
) (int, error) {
	result, err := engine.Check(ctx, opts)
	if errors.Is(err, verify.ErrConfiguration) || errors.Is(err, verify.ErrDatabaseMissing) {
		return badConfig, err
	}
	if err != nil {
		return failed, err
	}
	if err := records.SaveVerification(result.Kind, result); err != nil {
		return failed, err
	}
	return c.print(result, result.ExitCode)
}
