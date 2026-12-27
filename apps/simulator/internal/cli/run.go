package cli

import (
	"context"
	"errors"
	"runtime/debug"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/fleet"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/apps/simulator/internal/config"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/credfile"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/instrument"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/netsim"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/northbound"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/recordfile"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/sdkdevice"
	"github.com/linxin2429/Starling/pkg/app"
)

func (c *command) run(ctx context.Context, sc *scenario.Scenario, cfg *config.Config,
	catalog *provision.Catalog, store *credfile.Store,
) (int, error) {
	params, err := c.params(sc, cfg.App.InstanceID)
	if err != nil {
		return badConfig, err
	}
	if err := ctx.Err(); err != nil {
		return failed, err
	}
	previous := debug.SetMemoryLimit(cfg.MemoryLimitBytes)
	defer debug.SetMemoryLimit(previous)
	factory, err := sdkdevice.NewFactory(sc, cfg, store, c.clk, c.loops)
	if err != nil {
		return badConfig, err
	}
	runner, err := fleet.New(sc, catalog, params)
	if err != nil {
		return badConfig, err
	}
	if err := netsim.CheckFD(runner.Manifest.Devices); err != nil {
		return badConfig, err
	}
	api, err := northbound.New(cfg.Northbound, c.clk, nil)
	if err != nil {
		return badConfig, err
	}
	defer api.Close()
	files, err := recordfile.Begin(cfg.OutDir, &runner.Manifest, c.clk)
	if err != nil {
		return failed, err
	}
	defer files.Close()
	a, err := app.New(ctx, cfg.App, app.WithClock(c.clk), app.WithLogWriter(c.errOut), app.WithoutDefaultLogger())
	if err != nil {
		return failed, err
	}
	deps := fleet.Setup{
		API: api, Clock: c.clk, Factory: factory.Open,
		Connection: files.Connection, Metrics: instrument.New(a.Metrics()),
	}
	a.Add(app.ComponentFunc("scenario", func(work context.Context) error {
		if !params.Start.After(c.clk.Now()) {
			return errors.New("准备工作超过建连起点")
		}
		return runner.Execute(work, deps)
	}))
	if err := a.Run(ctx); err != nil {
		return failed, err
	}
	if ctx.Err() != nil {
		return failed, ctx.Err()
	}
	report := runner.Stats.Close()
	if err := files.Finish(&runner.Manifest, &report, runner.Stats, runner.Books); err != nil {
		return failed, err
	}
	if !report.Valid {
		return c.print(&report, invalid)
	}
	return c.print(&report, ok)
}
