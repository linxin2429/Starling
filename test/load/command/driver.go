package main

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

type batch map[string][]outcome

// 每个容器只接收本应用的请求计划。沿用网关单 IP 和 SIM-6 单应用 200/s 配额，峰值每客户端为 125/s。
func launch(ctx context.Context, project string, work assignment) (batch, error) {
	self, err := os.Executable()
	if err != nil || strings.ContainsAny(self, ",:") {
		return nil, errors.New("客户端可执行文件路径无效")
	}
	data, err := json.Marshal(work)
	if err != nil {
		return nil, errors.New("编码请求计划失败")
	}
	defer clear(data)
	//nolint:gosec // G204 项目名经 pipeline.Prepare 校验，绑定当前可执行文件，无 shell 解释。
	cmd := exec.CommandContext(ctx, "docker", "run", "--rm", "--init", "--interactive", "--read-only", "--pull=never",
		"--network", project+"_default", "--cap-drop", "ALL", "--security-opt", "no-new-privileges:true",
		"--mount", "type=bind,src="+self+",dst=/sender,readonly",
		"--env", "GOMAXPROCS=1", "--env", "IOT_TEST_SUITE=load", "--entrypoint", "/sender",
		"starling/command:"+project, "client")
	cmd.Stdin = bytes.NewReader(data)
	cmd.Stderr = os.Stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 15 * time.Second
	output, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("应用客户端 %d 退出: %w", work.Index, err)
	}
	var result batch
	if json.Unmarshal(output, &result) != nil {
		return nil, errors.New("客户端未返回有效报告")
	}
	return result, nil
}

type report struct {
	Quick      bool           `json:"quick"`
	Acceptance bool           `json:"acceptance"`
	Failure    string         `json:"failure,omitempty"`
	Start      time.Time      `json:"start"`
	Phases     []measurements `json:"phases"`
	PG         []throughput   `json:"postgres"`
	Terminal   records        `json:"terminal"`
	Executed   int64          `json:"executed"`
	Repeated   int64          `json:"repeated"`
	Reconnect  storm          `json:"reconnect"`
	Queues     queues         `json:"queues"`
	Audit      auditVolume    `json:"audit"`
}

type experiment struct {
	root, project string
	clk           clock.Clock
	pg            postgres
	bus           jetstream.JetStream
	fleet         *devices
	reset         pipeline.Fixture
	stages        []stage
	result        report
	samples       []sample
	batches       [clients]batch
}

func (e *experiment) drive(ctx context.Context) error {
	start := e.clk.Now().Add(15 * time.Second).Truncate(time.Millisecond)
	e.result.Start = start
	e.stages = schedule(start, e.result.Quick)
	end := e.stages[len(e.stages)-1].end().Add(30 * time.Second)
	group, ctx := errgroup.WithContext(ctx)
	for i, work := range e.fleet.assignments {
		work.Quick = e.result.Quick
		work.StartMS = start.UnixMilli()
		group.Go(func() error {
			var err error
			e.batches[i], err = launch(ctx, e.project, work)
			return err
		})
	}
	group.Go(func() error {
		var err error
		e.result.PG, err = e.pg.rates(ctx, e.clk, e.stages)
		return err
	})
	group.Go(func() error {
		var err error
		e.samples, err = track(ctx, e.bus, e.clk, end)
		return err
	})
	if !e.result.Quick {
		group.Go(func() error {
			var err error
			e.result.Reconnect, err = reconnectStorm(ctx, e.clk, e.stages[1].Start, e.root, e.reset)
			return err
		})
	}
	return group.Wait()
}

func (e *experiment) evaluate() error {
	var problems []error
	expected, timeouts := 0, 0
	for _, s := range e.stages {
		results := make([]outcome, 0, s.count())
		for _, b := range e.batches {
			results = append(results, b[s.Name]...)
		}
		m, err := summarize(s, results)
		e.result.Phases = append(e.result.Phases, m)
		problems = append(problems, err)
		expected += s.count()
		if s.Name == "timeout" {
			timeouts = s.count()
		}
	}
	r := &e.result
	r.Executed, r.Repeated = e.fleet.executed.Load(), e.fleet.repeated.Load()
	if !r.Quick {
		problems = append(problems, r.Reconnect.verify(e.samples, e.stages[1], 100000))
	}
	if r.Executed != int64(expected) || r.Repeated != 0 {
		problems = append(problems, errors.New("设备执行数不符或重复执行"))
	}
	want := records{Total: expected, Successful: expected - timeouts, Timeout: timeouts, Audited: expected}
	if r.Terminal != want {
		problems = append(problems, fmt.Errorf("指令终态与审计不符，期望 %+v，实际 %+v", want, r.Terminal))
	}
	return errors.Join(problems...)
}

func (e *experiment) observe(ctx context.Context) error {
	before, err := e.pg.size(ctx)
	if err != nil {
		return err
	}
	if err := e.drive(ctx); err != nil {
		return err
	}
	return e.measure(ctx, before)
}

// 各证据独立汇总。比如抓取审计指标失败时，报告仍需保留下发分位数和设备执行计数。
func (e *experiment) measure(ctx context.Context, before size) error {
	r := &e.result
	after, sizeErr := e.pg.size(ctx)
	if sizeErr == nil {
		if r.Quick {
			// 短测数据不足以推算年容量。
			r.Audit = auditVolume{Records: after.rows - before.rows, Bytes: after.bytes - before.bytes}
		} else {
			r.Audit, sizeErr = after.growth(before)
		}
	}
	var terminalErr, queueErr error
	r.Terminal, terminalErr = e.pg.totals(ctx, e.fleet, r.Start)
	dlq, metricErr := dlqIncrease(ctx, e.clk, r.Start)
	end := e.stages[len(e.stages)-1].end().Add(30 * time.Second)
	r.Queues, queueErr = auditQueues(e.samples, end, dlq)
	result := errors.Join(sizeErr, terminalErr, metricErr, queueErr, e.evaluate())
	r.Acceptance = result == nil && !r.Quick
	return result
}

func save(dir, name string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, name), data, 0o600)
}

func run(ctx context.Context, clk clock.Clock, quick bool) (err error) {
	e := experiment{clk: clk, root: os.Getenv("IOT_LOAD_ROOT"), project: os.Getenv("IOT_LOAD_PROJECT")}
	if !quick {
		e.reset, err = pipeline.Prepare(ctx, reconnect)
		if err != nil {
			return err
		}
	}
	f, err := pipeline.Prepare(ctx, scenario)
	if err != nil {
		return err
	}
	e.fleet, err = prepare(f, clk)
	if err != nil {
		return err
	}
	defer e.fleet.clearSecrets()
	nc, js, err := openBus()
	if err != nil {
		return err
	}
	defer nc.Close()
	e.bus = js
	e.pg, err = openPG(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, e.pg.close(context.WithoutCancel(ctx))) }()
	e.result.Quick = quick
	dir := filepath.Join(e.root, "tmp", "load", scenario+"-"+idgen.Compact(idgen.New()))
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	_, err = os.Stderr.WriteString("指令专项报告目录 " + dir + "\n")
	if err != nil {
		return err
	}
	err = e.fleet.online(ctx, e.observe)
	if err != nil {
		e.result.Failure = err.Error()
		e.result.Acceptance = false
	}
	return errors.Join(err, save(dir, "report.json", e.result), save(dir, "queues.json", e.samples))
}
