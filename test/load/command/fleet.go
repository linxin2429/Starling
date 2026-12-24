package main

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.yaml.in/yaml/v3"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/apps/simulator/assets"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/protocol/tsl"
	device "github.com/linxin2429/Starling/sdk/device-go"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

type credential struct {
	ProductID  string `json:"product_id"`
	DeviceID   string `json:"device_id"`
	DeviceName string `json:"device_name"`
	Auth       string `json:"auth"`
	Secret     string `json:"device_secret"`
}

func (credential) String() string   { return "[REDACTED]" }
func (credential) GoString() string { return "[REDACTED]" }

type devices struct {
	clock       clock.Clock
	assignments []assignment
	clients     []*device.Client
	products    []string
	tenants     []string
	seen        sync.Map
	executed    atomic.Int64
	repeated    atomic.Int64
}

func (d *devices) clearSecrets() {
	for i := range d.assignments {
		clear(d.assignments[i].Secret)
	}
}

func openCredential(path, config string) (*os.File, error) {
	if filepath.Dir(config) != filepath.Dir(path) {
		return nil, errors.New("凭据文件不在当前场景目录")
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("凭据文件缺失或权限不安全")
	}
	file, err := os.Open(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	if actual, err := file.Stat(); err != nil || !os.SameFile(info, actual) {
		return nil, errors.Join(errors.New("凭据文件在读取时发生变更"), file.Close())
	}
	return file, nil
}

func appSecret(f pipeline.Fixture, alias string) ([]byte, error) {
	prefix := "IOT_SIMULATOR_NORTHBOUND__ACCOUNTS__" + strings.ToUpper(alias) + "__SECRET_KEY_FILE="
	for _, v := range f.Env {
		path, ok := strings.CutPrefix(v, prefix)
		if ok {
			file, err := openCredential(path, f.ConfigPath)
			if err != nil {
				return nil, err
			}
			secret, err := io.ReadAll(file)
			return secret, errors.Join(err, file.Close())
		}
	}
	return nil, errors.New("未找到租户密钥文件")
}

func readYAML(path string, target any) error {
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return err
	}
	if yaml.Unmarshal(raw, target) != nil {
		return errors.New("SIM-6 生成的配置无效")
	}
	return nil
}

func prepare(f pipeline.Fixture, clk clock.Clock) (*devices, error) {
	var targets struct{ Targets []string }
	var cfg struct {
		Northbound struct {
			Accounts map[string]struct {
				AccessKey string `yaml:"access_key"`
			}
		}
	}
	if err := readYAML(f.ConfigPath, &cfg); err != nil {
		return nil, err
	}
	if err := readYAML(f.ScenarioPath, &targets); err != nil {
		return nil, err
	}
	if len(f.Products) != clients || len(f.Tenants) != clients || len(targets.Targets) != 4 {
		return nil, errors.New("指令专项需要 8 个租户和 4 个接入节点")
	}
	set := &devices{clock: clk}
	byProduct := map[string]int{}
	for i, p := range f.Products {
		if err := set.assign(f, p, cfg.Northbound.Accounts[p.Tenant].AccessKey); err != nil {
			set.clearSecrets()
			return nil, err
		}
		byProduct[p.ID] = i
	}
	if err := set.load(f, byProduct, targets.Targets); err != nil {
		set.clearSecrets()
		return nil, err
	}
	return set, nil
}

func (d *devices) assign(f pipeline.Fixture, p pipeline.Product, key string) error {
	if !canonicalID(p.ID) || !canonicalID(p.TenantID) {
		return errors.New("租户或产品 ID 无效")
	}
	if f.Tenants[p.Tenant] != p.TenantID || slices.Contains(d.tenants, p.TenantID) ||
		slices.Contains(d.products, p.ID) || p.Alias != "json4" {
		return errors.New("产品与压测租户不匹配")
	}
	secret, err := appSecret(f, p.Tenant)
	if err != nil {
		return err
	}
	if key == "" || len(secret) == 0 {
		clear(secret)
		return errors.New("租户应用凭据缺失")
	}
	d.assignments = append(d.assignments, assignment{Index: len(d.assignments), AccessKey: key, Secret: secret})
	d.tenants = append(d.tenants, p.TenantID)
	d.products = append(d.products, p.ID)
	return nil
}

func commandModel() (*tsl.Validator, error) {
	model, err := assets.Model("json4")
	if err != nil {
		return nil, err
	}
	schema, err := tsl.Parse(model)
	if err != nil {
		return nil, err
	}
	return tsl.Compile(schema)
}

func (d *devices) load(f pipeline.Fixture, byProduct map[string]int, targets []string) error {
	validator, err := commandModel()
	if err != nil {
		return err
	}
	file, err := openCredential(f.CredentialsPath, f.ConfigPath)
	if err != nil {
		return err
	}
	defer file.Close()
	reader := bufio.NewScanner(file)
	ids := make(map[string]bool)
	for reader.Scan() {
		var rec credential
		if err := json.Unmarshal(reader.Bytes(), &rec); err != nil {
			return errors.New("设备凭据格式错误")
		}
		i, ok := byProduct[rec.ProductID]
		if !ok || !canonicalID(rec.DeviceID) || rec.Auth != "secret" || rec.Secret == "" || ids[rec.DeviceID] {
			return errors.New("设备不匹配、凭据缺失或重复")
		}
		ids[rec.DeviceID] = true
		a := &d.assignments[i]
		a.Devices = append(a.Devices, rec.DeviceID)
		cfg := device.Config{
			ProductKey: f.Products[i].ProductKey, DeviceName: rec.DeviceName,
			Credential: device.DeviceSecret(rec.Secret), ThingModel: validator, ServiceConcurrency: 8,
			Endpoints: []string{targets[len(d.clients)%len(targets)]},
		}
		client, err := d.newClient(cfg)
		if err != nil {
			return err
		}
		d.clients = append(d.clients, client)
	}
	if err := reader.Err(); err != nil {
		return err
	}
	for _, a := range d.assignments {
		if len(a.Devices) != perClient {
			return errors.New("每个租户需要 64 台设备")
		}
	}
	return nil
}

func (d *devices) newClient(cfg device.Config) (*device.Client, error) {
	u, err := url.Parse(cfg.Endpoints[0])
	if err != nil || u.Hostname() != "127.0.0.1" || u.Scheme != "tcp" {
		return nil, errors.New("MQTT 仅允许本机回环地址")
	}
	policy, err := egress.NewPolicy(egress.PolicyConfig{AllowCIDRs: []string{"127.0.0.1"}})
	if err != nil {
		return nil, err
	}
	dialer := egress.NewDialer(policy, egress.WithClock(d.clock))
	connect := func(ctx context.Context, network, target string) (net.Conn, error) {
		if target != u.Host {
			return nil, errors.New("非预期的 MQTT 目标")
		}
		return dialer.DialContext(ctx, network, target)
	}
	client, err := device.New(cfg, device.WithDialer(connect), device.WithWallClock(d.clock.Now),
		device.WithLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		return nil, err
	}
	if err := client.HandlePropertySet(func(_ context.Context, r device.PropertySet) error {
		d.record(r.ID)
		return nil
	}); err != nil {
		return nil, err
	}
	for _, service := range []string{"echo", "slow", "count"} {
		if err := client.HandleService(service, d.invoke, device.WithHandlerTimeout(time.Minute)); err != nil {
			return nil, err
		}
	}
	return client, nil
}

func (d *devices) record(id string) {
	if _, loaded := d.seen.LoadOrStore(id, struct{}{}); loaded {
		d.repeated.Add(1)
	}
	d.executed.Add(1)
}

func (d *devices) invoke(ctx context.Context, r device.ServiceCall) (any, error) {
	d.record(r.ID)
	if r.Service == "count" {
		// 等待超过网关预算再应答，验证超时来自 command 且迟到应答不会改变终态。
		if err := waitUntil(ctx, d.clock, d.clock.Now().Add(35*time.Second)); err != nil {
			return nil, err
		}
		return map[string]int{"n": 1}, nil
	}
	return r.Params, nil
}

// online 把设备运行周期包在观察周期外侧。结束或任一设备异常时等待全部连接退出。
func (d *devices) online(ctx context.Context, run func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		defer cancel()
		for _, client := range d.clients {
			if err := waitUntil(ctx, d.clock, d.clock.Now().Add(20*time.Millisecond)); err != nil {
				return err
			}
			group.Go(func() error {
				err := client.Run(ctx)
				if errors.Is(err, context.Canceled) {
					return nil
				}
				if err == nil {
					return errors.New("设备意外退出")
				}
				return fmt.Errorf("设备运行失败: %w", err)
			})
		}
		ready, stop := context.WithTimeout(ctx, time.Minute)
		defer stop()
		for _, client := range d.clients {
			if err := client.WaitOnline(ready); err != nil {
				return fmt.Errorf("等待设备订阅: %w", err)
			}
		}
		return run(ctx)
	})
	return group.Wait()
}
