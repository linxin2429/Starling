package main

import (
	"bufio"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// fixture 为独立对端生成一次性测试数据，避免访问真实的 apigw、PKI 或凭据文件。
func fixture(o options) error {
	if o.devices < 1 || o.connect < 1 || o.rate < 1 || o.duration <= 0 || o.hold < 0 ||
		o.margin < 0 || o.reconnect < 0 || (o.hold == 0 && o.reconnect > 0) {
		return errors.New("容量参数非法")
	}
	dir, err := filepath.Abs(o.dir)
	if err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	tenant := idgen.NewString()
	group, actions, counts := groups(o)
	if err := credentials(root, tenant, counts); err != nil {
		return err
	}
	scenario := map[string]any{
		"version": 1, "seed": 20261222, "name": "capacity", "targets": []string{"tcp://" + o.mqtt},
		"tenants": []string{"local"}, "groups": group, "actions": actions,
		"connect": map[string]any{"rate": o.connect, "margin": o.margin.String()},
		"load": map[string]any{
			"rate": o.rate,
			"mix":  map[string]int{"property": 90, "event": 5, "batch": 2, "reply": 3},
		},
		"phases": []map[string]any{
			{"name": "steady", "duration": o.duration.String(), "measure": true},
			{"name": "drain", "duration": min(15*time.Second, o.duration/2).String(), "load_ratio": 0},
		},
	}
	account := map[string]string{
		"tenant_id": tenant, "access_key": "capacity", "secret_key": crypto.RandomBase62(36),
		"storage_db": "iot_d90",
	}
	config := map[string]any{
		"app":              map[string]any{"env": "test", "admin": map[string]string{"addr": ""}},
		"credentials_path": filepath.Join(dir, "devices.jsonl"), "out_dir": dir,
		"northbound": map[string]any{"url": "http://" + o.http, "accounts": map[string]any{"local": account}},
	}
	return errors.Join(writeYAML(root, "scenario.yaml", scenario), writeYAML(root, "config.yaml", config))
}

func writeYAML(root *os.Root, path string, v any) error {
	body, err := yaml.Marshal(v)
	if err != nil {
		return err
	}
	return root.WriteFile(path, body, 0o600)
}

func groups(o options) (spec, actions []map[string]any, counts map[string]int) {
	counts = map[string]int{}
	used := 0
	for i, profile := range []string{"json4", "json8", "json16", "json32", "json32", "raw4"} {
		end := o.devices * []int{25, 50, 75, 80, 90, 100}[i] / 100
		n := end - used
		used = end
		if n == 0 {
			continue
		}
		counts[profile] += n
		name := fmt.Sprintf("group-%d", i)
		g := map[string]any{"name": name, "profile": profile, "count": n}
		if i == 4 {
			g["mqtt"] = "3.1.1"
		}
		spec = append(spec, g)
		if o.hold > 0 {
			var hold any = o.hold.String()
			if o.reconnect > 0 {
				hold = map[string]string{"min": o.hold.String(), "max": (o.hold + o.reconnect).String()}
			}
			actions = append(actions, map[string]any{
				"type": "disconnect", "at": "steady+" + (o.duration / 3).String(),
				"select": map[string]any{"group": name, "ratio": 0.3}, "mode": "reset", "hold": hold,
			})
		}
	}
	return spec, actions, counts
}

func credentials(root *os.Root, tenant string, counts map[string]int) error {
	f, err := root.OpenFile("devices.jsonl", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	buf := bufio.NewWriterSize(f, 128<<10)
	var products []map[string]any
	for _, profile := range []string{"json4", "json8", "json16", "json32", "raw4"} {
		if counts[profile] == 0 {
			continue
		}
		product := idgen.NewString()
		version := 0
		if profile == "raw4" {
			version = 1
		}
		products = append(products, map[string]any{
			"tenant": "local", "tenant_id": tenant, "product": profile, "profile": profile, "auth": "secret",
			"product_id": product, "product_key": crypto.RandomBase62(16),
			"script_version": version, "offline_debounce_ms": 5000,
		})
		for range counts[profile] {
			id := idgen.NewString()
			row := map[string]string{
				"product_id": product, "device_id": id, "device_name": id, "auth": "secret",
				"device_secret": crypto.RandomBase62(32),
			}
			if err := json.MarshalWrite(buf, row); err != nil {
				return errors.Join(err, f.Close())
			}
			if err := buf.WriteByte('\n'); err != nil {
				return errors.Join(err, f.Close())
			}
		}
	}
	if err := errors.Join(buf.Flush(), f.Sync(), f.Close()); err != nil {
		return err
	}
	b, err := json.Marshal(map[string]any{"tag": "local", "complete": true, "products": products})
	if err != nil {
		return err
	}
	return root.WriteFile("devices.jsonl.meta.json", b, 0o600)
}
