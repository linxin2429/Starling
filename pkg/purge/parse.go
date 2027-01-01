package purge

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/db"
)

// ParseManifest 严格检查清单，展开主键和租户列的约定值。
func ParseManifest(data []byte) (Manifest, error) {
	var m Manifest
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&m); err != nil {
		return Manifest{}, fmt.Errorf("purge: 读取清单: %w", err)
	}
	if err := dec.Decode(new(yaml.Node)); !errors.Is(err, io.EOF) {
		return Manifest{}, errors.New("purge: 清单只允许一个文档")
	}
	if err := m.validate(); err != nil {
		return Manifest{}, fmt.Errorf("purge: 清单 %s: %w", m.Service, err)
	}
	return m, nil
}

func (m *Manifest) validate() error {
	if err := db.ValidateIdentifier(m.Service); err != nil {
		return err
	}
	if len(m.Tables) == 0 {
		return errors.New("缺少表清单")
	}
	seen := make(map[string]bool, len(m.Tables))
	for i := range m.Tables {
		t := &m.Tables[i]
		if seen[t.Name] {
			return fmt.Errorf("重复表 %q", t.Name)
		}
		seen[t.Name] = true
		if err := t.validate(); err != nil {
			return fmt.Errorf("表 %s: %w", t.Name, err)
		}
	}
	return m.validateStorage()
}

func (m *Manifest) validateStorage() error {
	seen := make(map[string]bool)
	for i, obj := range m.Objects {
		if obj.Bucket == "" || obj.Module != m.Service || seen[obj.Bucket] {
			return fmt.Errorf("对象前缀非法或重复 %q/%q", obj.Bucket, obj.Module)
		}
		seen[obj.Bucket] = true
		if obj.Tenant.Action == "" {
			m.Objects[i].Tenant.Action = ActionDelete
		}
	}
	for _, key := range m.Valkey {
		if !strings.HasPrefix(key.Pattern, "iot:") || key.Tenant.Action == "" || seen[key.Pattern] {
			return fmt.Errorf("键模式非法、缺处置或重复 %q", key.Pattern)
		}
		seen[key.Pattern] = true
	}
	return m.validateStables()
}

func (m *Manifest) validateStables() error {
	seen := make(map[string]bool)
	for i := range m.TDEngine {
		s := &m.TDEngine[i]
		if m.Service != "data" || s.Name == "" || s.Prefix == "" || len(s.Databases) == 0 ||
			s.Tenant.Action == "" || seen[s.Name] || seen[s.Prefix] {
			return fmt.Errorf("超级表非法、缺处置或重复 %q", s.Name)
		}
		for _, name := range s.Databases {
			if err := db.ValidateIdentifier(name); err != nil {
				return err
			}
		}
		seen[s.Name], seen[s.Prefix] = true, true
	}
	return nil
}

func (t *Table) validate() error {
	if t.Tenant.Action == "" {
		return errors.New("缺少租户处置")
	}
	if len(t.Key) == 0 {
		t.Key = []string{"id"}
	}
	if len(t.Key) > 2 || (len(t.Key) == 2 && t.Key[0] == t.Key[1]) {
		return errors.New("主键列非法")
	}
	if t.TenantColumn == "" && t.Tenant.Action != ActionNone {
		t.TenantColumn = "tenant_id"
	}
	return t.validateScope()
}

func (t *Table) validateScope() error {
	custom := t.Tenant.Action == ActionCustom || t.Device.Action == ActionCustom || t.Product.Action == ActionCustom
	if t.PurgeDelete && !custom {
		return errors.New("purge_delete 仅适用于自定义处置")
	}
	if t.Tenant.Action == ActionNone && t.Deletable() {
		return errors.New("不含租户数据的表不能授权删除")
	}
	if (t.Device.Action == ActionDelete && t.DeviceColumn == "") ||
		(t.Product.Action == ActionDelete && t.ProductColumn == "") {
		return errors.New("通用删除缺少设备或产品列")
	}
	return t.validateColumns()
}

func (t *Table) validateColumns() error {
	cols := append([]string{t.Name}, t.Key...)
	for _, col := range []string{t.TenantColumn, t.ProductColumn, t.DeviceColumn} {
		if col != "" {
			cols = append(cols, col)
		}
	}
	for _, name := range cols {
		if err := db.ValidateIdentifier(name); err != nil {
			return err
		}
	}
	return nil
}

// Deletable 表示清理角色需要对本表执行 DELETE。
func (t Table) Deletable() bool {
	return t.PurgeDelete || t.Tenant.Action == ActionDelete ||
		t.Device.Action == ActionDelete || t.Product.Action == ActionDelete
}

// UnmarshalYAML 接受处置短名或带保留期和理由的对象。
func (d *Disposition) UnmarshalYAML(n *yaml.Node) error {
	switch n.Kind {
	case yaml.ScalarNode:
		d.Action = n.Value
	case yaml.MappingNode:
		for i := 0; i < len(n.Content); i += 2 {
			switch n.Content[i].Value {
			case "action", "retention", "reason":
			default:
				return fmt.Errorf("未知处置字段 %q", n.Content[i].Value)
			}
		}
		type plain Disposition
		if err := n.Decode((*plain)(d)); err != nil {
			return err
		}
	default:
		return errors.New("处置应为短名或对象")
	}
	return d.validate()
}

func (d Disposition) validate() error {
	switch d.Action {
	case ActionDelete, ActionAnonymize, ActionCustom:
	case ActionNone, ActionExpires, ActionRetained:
		if strings.TrimSpace(d.Reason) == "" {
			return fmt.Errorf("%s 缺少处置理由", d.Action)
		}
	default:
		return fmt.Errorf("未知处置 %q", d.Action)
	}
	if d.Action == ActionRetained && d.Retention == "forever" {
		return nil
	}
	if d.Action == ActionExpires || d.Retention != "" {
		if v, err := time.ParseDuration(d.Retention); err != nil || v <= 0 {
			return fmt.Errorf("保留期非法 %q", d.Retention)
		}
	}
	return nil
}
