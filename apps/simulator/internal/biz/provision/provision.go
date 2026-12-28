// Package provision 管理压测产品、设备与一次性凭据的建立和断点续建。
package provision

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/identity"
)

// Product 标识一个租户中的压测产品。
type Product struct {
	scenario.Key
	TenantID        string `json:"tenant_id"`
	ProductID       string `json:"product_id"`
	ProductKey      string `json:"product_key"`
	Profile         string `json:"profile"`
	ScriptVersion   int64  `json:"script_version"`
	DebounceMS      int64  `json:"offline_debounce_ms"`
	LateThresholdMS int64  `json:"late_threshold_ms,omitempty"`
}

// Credential 是设备登录凭据，只能写入受保护的凭据文件。
type Credential struct {
	ProductID  string `json:"product_id"`
	DeviceID   string `json:"device_id"`
	DeviceName string `json:"device_name"`
	Auth       string `json:"auth"`
	Secret     string `json:"device_secret,omitempty"`
	CertPath   string `json:"cert_path,omitempty"`
	KeyPath    string `json:"key_path,omitempty"`
}

// String 确保日志不会携带设备口令。
func (c Credential) String() string { return c.DeviceID + " / ******" }

// GoString 在调试输出中隐藏口令。
func (c Credential) GoString() string { return c.String() }

// Metadata 是伴随凭据文件原子更新的产品清单。
type Metadata struct {
	Tag      string    `json:"tag"`
	Complete bool      `json:"complete"`
	Products []Product `json:"products"`
}

// Catalog 按产品保存有序的设备凭据。
type Catalog struct {
	Meta    Metadata
	Devices map[string][]Credential
}

// Platform 由租户级北向 API 客户端实现。创建请求不自动重试。
type Platform interface {
	CreateProduct(ctx context.Context, d scenario.Demand, name string) (Product, error)
	CreateDevices(ctx context.Context, p *Product, names []string) ([]Credential, error)
}

// Writer 只在产品元数据或一批凭据已持久化之后返回成功。
type Writer interface {
	Commit(meta Metadata) error
	Append(batch []Credential) error
}

// Prepare 先核对已建产品，再按每批最多 500 台建立剩余设备。批请求失败后下一次调用会换用一组新名字。
func (c *Catalog) Prepare(ctx context.Context, tag string, sc *scenario.Scenario, tenants map[string]string,
	platform Platform, w Writer,
) error {
	if !scenario.ValidName(tag) || len(tag) > 32 {
		return errors.New("标签须为 1～32 位小写字母、数字或连字符")
	}
	if c.Meta.Tag != "" && c.Meta.Tag != tag {
		return errors.New("凭据标签不匹配")
	}
	if err := checkTenants(sc, tenants); err != nil {
		return err
	}
	c.Meta.Tag = tag
	if c.Meta.Complete {
		return c.Check(sc, tenants)
	}
	if err := w.Commit(c.Meta); err != nil {
		return err
	}
	if c.Devices == nil {
		c.Devices = map[string][]Credential{}
	}
	for _, d := range sc.Demands() {
		p, err := c.ensureProduct(ctx, d, tenants, platform, w)
		if err != nil {
			return fmt.Errorf("产品 %s/%s: %w", d.Tenant, d.Product, err)
		}
		if err = c.fill(ctx, p, d.Count, platform, w); err != nil {
			return fmt.Errorf("产品 %s/%s 建立设备: %w", d.Tenant, d.Product, err)
		}
	}
	c.Meta.Complete = true
	if err := w.Commit(c.Meta); err != nil {
		c.Meta.Complete = false
		return err
	}
	return nil
}

func (c *Catalog) ensureProduct(ctx context.Context, d scenario.Demand, tenants map[string]string,
	platform Platform, w Writer,
) (*Product, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tenants[d.Tenant] == "" {
		return nil, errors.New("账号未配置")
	}
	p := c.Find(d.Key)
	if p == nil {
		name := c.Meta.Tag + "-" + idgen.Compact(idgen.New())[12:]
		x, err := platform.CreateProduct(ctx, d, name)
		if err != nil {
			return nil, err
		}
		if x.Key != d.Key || x.Profile != d.Profile || x.TenantID != tenants[d.Tenant] || !x.validThreshold() {
			return nil, errors.New("新产品信息不匹配")
		}
		meta := c.Meta
		meta.Products = append(meta.Products, x)
		if err := w.Commit(meta); err != nil {
			return nil, err
		}
		c.Meta = meta
		p = &c.Meta.Products[len(meta.Products)-1]
	}
	if p.TenantID != tenants[d.Tenant] || p.Profile != d.Profile || !p.validThreshold() {
		return nil, errors.New("产品的租户或类型不匹配")
	}
	return p, nil
}

func (c *Catalog) fill(ctx context.Context, p *Product, count int, platform Platform, w Writer) error {
	for len(c.Devices[p.ProductID]) < count {
		if err := ctx.Err(); err != nil {
			return err
		}
		names := make([]string, min(500, count-len(c.Devices[p.ProductID])))
		prefix := c.Meta.Tag + "-" + idgen.Compact(idgen.New())[12:] + "-"
		for i := range names {
			names[i] = prefix + strconv.Itoa(i)
		}
		batch, err := platform.CreateDevices(ctx, p, names)
		if err != nil {
			return err
		}
		if err := validateBatch(p, names, batch); err != nil {
			return err
		}
		if err := w.Append(batch); err != nil {
			return err
		}
		c.Devices[p.ProductID] = append(c.Devices[p.ProductID], batch...)
	}
	return nil
}

func validateBatch(p *Product, names []string, batch []Credential) error {
	if len(batch) != len(names) {
		return errors.New("批量创建返回的设备数不一致")
	}
	unique := map[string]bool{}
	for i := range batch {
		d := &batch[i]
		if d.ProductID != p.ProductID || d.DeviceName != names[i] || d.Auth != p.Auth || unique[d.DeviceID] ||
			!d.Valid() {
			return fmt.Errorf("第 %d 台设备的标识或凭据不匹配", i+1)
		}
		unique[d.DeviceID] = true
	}
	return nil
}

var secretRE = regexp.MustCompile("^[a-zA-Z0-9]{32}$")

// Valid 校验设备身份和对应认证所需材料，不在错误中附带输入。
func (c *Credential) Valid() bool {
	id, err := idgen.Parse(c.DeviceID)
	if err != nil || id == [16]byte{} || id.String() != c.DeviceID || identity.ValidateDeviceName(c.DeviceName) != nil {
		return false
	}
	switch c.Auth {
	case "secret":
		return secretRE.MatchString(c.Secret) && c.KeyPath == "" && c.CertPath == ""
	case "x509":
		return c.Secret == "" && c.KeyPath != "" && c.CertPath != ""
	default:
		return false
	}
}

// Find 查找场景指定的产品。
func (c *Catalog) Find(key scenario.Key) *Product {
	for i := range c.Meta.Products {
		if c.Meta.Products[i].Key == key {
			return &c.Meta.Products[i]
		}
	}
	return nil
}

// Check 在运行前核对账号、压测模型和凭据数量。
func (c *Catalog) Check(sc *scenario.Scenario, tenants map[string]string) error {
	if !c.Meta.Complete {
		return errors.New("凭据未写入完成标记，请先完成 provision")
	}
	if err := checkTenants(sc, tenants); err != nil {
		return err
	}
	for _, d := range sc.Demands() {
		p := c.Find(d.Key)
		if p == nil || tenants[d.Tenant] != p.TenantID || d.Profile != p.Profile ||
			len(c.Devices[p.ProductID]) < d.Count || !p.validThreshold() {
			return fmt.Errorf("账号 %s 产品 %s 的信息不匹配或设备凭据不足", d.Tenant, d.Product)
		}
	}
	return nil
}

func (p *Product) validThreshold() bool {
	return p.Profile != "json2" || p.LateThresholdMS == scenario.SampleThreshold.Milliseconds()
}

func checkTenants(sc *scenario.Scenario, tenants map[string]string) error {
	if !sc.IsSampling() {
		return nil
	}
	seen := map[string]bool{}
	for _, alias := range sc.Tenants {
		id := tenants[alias]
		if id == "" || seen[id] {
			return fmt.Errorf("账号 %s 缺少独立的租户归属", alias)
		}
		seen[id] = true
	}
	return nil
}
