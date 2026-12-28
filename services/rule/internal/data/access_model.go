package data

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"slices"
	"strconv"

	"github.com/google/uuid"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

// Model 先按租户和产品 ID 强读已发布配置，之后仅允许按正版本读取不可变文档。
// 版本零表示由当前配置确定版本。配置未发布模型时保留无字段的配置供状态类规则检查。
func (a *Access) Model(ctx context.Context, tenant, product string, version int64) (catalog.Model, error) {
	if !scopeUUID(tenant) || !scopeUUID(product) || version < 0 {
		return catalog.Model{}, catalog.ErrIncomplete
	}
	tid, pid := uuid.MustParse(tenant), uuid.MustParse(product)
	ctx = serviceCall(ctx)
	cfg, err := a.Products.ResolveProductConfig(ctx, productclient.ByID(tid, pid))
	if err != nil {
		return catalog.Model{}, fmt.Errorf("复核产品配置: %w", err)
	}
	return a.projectConfig(ctx, cfg, tenant, product, version)
}

// CachedModel 按广播失效的产品配置校验求值资格。修订与发布时完全相同可直接复用冻结投影。
// 发生变化只按正版本重建不可变投影，不允许复用旧修订的动态 Topic、脚本或状态。
func (a *Access) CachedModel(ctx context.Context, tenant string, pinned catalog.Model) (catalog.Model, bool, error) {
	if a.Cache == nil {
		m, err := a.Model(ctx, tenant, pinned.ProductID, 0)
		return m, false, err
	}
	if !scopeUUID(tenant) || !scopeUUID(pinned.ProductID) {
		return catalog.Model{}, false, catalog.ErrIncomplete
	}
	key := productclient.ByID(uuid.MustParse(tenant), uuid.MustParse(pinned.ProductID))
	ctx = serviceCall(ctx)
	cfg, err := a.Cache.Config(ctx, key)
	if err != nil {
		return catalog.Model{}, false, fmt.Errorf("读取已失效或未加载的产品配置: %w", err)
	}
	if unchangedProduct(cfg, tenant, &pinned) {
		return pinned, true, nil
	}
	m, err := a.projectConfig(ctx, cfg, tenant, pinned.ProductID, 0)
	return m, false, err
}

func unchangedProduct(cfg *productv1.ProductConfig, tenant string, pinned *catalog.Model) bool {
	return cfg.GetTenantId() == tenant && cfg.GetProductId() == pinned.ProductID &&
		cfg.GetState() == productv1.Product_STATE_PUBLISHED && pinned.Revision > 0 &&
		cfg.GetRevision() == pinned.Revision && cfg.GetThingModelVersion() == pinned.Version &&
		cfg.GetDataFormat().String() == pinned.Format && cfg.GetScriptVersion() == pinned.ScriptVersion
}

// ReadingModel 只按 PROPERTY 上报的正版本取不可变模型。若广播延迟，按产品限速刷新配置后再判定。
func (a *Access) ReadingModel(ctx context.Context, tenant, product string, version int64) (catalog.Model, error) {
	if version <= 0 || !scopeUUID(tenant) || !scopeUUID(product) {
		return catalog.Model{}, catalog.ErrIncomplete
	}
	if a.Cache == nil {
		return a.Model(ctx, tenant, product, version)
	}
	key := productclient.ByID(uuid.MustParse(tenant), uuid.MustParse(product))
	ctx = serviceCall(ctx)
	cfg, err := a.Cache.Config(ctx, key)
	if err == nil && cfg.GetThingModelVersion() < version {
		cfg, _, err = a.Cache.Recheck(ctx, key)
	}
	if err != nil {
		return catalog.Model{}, fmt.Errorf("复核上报的物模型版本: %w", err)
	}
	return a.projectConfig(ctx, cfg, tenant, product, version)
}

func (a *Access) projectConfig(ctx context.Context, cfg *productv1.ProductConfig, tenant, product string,
	version int64,
) (catalog.Model, error) {
	m, err := configuredModel(cfg, tenant, product, version)
	if err != nil || m.Version == 0 {
		return m, err
	}
	tid, pid := uuid.MustParse(tenant), uuid.MustParse(product)
	projection, err := a.loadProjection(ctx, tid, pid, m.Version)
	if err != nil {
		return catalog.Model{}, fmt.Errorf("读取发布物模型: %w", err)
	}
	projection.ProductID, projection.Revision, projection.Version = m.ProductID, m.Revision, m.Version
	projection.ScriptVersion, projection.Format = m.ScriptVersion, m.Format
	projection.Topics, projection.PublishTopics = m.Topics, m.PublishTopics
	return projection, nil
}

func (a *Access) loadProjection(ctx context.Context, tenant, product uuid.UUID, version int64) (catalog.Model, error) {
	if a.Cache != nil {
		a.compiledOnce.Do(func() {
			a.compiled = productclient.NewCompiledCache(a.Cache, compileProjection, productclient.CompiledOptions{})
		})
		return a.compiled.Get(ctx, tenant, product, version)
	}
	doc, err := a.Products.ResolveThingModel(ctx, tenant, product, version)
	if err != nil {
		return catalog.Model{}, err
	}
	if doc.GetVersion() != version || doc.GetContentSha256() != tsl.Digest([]byte(doc.GetContent())) {
		return catalog.Model{}, catalog.ErrIncomplete
	}
	m, _, err := compileProjection(doc.GetContent())
	return m, err
}

func compileProjection(content string) (catalog.Model, int64, error) {
	if len(content) > tsl.MaxDocumentBytes {
		return catalog.Model{}, 0, catalog.ErrIncomplete
	}
	raw := []byte(content)
	parsed, err := tsl.ParseCanonical(raw)
	if err != nil {
		return catalog.Model{}, 0, catalog.ErrIncomplete.WithCause(err)
	}
	m := catalog.Model{
		Digest: tsl.Digest(raw), Fields: map[string]ruleengine.Field{}, Writable: map[string]bool{},
		Services: map[string]map[string]ruleengine.Field{}, Synchronous: map[string]bool{},
		EventFields: map[string]map[string]ruleengine.Field{}, EventLevels: map[string]string{},
		Signatures: map[string]string{},
	}
	if err := projectModel(&m, parsed); err != nil {
		return catalog.Model{}, 0, err
	}
	// LRU 同时限制项目数和估计字节数，展开后的键、表项和枚举成员不能按原文大小计价。
	size := int64(len(raw))*3 + 512
	for key := range m.Signatures {
		size += 384 + int64(len(key))*2
	}
	return m, size, nil
}

func configuredModel(cfg *productv1.ProductConfig, tenant, product string, version int64) (catalog.Model, error) {
	if cfg.GetTenantId() != tenant || cfg.GetProductId() != product ||
		cfg.GetState() != productv1.Product_STATE_PUBLISHED ||
		cfg.GetRevision() <= 0 || cfg.GetThingModelVersion() < version || cfg.GetScriptVersion() < 0 {
		return catalog.Model{}, catalog.ErrIncomplete
	}
	format := cfg.GetDataFormat()
	if format != productv1.DataFormat_DATA_FORMAT_ALINK_JSON &&
		(format != productv1.DataFormat_DATA_FORMAT_RAW || cfg.GetScriptVersion() == 0) {
		return catalog.Model{}, catalog.ErrIncomplete
	}
	if version == 0 {
		version = cfg.GetThingModelVersion()
	}
	m := catalog.Model{
		ProductID: product, Revision: cfg.GetRevision(), Version: version, ScriptVersion: cfg.GetScriptVersion(),
		Topics: map[string]bool{}, PublishTopics: map[string]bool{}, Format: format.String(),
	}
	if err := projectTopics(&m, cfg); err != nil {
		return catalog.Model{}, err
	}
	return m, nil
}

func projectTopics(m *catalog.Model, cfg *productv1.ProductConfig) error {
	for _, class := range cfg.GetTopicClasses() {
		access := topic.Access(class.GetAccess())
		if err := topic.ValidateUserClass(cfg.GetProductKey(), class.GetPath(), access); err != nil {
			return catalog.ErrIncomplete.WithCause(err)
		}
		if access == topic.AccessPub || access == topic.AccessAll {
			m.PublishTopics[class.GetPath()] = class.GetScriptEnabled()
		}
		if access == topic.AccessSub || access == topic.AccessAll {
			m.Topics[class.GetPath()] = class.GetScriptEnabled()
		}
	}
	return nil
}

// 模型原文最多 512 KiB，但数组大小由数字声明。限制展开后的标量总数，避免用小文档构造超大投影。
const maxModelScalars = 1 << 16

type modelProjection struct {
	model   *catalog.Model
	left    int
	scalars map[*tsl.DataType]projectedScalar
}

type projectedScalar struct {
	field     ruleengine.Field
	signature string
}

func projectModel(out *catalog.Model, source *tsl.Model) error {
	p := modelProjection{model: out, left: maxModelScalars, scalars: map[*tsl.DataType]projectedScalar{}}
	if err := p.module("", source.Properties, source.Events, source.Services); err != nil {
		return err
	}
	for _, mod := range source.Modules {
		if err := p.module(mod.Identifier+":", mod.Properties, mod.Events, mod.Services); err != nil {
			return err
		}
	}
	slices.Sort(out.Events)
	return nil
}

func (p *modelProjection) module(prefix string, props []tsl.Property, events []tsl.Event,
	services []tsl.Service,
) error {
	m := p.model
	for i := range props {
		v := &props[i]
		key := prefix + v.Identifier
		if err := p.add(m.Fields, "property/", key, &v.DataType); err != nil {
			return err
		}
		m.Writable[key] = v.AccessMode == tsl.ReadWrite
	}
	for i := range events {
		e := &events[i]
		key := prefix + e.Identifier
		fields, err := p.params("event/"+key+"/", e.Outputs)
		if err != nil {
			return err
		}
		m.Events = append(m.Events, key)
		m.EventFields[key] = fields
		m.EventLevels[key] = e.Level.String()
	}
	for i := range services {
		s := &services[i]
		key := prefix + s.Identifier
		fields, err := p.params("service/"+key+"/", s.Inputs)
		if err != nil {
			return err
		}
		m.Services[key] = fields
		m.Synchronous[key] = s.CallType == tsl.CallSync
	}
	return nil
}

func (p *modelProjection) params(domain string, in []tsl.Field) (map[string]ruleengine.Field, error) {
	fields := make(map[string]ruleengine.Field, len(in))
	for i := range in {
		if err := p.add(fields, domain, in[i].Identifier, &in[i].DataType); err != nil {
			return nil, err
		}
	}
	return fields, nil
}

// 结构和数组只展开合法的静态路径，保留模块前缀与数字下标。表达式无法取得任意 JSON 对象。
func (p *modelProjection) add(dst map[string]ruleengine.Field, domain, key string, dt *tsl.DataType) error {
	switch dt.Type {
	case tsl.TypeStruct:
		for i := range dt.Struct.Fields {
			field := &dt.Struct.Fields[i]
			if err := p.add(dst, domain, key+"."+field.Identifier, &field.DataType); err != nil {
				return err
			}
		}
	case tsl.TypeArray:
		for i := range dt.Array.MaxSize {
			if err := p.add(dst, domain, key+"["+strconv.Itoa(i)+"]", &dt.Array.Item); err != nil {
				return err
			}
		}
	default:
		if p.left == 0 {
			return catalog.ErrBudget
		}
		p.left--
		scalar, ok := p.scalars[dt]
		if !ok {
			var err error
			scalar, err = projectScalar(dt)
			if err != nil {
				return err
			}
			p.scalars[dt] = scalar
		}
		dst[key] = scalar.field
		p.model.Signatures[domain+key] = scalar.signature
	}
	return nil
}

// 每个标量的原始 TSL 类型、取值和计量约束独立编码。展示名、枚举标签及排列不参与兼容性比较。
// 数组中同一标量的各下标共享不可变签名和枚举成员表。
func projectScalar(dt *tsl.DataType) (projectedScalar, error) {
	field := modelScalar(dt)
	raw, err := json.Marshal(struct {
		Kind    tsl.Type
		Integer *tsl.IntSpecs
		Decimal *tsl.FloatSpecs
		Text    *tsl.TextSpecs
		Members []int64
	}{dt.Type, dt.Int, dt.Float, dt.Text, field.Members})
	if err != nil {
		return projectedScalar{}, fmt.Errorf("编码物模型约束: %w", err)
	}
	return projectedScalar{field: field, signature: tsl.Digest(raw)}, nil
}

// modelScalar 的输入已通过 tsl.ParseCanonical 校验，枚举成员按数值排序以便跨产品比较。
func modelScalar(dt *tsl.DataType) ruleengine.Field {
	var f ruleengine.Field
	switch dt.Type {
	case tsl.TypeInt, tsl.TypeLong:
		f.Type = ruleengine.Int
		if dt.Int != nil {
			f.Unit = dt.Int.Unit
		}
	case tsl.TypeFloat, tsl.TypeDouble:
		f.Type = ruleengine.Double
		if dt.Float != nil {
			f.Unit = dt.Float.Unit
		}
	case tsl.TypeBool:
		f.Type = ruleengine.Bool
	case tsl.TypeText:
		f.Type = ruleengine.Text
	case tsl.TypeDate:
		f.Type = ruleengine.Date
	case tsl.TypeEnum:
		f.Type = ruleengine.Enum
		f.Members = make([]int64, len(dt.Enum.Items))
		for i, v := range dt.Enum.Items {
			f.Members[i] = int64(v.Value)
		}
		slices.Sort(f.Members)
	case tsl.TypeStruct, tsl.TypeArray:
		// 容器已在 add 中按静态路径展开，不提供整体标量。
		return ruleengine.Field{}
	}
	return f
}
