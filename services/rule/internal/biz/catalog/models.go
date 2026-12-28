package catalog

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/protocol/topic"
)

// verifyModels 只在业务事务外复核。请求沿用调用方的授权总期限，任一产品缺少证据则整批不放行。
// 发布时的来源产品和显式目标分别复核，不把其他产品的同名字段当作来源。
func (c *Catalog) verifyModels(ctx context.Context, tenant string, spec Spec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !modelReferences(&spec) {
		return ErrIncomplete
	}
	group, call := errgroup.WithContext(ctx)
	group.SetLimit(8)
	for id := range spec.Models {
		if call.Err() != nil {
			break
		}
		group.Go(func() error {
			if err := call.Err(); err != nil {
				return err
			}
			current, err := c.access.Model(call, tenant, id, 0)
			if err != nil {
				return fmt.Errorf("复核运行时产品配置: %w", err)
			}
			pinned := spec.Models[id]
			if id != pinned.ProductID || !compatibleModel(&spec, pinned, current) {
				return ErrIncomplete.WithMessage("产品配置或物模型依赖已变化，请重新发布")
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

// modelCache 是只供本地求值选择使用的可选读端口。第二返回值为真只表示配置与发布时同一修订。
type modelCache interface {
	CachedModel(ctx context.Context, tenant string, pinned Model) (Model, bool, error)
}

// verifyCachedModels 不持有事务锁。广播失效后先取得新配置才允许继续匹配。
// 本地版本未发生变化时不重复编译和逐字段比较；派发许可仍单独走 verifyModels。
func (c *Catalog) verifyCachedModels(ctx context.Context, tenant string, spec Spec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	reader, ok := c.access.(modelCache)
	if !ok {
		return c.verifyModels(ctx, tenant, spec)
	}
	if !modelReferences(&spec) {
		return ErrIncomplete
	}
	for id := range spec.Models {
		m := spec.Models[id]
		if m.ProductID != id {
			return ErrIncomplete
		}
		current, unchanged, err := reader.CachedModel(ctx, tenant, m)
		if err != nil {
			return fmt.Errorf("校验规则依赖的产品版本: %w", err)
		}
		if !unchanged && !compatibleModel(&spec, m, current) {
			return ErrIncomplete.WithMessage("产品配置或物模型依赖已变化，请重新发布")
		}
	}
	return ctx.Err()
}

type readingModelCache interface {
	ReadingModel(ctx context.Context, tenant, product string, version int64) (Model, error)
}

// verifyReadingModel 单独核对本次 PROPERTY 的真实上报版本。上报时间与当前配置可能跨版本，
// 只比较触发和同次观测字段，不用该版本替换动作、跨设备依赖或者已冻结的计划。
func (c *Catalog) verifyReadingModel(ctx context.Context, tenant, product string, version int64, spec Spec) error {
	pinned := spec.Models[product]
	if version <= 0 || pinned.Version <= 0 || !pinned.Source || pinned.ProductID != product {
		return ErrIncomplete
	}
	if version == pinned.Version {
		return nil
	}
	read := c.access.Model
	if cache, ok := c.access.(readingModelCache); ok {
		read = cache.ReadingModel
	}
	reported, err := read(ctx, tenant, product, version)
	if err != nil {
		return fmt.Errorf("复核上报的物模型: %w", err)
	}
	if reported.ProductID != product || reported.Version != version {
		return ErrIncomplete
	}
	pair := modelPair{before: pinned, after: reported}
	def := spec.Draft.Definition
	if !pair.trigger(def.Trigger) {
		return ErrIncomplete
	}
	for i := range def.Reads {
		r := &def.Reads[i]
		if r.Kind == ruleengine.Point && !pair.read(&spec, r) {
			return ErrIncomplete
		}
	}
	return nil
}

// 固定目标和跨设备读取必须在发布时冻结，不能在缺失时默认使用来源产品。
func modelReferences(s *Spec) bool {
	bound := func(id string) bool {
		key := s.DeviceProducts[id]
		return key != "" && s.Models[key].ProductID == key
	}
	for i := range s.Draft.Definition.Reads {
		r := &s.Draft.Definition.Reads[i]
		if r.Kind == ruleengine.Latest && !bound(r.DeviceID) {
			return false
		}
	}
	for _, node := range s.Draft.Definition.Nodes {
		if a := node.Action; a != nil && isCommand(a.Kind) && a.Target != "current" && !bound(a.Target) {
			return false
		}
	}
	return true
}

// checkSource 在编译前检查每个来源。RAW 入口只接受用户上行的精确路径。
// 对事件的附加入口（如告警退出事件）也逐一检查。
func checkSource(m Model, def ruleengine.Definition) bool {
	t := def.Trigger
	switch t.Kind {
	case ruleengine.Property:
		return len(t.Fields) > 0 && !slices.ContainsFunc(t.Fields, func(key string) bool {
			_, ok := m.Fields[key]
			return !ok
		})
	case ruleengine.Aggregate:
		f := m.Fields[t.Aggregate.PropertyID]
		return f.Type == ruleengine.Int || f.Type == ruleengine.Double
	case ruleengine.Event:
		return slices.Contains(m.Events, t.EventID) && !slices.ContainsFunc(t.Fields, func(key string) bool {
			return !slices.Contains(m.Events, key)
		})
	case ruleengine.Raw:
		script, found := m.PublishTopics[t.Topic]
		return found && (!script || m.ScriptVersion > 0)
	default:
		return true
	}
}

// 同一发布版本的摘要不可变化。更新版本只对比实际引用的字段，允许增加无关属性或服务。
func compatibleModel(spec *Spec, pinned, current Model) bool {
	if !pinned.current(current) {
		return false
	}
	check := modelPair{before: pinned, after: current}
	def := spec.Draft.Definition
	if pinned.Source && (!checkSource(current, def) || !check.trigger(def.Trigger)) {
		return false
	}
	for i := range def.Reads {
		if !check.read(spec, &def.Reads[i]) {
			return false
		}
	}
	for _, n := range def.Nodes {
		if a := n.Action; a != nil && isCommand(a.Kind) && !check.action(spec, a) {
			return false
		}
	}
	return true
}

func (m Model) current(live Model) bool {
	return live.ProductID == m.ProductID && live.Revision >= m.Revision && live.Version >= m.Version &&
		(live.Version > m.Version || live.Digest == m.Digest) && m.Format == live.Format
}

type modelPair struct {
	before, after Model
}

func (p *modelPair) trigger(t ruleengine.Trigger) bool {
	switch t.Kind {
	case ruleengine.Property:
		for _, key := range t.Fields {
			if !p.field("property/", key, p.before.Fields, p.after.Fields) {
				return false
			}
		}
	case ruleengine.Aggregate:
		return p.field("property/", t.Aggregate.PropertyID, p.before.Fields, p.after.Fields)
	case ruleengine.Event:
		for _, key := range append([]string{t.EventID}, t.Fields...) {
			if level := p.before.EventLevels[key]; level == "" || level != p.after.EventLevels[key] {
				return false
			}
		}
	case ruleengine.Raw:
		script, ok := p.before.PublishTopics[t.Topic]
		return ok && script == p.after.PublishTopics[t.Topic] &&
			(!script || p.before.ScriptVersion == p.after.ScriptVersion)
	default:
		return true
	}
	return true
}

func (p *modelPair) read(s *Spec, r *ruleengine.Read) bool {
	t := s.Draft.Definition.Trigger
	switch r.Kind {
	case ruleengine.Latest:
		if s.DeviceProducts[r.DeviceID] != p.before.ProductID {
			return true
		}
	case ruleengine.Point:
		if !p.before.Source {
			return true
		}
		switch t.Kind {
		case ruleengine.Event:
			key := t.EventID
			return r.Path == "$event" ||
				p.field("event/"+key+"/", r.Path, p.before.EventFields[key], p.after.EventFields[key])
		case ruleengine.Property:
			return p.field("property/", r.Path, p.before.Fields, p.after.Fields)
		default:
			// 聚合入口的求值类型由运算符决定，原属性已由 trigger 单独校验。
			return true
		}
	default:
		return true
	}
	return p.field("property/", r.Path, p.before.Fields, p.after.Fields)
}

func (p *modelPair) field(prefix, key string, prior, latest map[string]ruleengine.Field) bool {
	old, ok := prior[key]
	next, found := latest[key]
	signature := p.before.Signatures[prefix+key]
	return ok && found && old.Type == next.Type && old.Unit == next.Unit && slices.Equal(old.Members, next.Members) &&
		signature != "" && signature == p.after.Signatures[prefix+key]
}

func (p *modelPair) action(s *Spec, a *ruleengine.Action) bool {
	if a.Target == "current" {
		if !p.before.Source {
			return true
		}
	} else if s.DeviceProducts[a.Target] != p.before.ProductID {
		return true
	}
	// 命令审批摘要绑定脚本版本，禁止借新版本替换旧编码或去重依据。
	if p.before.ScriptVersion != p.after.ScriptVersion {
		return false
	}
	switch a.Kind {
	case ruleengine.SetProperty:
		for _, v := range a.Inputs {
			if !p.after.Writable[v.Key] || !p.field("property/", v.Key, p.before.Fields, p.after.Fields) {
				return false
			}
		}
	case ruleengine.InvokeService:
		return p.service(a)
	case ruleengine.M2M, ruleengine.PublishTopic:
		before := matchingClasses(p.before.Topics, a.Method)
		return len(before) > 0 && maps.Equal(before, matchingClasses(p.after.Topics, a.Method))
	default:
		return false
	}
	return true
}

func (p *modelPair) service(a *ruleengine.Action) bool {
	key := a.Method
	syncCall, ok := p.after.Synchronous[key]
	if !ok || syncCall != p.before.Synchronous[key] {
		return false
	}
	for _, v := range a.Inputs {
		if !p.field("service/"+key+"/", v.Key, p.before.Services[key], p.after.Services[key]) {
			return false
		}
	}
	return true
}

func matchingClasses(classes map[string]bool, path string) map[string]bool {
	out := make(map[string]bool)
	for filter, script := range classes {
		if topic.MatchFilter(filter, path) {
			out[filter] = script
		}
	}
	return out
}
