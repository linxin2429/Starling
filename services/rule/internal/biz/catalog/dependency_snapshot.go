package catalog

import (
	"cmp"
	"slices"
	"strings"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// 依赖修订与观测签名分开固定。无关字段增补或交付目标换代不能清空已有等待。
func (s *Spec) dependencySnapshot() (ruleengine.DependencySnapshot, error) {
	type modelRevision struct {
		Version, Revision, ScriptVersion int64
		Digest                           string
	}
	models := make(map[string]modelRevision, len(s.Models))
	evidence := make(map[string]map[string]string)
	for id := range s.Models {
		m := s.Models[id]
		models[id] = modelRevision{m.Version, m.Revision, m.ScriptVersion, m.Digest}
		if m.Source {
			evidence[id] = sourceSignatures(m, s.Draft.Definition)
		}
	}
	refs := slices.Clone(s.References)
	slices.SortFunc(refs, func(x, y Dependency) int {
		return cmp.Or(strings.Compare(x.Kind, y.Kind), strings.Compare(x.ID, y.ID), cmp.Compare(x.Revision, y.Revision))
	})
	resources, err := digest(struct {
		References     []Dependency
		Models         map[string]modelRevision
		DeviceProducts map[string]string
		Risks          map[string]Risk
		Signals        map[string]SignalTarget
	}{refs, models, s.DeviceProducts, s.Risks, s.Signals})
	if err != nil {
		return ruleengine.DependencySnapshot{}, err
	}
	input, err := digest(evidence)
	if err != nil {
		return ruleengine.DependencySnapshot{}, err
	}
	return ruleengine.DependencySnapshot{Resources: resources, Evidence: input}, nil
}

// 每个来源产品只计算一次。绑定按产品共享默认段，设备覆盖仍单独比较有效参数。
func (s *Spec) productEvidence() (map[string][32]byte, error) {
	if s.Draft.Definition.FormatVersion != 2 {
		return nil, nil
	}
	inputs := make(map[string][32]byte)
	for id := range s.Models {
		model := s.Models[id]
		if !model.Source {
			continue
		}
		if id == "" || model.ProductID != id {
			return nil, ErrIncomplete
		}
		sum, err := digest(sourceSignatures(model, s.Draft.Definition))
		if err != nil {
			return nil, err
		}
		inputs[id] = sum
	}
	return inputs, nil
}

func sourceSignatures(m Model, d ruleengine.Definition) map[string]string {
	fields := map[string]string{"format": m.Format}
	t := d.Trigger
	prefix := "property/"
	switch t.Kind {
	case ruleengine.Property:
		for _, key := range t.Fields {
			fields[prefix+key] = m.Signatures[prefix+key]
		}
	case ruleengine.Event:
		prefix = "event/" + t.EventID + "/"
		fields["level/"+t.EventID] = m.EventLevels[t.EventID]
		for _, key := range t.Fields {
			fields["level/"+key] = m.EventLevels[key]
		}
	case ruleengine.Aggregate:
		fields[prefix+t.Aggregate.PropertyID] = m.Signatures[prefix+t.Aggregate.PropertyID]
	default:
		return fields
	}
	for i := range d.Reads {
		r := &d.Reads[i]
		if r.Kind == ruleengine.Point {
			fields[prefix+r.Path] = m.Signatures[prefix+r.Path]
		}
	}
	return fields
}
