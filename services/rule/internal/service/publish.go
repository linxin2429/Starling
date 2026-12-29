package service

import (
	"context"
	"encoding/hex"

	"google.golang.org/protobuf/proto"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/service/engine"
)

type publishInput interface {
	proto.Message
	GetName() string
	GetBindings() []*rulev1.RuleBindingRevision
}

func (s *Service) publication(ctx context.Context, in publishInput, operation string) (catalog.Publish, error) {
	ch, err := s.edit(ctx, in)
	if err != nil {
		return catalog.Publish{}, err
	}
	p := catalog.Publish{Change: ch, Operation: operation, BindingRevisions: map[string]int64{}}
	p.RuleID, err = root(in.GetName(), "rules")
	if err != nil {
		return p, err
	}
	if v, ok := in.(interface{ GetVersion() string }); ok && v.GetVersion() != "" {
		p.VersionID, err = inRule(v.GetVersion(), p.RuleID, "versions")
		if err != nil {
			return p, err
		}
		p.Operation = "ROLLBACK"
	}
	if v, ok := in.(interface{ GetPreviewDigest() string }); ok {
		raw, err := hex.DecodeString(v.GetPreviewDigest())
		if err != nil || len(raw) != 32 {
			return p, errorx.InvalidField("preview_digest", "需要预览返回的完整摘要")
		}
		copy(p.Preview[:], raw)
	}
	if p.CapabilityDigest, err = capabilityDigest(in); err != nil {
		return p, err
	}
	for _, b := range in.GetBindings() {
		id, err := inRule(b.GetBinding(), p.RuleID, "bindings")
		if err != nil {
			return p, err
		}
		if _, ok := p.BindingRevisions[id]; ok || b.GetRevision() <= 0 {
			return p, errorx.InvalidField("bindings", "绑定重复或修订错误")
		}
		p.BindingRevisions[id] = b.GetRevision()
	}
	return p, nil
}

func capabilityDigest(in publishInput) ([32]byte, error) {
	var digest [32]byte
	v, ok := in.(interface{ GetCapabilityDigest() string })
	if !ok || v.GetCapabilityDigest() == "" {
		return digest, nil
	}
	value := v.GetCapabilityDigest()
	if len(value) == hex.EncodedLen(len(digest)) {
		if _, err := hex.Decode(digest[:], []byte(value)); err == nil && hex.EncodeToString(digest[:]) == value {
			return digest, nil
		}
	}
	return [32]byte{}, errorx.InvalidField("capability_digest", "需要完整的小写十六进制能力摘要")
}

// ValidateRule 静态检查指定的可见版本和参数。
func (s *Service) ValidateRule(
	ctx context.Context,
	in *rulev1.ValidateRuleRequest,
) (*rulev1.ValidateRuleResponse, error) {
	p, err := s.publication(ctx, in, "PUBLISH")
	if err != nil {
		return nil, err
	}
	ds, err := s.Catalog.Validate(ctx, p)
	if err != nil {
		return nil, err
	}
	return &rulev1.ValidateRuleResponse{
		Valid:       len(ds) == 0,
		Diagnostics: engine.Diagnostics(ds[:min(50, len(ds))]),
		Truncated:   len(ds) > 50,
	}, nil
}

// PreviewRule 预检当前授权、对象、依赖与兼容性后签出确定性摘要。
func (s *Service) PreviewRule(
	ctx context.Context,
	in *rulev1.PreviewRuleRequest,
) (*rulev1.PreviewRuleResponse, error) {
	p, err := s.publication(ctx, in, "PUBLISH")
	if err != nil {
		return nil, err
	}
	x, err := s.Catalog.Preview(ctx, p)
	if err != nil {
		return nil, err
	}
	if err := s.Catalog.Audit(ctx, p.Change, p.RuleID); err != nil {
		return nil, err
	}
	ds := x.Diagnostics
	out := &rulev1.PreviewRuleResponse{
		Valid: x.Complete, Diagnostics: engine.Diagnostics(ds[:min(50, len(ds))]), Truncated: len(ds) > 50,
		Impacts: convert(x.Impact, func(i catalog.Impact) *rulev1.RuleImpact {
			return &rulev1.RuleImpact{
				Binding:      bindingName(p.RuleID, i.BindingID),
				Revision:     i.Revision,
				ObjectCount:  i.Devices,
				ReusedCount:  i.Reused,
				ResetCount:   i.Reset,
				RemovedCount: i.Cancel,
				ActionCount:  count(int64(x.Cost.Actions)),
				Examples:     i.Warnings,
			}
		}),
	}
	if x.Complete {
		out.PreviewDigest = hex.EncodeToString(x.Digest[:])
	}
	return out, nil
}

func (s *Service) publish(ctx context.Context, in publishInput, op string) (*rulev1.RulePublishTask, error) {
	p, err := s.publication(ctx, in, op)
	if err != nil {
		return nil, err
	}
	t, err := s.Catalog.Publish(ctx, p)
	if err != nil {
		return nil, err
	}
	return publishTask(t), nil
}

// PublishRule 按预览摘要申请固化草稿与绑定。
func (s *Service) PublishRule(ctx context.Context, in *rulev1.PublishRuleRequest) (*rulev1.RulePublishTask, error) {
	return s.publish(ctx, in, "PUBLISH")
}

// RollbackRule 重新复核历史内容，在未来切点产生新的发布。
func (s *Service) RollbackRule(ctx context.Context, in *rulev1.RollbackRuleRequest) (*rulev1.RulePublishTask, error) {
	return s.publish(ctx, in, "ROLLBACK")
}

// EnableRule 按最新权限对选定的已发布绑定恢复调度。
func (s *Service) EnableRule(ctx context.Context, in *rulev1.EnableRuleRequest) (*rulev1.RulePublishTask, error) {
	return s.publish(ctx, in, "ENABLE")
}

// DisableRule 通过发布屏障停止接收新的匹配。
func (s *Service) DisableRule(ctx context.Context, in *rulev1.DisableRuleRequest) (*rulev1.RulePublishTask, error) {
	return s.publish(ctx, in, "DISABLE")
}
