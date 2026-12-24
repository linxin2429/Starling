package service

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

func scriptDraftToProto(d *biz.ScriptDraft) *productv1.ScriptDraft {
	out := &productv1.ScriptDraft{
		Name: biz.ScriptDraftResourceName(d.ProductID), Source: d.Source,
		SourceSha256: d.SourceSHA256, BaseVersion: d.BaseVersion, Changed: d.Changed, Etag: aip.Etag(d.Revision),
	}
	if !d.UpdatedAt.IsZero() {
		out.UpdateTime = timestamppb.New(d.UpdatedAt)
	}
	return out
}

func scriptFunctions(fs []biz.ScriptFunction) []productv1.ScriptFunction {
	out := make([]productv1.ScriptFunction, len(fs))
	for i, f := range fs {
		out[i] = productv1.ScriptFunction(f)
	}
	return out
}

// scriptVersionToProto 只允许 GetScriptVersion 携带源码。
func scriptVersionToProto(v *biz.ScriptVersion, withSource bool) *productv1.ScriptVersion {
	out := &productv1.ScriptVersion{
		Name:        biz.ScriptVersionResourceName(v.ProductID, v.ID),
		Description: v.Description, Version: v.Version, SourceSha256: v.SourceSHA256,
		ImplementedFunctions: scriptFunctions(v.Functions), Creator: v.CreatedBy,
		CreateTime: timestamppb.New(v.CreatedAt),
	}
	if withSource {
		out.Source = v.Source
	}
	return out
}

func scriptResultToProto(r *biz.ScriptResult) *productv1.RunScriptDraftResponse {
	return &productv1.RunScriptDraftResponse{
		Outcome: productv1.RunScriptDraftResponse_Outcome(r.Outcome),
		Data:    r.Data, ErrorMessage: r.ErrorMessage,
		Duration: durationpb.New(r.Duration), SourceSha256: r.SourceSHA256,
	}
}

// RegisterScriptAudit 只注册审计摘要，避免把源码、运行输入或输出写入 outbox。
func RegisterScriptAudit(c *aip.Codec) {
	aip.Register(c, func(v biz.ScriptAudit) (proto.Message, error) {
		return &productv1.ScriptAuditSummary{
			SourceSha256: v.SourceSHA256, SourceBytes: clampInt32(v.SourceBytes),
			Version: v.Version, ImplementedFunctions: scriptFunctions(v.Functions),
		}, nil
	})
	aip.Register(c, func(v biz.ScriptRunAudit) (proto.Message, error) {
		return &productv1.ScriptRunAuditSummary{
			SourceSha256:   v.SourceSHA256,
			ScriptFunction: productv1.ScriptFunction(v.Function),
			Outcome:        productv1.RunScriptDraftResponse_Outcome(v.Outcome),
		}, nil
	})
}
