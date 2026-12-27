package service

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/biz/mock"
)

// TestScriptEnums 按契约符号而非仅按序号断言脚本服务、产品服务、审计摘要三者的转换。
func TestScriptEnums(t *testing.T) {
	t.Parallel()
	require.Len(t, productv1.ScriptFunction_name, len(scriptv1.RunDraftScriptRequest_Function_name))
	require.Len(t, productv1.RunScriptDraftResponse_Outcome_name, len(scriptv1.ScriptOutput_Status_name))
	for num, internal := range scriptv1.RunDraftScriptRequest_Function_name {
		fs := scriptFunctions([]biz.ScriptFunction{biz.ScriptFunction(num)})
		require.Len(t, fs, 1)
		assert.Equal(t, "SCRIPT_"+internal, fs[0].String())
	}
	for num, internal := range scriptv1.ScriptOutput_Status_name {
		got := scriptResultToProto(&biz.ScriptResult{Outcome: num})
		assert.Equal(t, "OUTCOME_"+strings.TrimPrefix(internal, "STATUS_"), got.GetOutcome().String())
	}
}

func TestScriptAuditCodec(t *testing.T) {
	t.Parallel()
	codec := aip.NewCodec("脚本审计")
	RegisterScriptAudit(codec)
	script := &biz.ScriptVersion{Source: "private-source", SourceSHA256: "digest", ProductID: testProductID, ID: tmVersionID}
	assert.Empty(t, scriptVersionToProto(script, false).GetSource())
	assert.Equal(t, script.Source, scriptVersionToProto(script, true).GetSource())
	_, err := codec.Encode(script)
	require.Error(t, err, "完整脚本不得注册审计编码")
	m, err := codec.Encode(biz.ScriptAudit{SourceSHA256: "digest", SourceBytes: 131072, Version: 42, Functions: []biz.ScriptFunction{
		biz.ScriptRawToProtocol, biz.ScriptProtocolToRaw,
	}})
	require.NoError(t, err)
	assert.True(t, proto.Equal(m, &productv1.ScriptAuditSummary{
		SourceSha256: "digest", SourceBytes: 131072, Version: 42,
		ImplementedFunctions: []productv1.ScriptFunction{
			productv1.ScriptFunction_SCRIPT_FUNCTION_RAW_TO_PROTOCOL,
			productv1.ScriptFunction_SCRIPT_FUNCTION_PROTOCOL_TO_RAW,
		},
	}))
	m, err = codec.Encode(biz.ScriptRunAudit{SourceSHA256: "digest", Function: biz.ScriptTransformPayload, Outcome: 3})
	require.NoError(t, err)
	assert.True(t, proto.Equal(m, &productv1.ScriptRunAuditSummary{
		SourceSha256:   "digest",
		ScriptFunction: productv1.ScriptFunction_SCRIPT_FUNCTION_TRANSFORM_PAYLOAD,
		Outcome:        productv1.RunScriptDraftResponse_OUTCOME_TIMEOUT,
	}))
}

func TestScriptMasks(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(svcTenant)
	for _, mask := range []string{"", "source", "*", "base_version"} {
		t.Run("source_"+mask, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			products, scripts := mock.NewMockProductRepo(ctrl), mock.NewMockScriptRepo(ctrl)
			audit, usage := mock.NewMockAuditor(ctrl), mock.NewMockUsageRepo(ctrl)
			uc := biz.NewScriptUsecase(biz.ScriptDeps{
				Tx: directTx{}, DraftLimiter: allowAll{}, Products: products, Scripts: scripts,
				Auditor: audit, Usage: usage, Quota: biz.Quota{TSLBytesPerTenant: 200},
			})
			svc := NewScriptService(uc, testPager(t))
			req := &productv1.UpdateScriptDraftRequest{ScriptDraft: &productv1.ScriptDraft{
				Name: biz.ScriptDraftResourceName(testProductID), Etag: `"2"`,
			}}
			if mask != "" {
				req.UpdateMask = &fieldmaskpb.FieldMask{Paths: []string{mask}}
			}
			if mask == "base_version" {
				_, err := svc.UpdateScriptDraft(ctx, req)
				require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
				return
			}
			products.EXPECT().GetProduct(gomock.Any(), svcTenant, testProductID, biz.LockUpdate).Return(tmProduct(0), nil)
			prior := &biz.ScriptDraft{TenantID: svcTenant, ProductID: testProductID, Revision: 2, Source: "x", SourceSHA256: biz.ScriptDigest("x")}
			scripts.EXPECT().GetDraft(gomock.Any(), svcTenant, testProductID).Return(prior, nil)
			if mask != "" {
				clearDraft := *prior
				clearDraft.Source, clearDraft.SourceSHA256 = "", biz.ScriptDigest("")
				scripts.EXPECT().SaveDraft(gomock.Any(), &clearDraft).Return(&clearDraft, nil)
				audit.EXPECT().Record(gomock.Any(), gomock.Any())
				usage.EXPECT().AdjustTSLBytes(gomock.Any(), svcTenant, int64(-1), int64(200))
			}
			d, err := svc.UpdateScriptDraft(ctx, req)
			require.NoError(t, err)
			assert.Equal(t, mask == "", d.GetSource() == "x")
		})
	}
	req := &productv1.UpdateTopicClassRequest{TopicClass: &productv1.TopicClass{Description: "edited"}}
	fields, err := topicClassUpdateFields(req)
	require.NoError(t, err)
	assert.Equal(t, []string{"description"}, fields)
	req.UpdateMask = &fieldmaskpb.FieldMask{Paths: []string{"script_enabled"}}
	fields, err = topicClassUpdateFields(req)
	require.NoError(t, err)
	assert.Equal(t, []string{"script_enabled"}, fields)
}

func TestScriptServiceBadRequests(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(svcTenant)
	svc := NewScriptService(nil, testPager(t))
	name := biz.ScriptDraftResourceName(testProductID)
	malformed := func(_ any, err error) {
		t.Helper()
		require.Error(t, err)
	}
	malformed(svc.GetScriptDraft(ctx, &productv1.GetScriptDraftRequest{Name: "bad"}))
	malformed(svc.UpdateScriptDraft(ctx, &productv1.UpdateScriptDraftRequest{ScriptDraft: &productv1.ScriptDraft{Name: name, Etag: "invalid"}}))
	malformed(svc.RunScriptDraft(ctx, &productv1.RunScriptDraftRequest{Name: "products/a/scriptDraft"}))
	malformed(svc.PublishScriptDraft(ctx, &productv1.PublishScriptDraftRequest{Name: name, Etag: "0"}))
	malformed(svc.RevertScriptDraft(ctx, &productv1.RevertScriptDraftRequest{Name: "bad"}))
	malformed(svc.RevertScriptDraft(ctx, &productv1.RevertScriptDraftRequest{Name: name, ScriptVersion: "bad"}))
	malformed(svc.GetScriptVersion(t.Context(), &productv1.GetScriptVersionRequest{}))
	malformed(svc.GetScriptVersion(ctx, &productv1.GetScriptVersionRequest{Name: biz.ProductResourceName(testProductID) + "/scriptVersions/bad"}))
	malformed(svc.ListScriptVersions(ctx, &productv1.ListScriptVersionsRequest{Parent: "bad"}))
	malformed(svc.ListScriptVersions(ctx, &productv1.ListScriptVersionsRequest{
		Parent: biz.ProductResourceName(testProductID), Filter: "version > 1",
	}))
	malformed(svc.ListScriptVersions(ctx, &productv1.ListScriptVersionsRequest{
		Parent: biz.ProductResourceName(testProductID), PageToken: "invalid",
	}))
}
