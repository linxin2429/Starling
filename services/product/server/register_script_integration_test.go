//go:build integration

package server

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// fakeScript 在真实 gRPC 连接上验证 service 令牌。按用例指定结果，不在 product 中执行任何脚本。
type fakeScript struct {
	scriptv1.UnimplementedInternalServiceServer
	verifier *authn.PrincipalTokenVerifier
	calls    atomic.Int64
	request  atomic.Pointer[scriptv1.RunDraftScriptRequest]
	gate     atomic.Pointer[scriptGate]
}

// scriptGate 让脚本检查停在数据库事务之外，便于确定性地交错其他写操作。
type scriptGate struct {
	started chan struct{}
	resume  chan struct{}
}

func (f *fakeScript) RunDraftScript(ctx context.Context, req *scriptv1.RunDraftScriptRequest,
) (*scriptv1.RunDraftScriptResponse, error) {
	f.calls.Add(1)
	tokens := metadata.ValueFromIncomingContext(ctx, grpcx.HeaderPrincipal)
	if len(tokens) != 1 {
		return nil, status.Error(codes.Unauthenticated, "缺少唯一令牌")
	}
	p, err := f.verifier.VerifyPrincipalToken(ctx, tokens[0])
	if err != nil || p.Type != principal.TypeService || p.ID != "product" || p.TenantID != "" {
		return nil, status.Error(codes.PermissionDenied, "不是 product 服务调用")
	}
	f.request.Store(req)
	if gate := f.gate.Load(); gate != nil {
		select {
		case gate.started <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-gate.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return simulatedScriptResult(req)
}

func simulatedScriptResult(req *scriptv1.RunDraftScriptRequest) (*scriptv1.RunDraftScriptResponse, error) {
	const raw = scriptv1.RunDraftScriptRequest_FUNCTION_RAW_TO_PROTOCOL
	const transform = scriptv1.RunDraftScriptRequest_FUNCTION_TRANSFORM_PAYLOAD
	out := &scriptv1.ScriptOutput{Id: req.GetInput().GetId(), Status: scriptv1.ScriptOutput_STATUS_OK}
	result := &scriptv1.RunDraftScriptResponse{
		Output: out, Duration: durationpb.New(985 * time.Microsecond),
		ImplementedFunctions: []scriptv1.RunDraftScriptRequest_Function{
			raw, scriptv1.RunDraftScriptRequest_FUNCTION_PROTOCOL_TO_RAW, transform,
		},
	}
	switch req.GetSource() {
	case "busy":
		err := errorx.ResourceExhausted("SCRIPT_TENANT_BUSY", "并发已满").WithMetadata("retry_after_ms", "33")
		return nil, grpcx.ToStatus(err, "script.iot", nil, nil).Err()
	case "invalid":
		return nil, grpcx.ToStatus(errorx.InvalidField("source", "非法字段"), "script.iot", nil, nil).Err()
	case "unavailable":
		return nil, status.Error(codes.Unavailable, "池不可用")
	case "exception", "timeout", "compile":
		result.ImplementedFunctions = nil
		out.Status = map[string]scriptv1.ScriptOutput_Status{
			"exception": scriptv1.ScriptOutput_STATUS_EXCEPTION, "timeout": scriptv1.ScriptOutput_STATUS_TIMEOUT,
			"compile": scriptv1.ScriptOutput_STATUS_COMPILE_ERROR,
		}[req.GetSource()]
		out.ErrorMessage = "异常（2:6）"
	case "raw":
		result.ImplementedFunctions = []scriptv1.RunDraftScriptRequest_Function{raw}
	case "transform":
		result.ImplementedFunctions = []scriptv1.RunDraftScriptRequest_Function{transform}
	}
	if out.GetStatus() == scriptv1.ScriptOutput_STATUS_OK {
		if len(req.GetInput().GetData()) == 0 {
			out.Status = scriptv1.ScriptOutput_STATUS_EXCEPTION
			out.ErrorMessage = "不能解码空报文（1:2）"
		} else {
			out.Data = []byte(`{"sample":"private-output"}`)
		}
	}
	return result, nil
}

// scriptFlow 为每个场景创建独立的产品和租户，支持用同一实例交错访问多产品。
type scriptFlow struct {
	*flowEnv
	tenant, pid   uuid.UUID
	parent, draft string
	scripts       productv1.ScriptServiceClient
	topics        productv1.TopicClassServiceClient
	internal      *productclient.Client
}

func newScriptFlow(t *testing.T, f *flowEnv, raw bool) *scriptFlow {
	t.Helper()
	tenant := idgen.New()
	p := &productv1.Product{DisplayName: "脚本水泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: seedWaterPump}
	if raw {
		p.DataFormat = productv1.DataFormat_DATA_FORMAT_RAW
	}
	p, err := f.products.CreateProduct(f.user(t, tenant), &productv1.CreateProductRequest{Product: p})
	require.NoError(t, err)
	return &scriptFlow{
		flowEnv: f, tenant: tenant, pid: productIDOf(t, p), parent: p.GetName(), draft: p.GetName() + "/scriptDraft",
		scripts: productv1.NewScriptServiceClient(f.conn), topics: productv1.NewTopicClassServiceClient(f.conn),
		internal: f.downstream(t, f.script),
	}
}

func (s *scriptFlow) save(t *testing.T, source string) *productv1.ScriptDraft {
	t.Helper()
	d, err := s.scripts.UpdateScriptDraft(s.user(t, s.tenant), &productv1.UpdateScriptDraftRequest{
		ScriptDraft: &productv1.ScriptDraft{Name: s.draft, Source: source},
		UpdateMask:  &fieldmaskpb.FieldMask{Paths: []string{"source"}},
	})
	require.NoError(t, err)
	assert.Equal(t, source, d.GetSource())
	assert.Equal(t, biz.ScriptDigest(source), d.GetSourceSha256())
	return d
}

func (s *scriptFlow) publish(t *testing.T) *productv1.ScriptVersion {
	t.Helper()
	v, err := s.scripts.PublishScriptDraft(s.user(t, s.tenant), &productv1.PublishScriptDraftRequest{
		Name: s.draft, Description: "版本说明",
	})
	require.NoError(t, err)
	assert.Empty(t, v.GetSource())
	assert.Equal(t, "版本说明", v.GetDescription())
	return v
}

func (s *scriptFlow) bytes(t *testing.T) int64 {
	t.Helper()
	var n int64
	s.scalar(t, &n, "SELECT tsl_bytes FROM product_tenant_usage WHERE tenant_id = $1", s.tenant)
	return n
}

func (s *scriptFlow) count(t *testing.T, subject string) int {
	t.Helper()
	var n int
	s.scalar(t, &n, "SELECT count(*) FROM mq_outbox WHERE subject = $1 AND tenant_id = $2", subject, s.tenant)
	return n
}

// TestScriptLifecycle 验证最大长度源码的原样往返，含非 ASCII 字符和 CRLF。发布检查的空输入抛出异常，
// implemented_functions 仍然决定发布结果；先前的草稿与版本都逐字节计费。
func TestScriptLifecycle(t *testing.T) {
	s := newScriptFlow(t, newFlowEnv(t), true)
	ctx := s.user(t, s.tenant)
	original := s.bytes(t)
	got := &productv1.GetScriptDraftRequest{Name: s.draft}
	d, err := s.scripts.GetScriptDraft(ctx, got)
	require.NoError(t, err)
	assert.Empty(t, d.GetSource())
	assert.Equal(t, biz.ScriptDigest(""), d.GetSourceSha256())
	assert.Nil(t, d.GetUpdateTime())
	assert.False(t, d.GetChanged())
	assert.Equal(t, `"1"`, d.GetEtag())
	const suffix = "\r\n// 设备脚本 private-source\r\n"
	source := strings.Repeat(" ", 131072-len(suffix)) + suffix
	d = s.save(t, source)
	assert.Equal(t, `"2"`, d.GetEtag())
	assert.True(t, d.GetChanged())
	assert.NotNil(t, d.GetUpdateTime())
	assert.Equal(t, original+131072, s.bytes(t))
	unchanged, err := s.scripts.UpdateScriptDraft(ctx, &productv1.UpdateScriptDraftRequest{
		ScriptDraft: &productv1.ScriptDraft{Name: s.draft, Etag: d.GetEtag()},
	})
	require.NoError(t, err)
	assert.True(t, proto.Equal(d, unchanged))
	s.runAndAudit(t, d)
	v := s.publish(t)
	assert.Equal(t, int64(1), v.GetVersion())
	assert.Equal(t, d.GetSourceSha256(), v.GetSourceSha256())
	assert.Len(t, v.GetImplementedFunctions(), 3)
	assert.NotEmpty(t, v.GetCreator())
	assert.Equal(t, original+2*131072, s.bytes(t))
	check := s.runner.request.Load()
	assert.Empty(t, check.GetInput().GetData())
	assert.Equal(t, scriptv1.RunDraftScriptRequest_FUNCTION_RAW_TO_PROTOCOL, check.GetScriptFunction())
	saved, err := s.scripts.GetScriptVersion(ctx, &productv1.GetScriptVersionRequest{Name: v.GetName()})
	require.NoError(t, err)
	require.Equal(t, source, saved.GetSource())
	after, err := s.scripts.GetScriptDraft(ctx, got)
	require.NoError(t, err)
	assert.False(t, after.GetChanged())
	assert.Equal(t, int64(1), after.GetBaseVersion())
	assert.Equal(t, `"3"`, after.GetEtag())
	_, err = s.scripts.PublishScriptDraft(ctx, &productv1.PublishScriptDraftRequest{Name: s.draft})
	assert.Equal(t, "PRODUCT_SCRIPT_UNCHANGED", reasonOf(err))
	assert.Equal(t, "1", metaOf(err)["version"])
	_, err = s.scripts.PublishScriptDraft(ctx, &productv1.PublishScriptDraftRequest{Name: s.draft, Etag: d.GetEtag()})
	assert.Equal(t, "CONFLICT", reasonOf(err))
	assert.Equal(t, int64(2), s.runner.calls.Load())
	s.history(t, v, source)
}

func (s *scriptFlow) runAndAudit(t *testing.T, d *productv1.ScriptDraft) {
	t.Helper()
	ctx := s.as(t, &principal.Principal{
		ID: "ci", Type: principal.TypeApp, TenantID: s.tenant.String(),
		Roles: []string{"product_admin"}, Scopes: []string{"product:script:run"},
	})
	run, err := s.scripts.RunScriptDraft(ctx, &productv1.RunScriptDraftRequest{
		Name:           s.draft,
		ScriptFunction: productv1.ScriptFunction_SCRIPT_FUNCTION_TRANSFORM_PAYLOAD, Topic: "/some/topic",
		Data: []byte("private-input"), Etag: d.GetEtag(),
	})
	require.NoError(t, err)
	assert.Equal(t, productv1.RunScriptDraftResponse_OUTCOME_OK, run.GetOutcome())
	assert.Equal(t, 985*time.Microsecond, run.GetDuration().AsDuration())
	assert.Equal(t, d.GetSourceSha256(), run.GetSourceSha256())
	assert.JSONEq(t, `{"sample":"private-output"}`, string(run.GetData()))
	req := s.runner.request.Load()
	assert.Equal(t, s.tenant.String(), req.GetTenantId())
	assert.Equal(t, s.pid.String(), req.GetProductId())
	assert.Equal(t, scriptv1.RunDraftScriptRequest_FUNCTION_TRANSFORM_PAYLOAD, req.GetScriptFunction())
	assert.Equal(t, "/some/topic", req.GetInput().GetTopic())
	assert.Equal(t, "private-input", string(req.GetInput().GetData()))
	assert.Equal(t, d.GetSource(), req.GetSource())
	var payload []byte
	s.scalar(t, &payload, `SELECT payload FROM mq_outbox
 WHERE tenant_id=$1 AND subject='audit.product.script_draft.executed'`, s.tenant)
	var audit eventv1.AuditRecord
	require.NoError(t, proto.Unmarshal(payload, &audit))
	assert.Equal(t, "product.iot/ScriptDraft", audit.GetResourceType())
	assert.Equal(t, s.draft, audit.GetResourceName())
	assert.Len(t, audit.GetNewValue().GetFields(), 3)
	assert.Contains(t, string(payload), d.GetSourceSha256())
	assert.NotContains(t, string(payload), "private-")
}

func (s *scriptFlow) history(t *testing.T, v1 *productv1.ScriptVersion, source string) {
	t.Helper()
	ctx := s.user(t, s.tenant)
	s.save(t, "raw")
	v2 := s.publish(t)
	require.Equal(t, int64(2), v2.GetVersion())
	old, err := s.internal.ResolveProductScript(t.Context(), s.tenant, s.pid, 1)
	require.NoError(t, err)
	assert.Equal(t, source, old.GetSource())
	assert.Equal(t, v1.GetSourceSha256(), old.GetSourceSha256())
	d, err := s.scripts.RevertScriptDraft(ctx, &productv1.RevertScriptDraftRequest{Name: s.draft, ScriptVersion: v1.GetName()})
	require.NoError(t, err)
	assert.Equal(t, int64(1), d.GetBaseVersion())
	assert.Equal(t, source, d.GetSource())
	assert.True(t, d.GetChanged())
	v3 := s.publish(t)
	assert.Equal(t, int64(3), v3.GetVersion())
	assert.Equal(t, v1.GetSourceSha256(), v3.GetSourceSha256())
	q := &productv1.ListScriptVersionsRequest{Parent: s.parent, PageSize: 1, Filter: "version >= 2"}
	page, err := s.scripts.ListScriptVersions(ctx, q)
	require.NoError(t, err)
	require.Len(t, page.GetScriptVersions(), 1)
	assert.True(t, proto.Equal(v3, page.GetScriptVersions()[0]))
	require.NotEmpty(t, page.GetNextPageToken())
	q.PageToken = page.GetNextPageToken()
	page, err = s.scripts.ListScriptVersions(ctx, q)
	require.NoError(t, err)
	require.Len(t, page.GetScriptVersions(), 1)
	assert.True(t, proto.Equal(v2, page.GetScriptVersions()[0]))
	assert.Empty(t, page.GetNextPageToken())
	assert.Equal(t, 3, s.count(t, "audit.product.script_version.published"))
	assert.Equal(t, 1, s.count(t, "audit.product.script_draft.reverted"))
	assert.Equal(t, 2, s.count(t, "audit.product.script_draft.updated"))
	assert.Equal(t, 4, s.count(t, "dom.product.product.changed"))
	var leaks int
	s.scalar(t, &leaks, `SELECT count(*) FROM mq_outbox
 WHERE tenant_id=$1 AND position(convert_to('private-', 'UTF8') in payload)>0`, s.tenant)
	assert.Zero(t, leaks, "审计与领域事件中不含源码、输入或输出")
	var payload []byte
	s.scalar(t, &payload, `SELECT payload FROM mq_outbox WHERE tenant_id=$1 AND subject='dom.product.product.changed'
 ORDER BY created_at DESC,id DESC LIMIT 1`, s.tenant)
	var evt eventv1.DomainEvent
	require.NoError(t, proto.Unmarshal(payload, &evt))
	var changed productv1.ProductChangedPayload
	require.NoError(t, evt.GetPayload().UnmarshalTo(&changed))
	assert.Equal(t, productv1.ProductChangedPayload_CHANGE_SCRIPT_PUBLISHED, changed.GetChange())
	assert.Equal(t, int64(4), changed.GetRevision())
	s.save(t, "")
	assert.Equal(t, 3, s.count(t, "audit.product.script_draft.updated"))
}

// TestScriptCheckFailures 覆盖状态与错误映射。池不可用时不写入脚本版本，草稿读写与就绪检查不受影响。
func TestScriptCheckFailures(t *testing.T) {
	s := newScriptFlow(t, newFlowEnv(t), true)

	tests := []struct {
		source, reason, rule string
		outcome              productv1.RunScriptDraftResponse_Outcome
	}{
		{"", "PRODUCT_SCRIPT_INVALID", "empty_source", 0},
		{"compile", "PRODUCT_SCRIPT_INVALID", "load_failed", productv1.RunScriptDraftResponse_OUTCOME_COMPILE_ERROR},
		{"exception", "PRODUCT_SCRIPT_INVALID", "load_failed", productv1.RunScriptDraftResponse_OUTCOME_EXCEPTION},
		{"timeout", "PRODUCT_SCRIPT_INVALID", "load_failed", productv1.RunScriptDraftResponse_OUTCOME_TIMEOUT},
		{"transform", "PRODUCT_SCRIPT_INVALID", "function_required", productv1.RunScriptDraftResponse_OUTCOME_OK},
		{"busy", "RATE_LIMITED", "", 0},
		{"invalid", "INTERNAL", "", 0},
		{"unavailable", "UNAVAILABLE", "", 0},
	}
	for _, tc := range tests {
		t.Run("source_"+tc.source, func(t *testing.T) {
			ctx := s.user(t, s.tenant)
			d := s.save(t, tc.source)
			before := s.bytes(t)
			run, err := s.scripts.RunScriptDraft(ctx, &productv1.RunScriptDraftRequest{
				Name: s.draft, ScriptFunction: productv1.ScriptFunction_SCRIPT_FUNCTION_RAW_TO_PROTOCOL, Data: []byte("input"),
			})
			if tc.outcome == 0 {
				require.Equal(t, tc.reason, reasonOf(err))
				assert.Nil(t, run)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.outcome, run.GetOutcome())
			}
			_, err = s.scripts.PublishScriptDraft(ctx, &productv1.PublishScriptDraftRequest{Name: s.draft, Etag: d.GetEtag()})
			require.Equal(t, tc.reason, reasonOf(err))
			meta := metaOf(err)
			assert.Equal(t, tc.rule, meta["rule"])
			if tc.rule == "load_failed" {
				assert.Equal(t, "异常（2:6）", meta["detail"])
			}
			if tc.rule == "function_required" {
				assert.Equal(t, "rawDataToProtocol", meta["function"])
				assert.Equal(t, "data_format", meta["required_by"])
			}
			if tc.reason == "RATE_LIMITED" {
				assert.Equal(t, "33", meta["retry_after_ms"])
			}
			assert.Equal(t, before, s.bytes(t))
		})
	}
	code, _ := s.adminGet(t, "/readyz")
	assert.Equal(t, 200, code)
	assert.Equal(t, 0, s.count(t, "audit.product.script_version.published"))
	assert.Equal(t, 4, s.count(t, "audit.product.script_draft.executed"))
	assert.Equal(t, 1, s.count(t, "dom.product.product.changed"))
	_, metrics := s.adminGet(t, "/metrics")
	assert.Contains(t, metrics, `iot_product_script_publishes_total{result="invalid"} 5`)
	assert.Contains(t, metrics, `iot_product_script_publishes_total{result="unavailable"} 1`)
	assert.NotContains(t, metrics, "private-")
	s.save(t, "raw")
	s.publish(t)
}

// TestScriptIsolation 检查已删除产品与跨租户、跨产品的隔离。
func TestScriptIsolation(t *testing.T) {
	s := newScriptFlow(t, newFlowEnv(t), false)
	ctx, other := s.user(t, s.tenant), s.user(t, idgen.New())
	_, err := s.internal.ResolveProductScript(t.Context(), s.tenant, s.pid, 1)
	assert.Equal(t, "PRODUCT_SCRIPT_NOT_FOUND", errorx.ReasonOf(err))
	s.save(t, "transform")
	v := s.publish(t)
	_, err = s.internal.ResolveProductScript(t.Context(), idgen.New(), s.pid, 1)
	assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
	_, err = s.internal.ResolveProductScript(t.Context(), s.tenant, s.pid, 2)
	assert.Equal(t, "PRODUCT_SCRIPT_NOT_FOUND", errorx.ReasonOf(err))
	before := s.runner.calls.Load()
	hidden := func(_ any, err error) { t.Helper(); assert.Equal(t, "PRODUCT_NOT_FOUND", reasonOf(err)) }
	hidden(s.scripts.GetScriptDraft(other, &productv1.GetScriptDraftRequest{Name: s.draft}))
	hidden(s.scripts.UpdateScriptDraft(other, &productv1.UpdateScriptDraftRequest{
		ScriptDraft: &productv1.ScriptDraft{Name: s.draft, Source: "hidden"},
	}))
	hidden(s.scripts.RunScriptDraft(other, &productv1.RunScriptDraftRequest{
		Name: s.draft, ScriptFunction: productv1.ScriptFunction_SCRIPT_FUNCTION_RAW_TO_PROTOCOL,
	}))
	hidden(s.scripts.PublishScriptDraft(other, &productv1.PublishScriptDraftRequest{Name: s.draft}))
	hidden(s.scripts.RevertScriptDraft(other, &productv1.RevertScriptDraftRequest{Name: s.draft, ScriptVersion: v.GetName()}))
	hidden(s.scripts.GetScriptVersion(other, &productv1.GetScriptVersionRequest{Name: v.GetName()}))
	hidden(s.scripts.ListScriptVersions(other, &productv1.ListScriptVersionsRequest{Parent: s.parent}))
	assert.Equal(t, before, s.runner.calls.Load())
	sibling, err := s.products.CreateProduct(ctx, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "兄弟产品", NodeType: productv1.NodeType_NODE_TYPE_DIRECT,
	}})
	require.NoError(t, err)
	_, err = s.scripts.RevertScriptDraft(ctx, &productv1.RevertScriptDraftRequest{
		Name: sibling.GetName() + "/scriptDraft", ScriptVersion: v.GetName(),
	})
	assert.Equal(t, "PRODUCT_SCRIPT_NOT_FOUND", reasonOf(err))
	_, err = s.scripts.GetScriptVersion(ctx, &productv1.GetScriptVersionRequest{
		Name: strings.Replace(v.GetName(), s.parent, sibling.GetName(), 1),
	})
	assert.Equal(t, "PRODUCT_SCRIPT_NOT_FOUND", reasonOf(err))
	size := s.bytes(t)
	_, err = s.products.DeleteProduct(ctx, &productv1.DeleteProductRequest{Name: s.parent})
	require.NoError(t, err)
	assert.Equal(t, size, s.bytes(t))
	_, err = s.internal.ResolveProductScript(t.Context(), s.tenant, s.pid, 1)
	assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
	hidden(s.scripts.GetScriptVersion(ctx, &productv1.GetScriptVersionRequest{Name: v.GetName()}))
}

// TestScriptCorruption 通过管理员模拟损坏。调试和北向读取拒绝错误摘要，script 回源原样返回。
func TestScriptCorruption(t *testing.T) {
	s := newScriptFlow(t, newFlowEnv(t), false)
	ctx := s.user(t, s.tenant)
	source := "transform"
	d := s.save(t, source)
	v := s.publish(t)
	exec := func(sql string) { t.Helper(); _, err := s.admin.Exec(t.Context(), sql, s.pid); require.NoError(t, err) }
	damaged := func(_ any, err error) {
		t.Helper()
		require.Equal(t, errorx.CodeInternal, codeOf(err))
		assert.Equal(t, "data_corrupted", metaOf(err)["cause"])
		assert.Equal(t, s.pid.String(), metaOf(err)["product_id"])
	}
	exec(`UPDATE product_script_draft SET source_sha256=repeat('0',64) WHERE product_id=$1`)
	damaged(s.scripts.GetScriptDraft(ctx, &productv1.GetScriptDraftRequest{Name: s.draft}))
	damaged(s.scripts.PublishScriptDraft(ctx, &productv1.PublishScriptDraftRequest{Name: s.draft}))
	damaged(s.scripts.RunScriptDraft(ctx, &productv1.RunScriptDraftRequest{
		Name: s.draft, ScriptFunction: productv1.ScriptFunction_SCRIPT_FUNCTION_RAW_TO_PROTOCOL,
	}))
	damaged(s.products.CopyProduct(ctx, &productv1.CopyProductRequest{Name: s.parent, DisplayName: "损坏副本"}))
	assert.Equal(t, int64(1), s.runner.calls.Load())
	repaired := s.save(t, source)
	assert.Equal(t, d.GetSourceSha256(), repaired.GetSourceSha256())
	assert.False(t, repaired.GetChanged())
	exec(`UPDATE product_script_version SET source_sha256=repeat('0',64) WHERE product_id=$1`)
	damaged(s.scripts.GetScriptVersion(ctx, &productv1.GetScriptVersionRequest{Name: v.GetName()}))
	damaged(s.scripts.RevertScriptDraft(ctx, &productv1.RevertScriptDraftRequest{Name: s.draft, ScriptVersion: v.GetName()}))
	raw, err := s.internal.ResolveProductScript(t.Context(), s.tenant, s.pid, 1)
	require.NoError(t, err)
	assert.Equal(t, source, raw.GetSource())
	assert.Equal(t, strings.Repeat("0", 64), raw.GetSourceSha256())
	changed, err := s.scripts.GetScriptDraft(ctx, &productv1.GetScriptDraftRequest{Name: s.draft})
	require.NoError(t, err)
	assert.True(t, changed.GetChanged())
	fixed := s.publish(t)
	require.Equal(t, int64(2), fixed.GetVersion())
	for _, sql := range []string{
		`UPDATE product SET access_config='{"authTypes":false}' WHERE id=$1`,
		`UPDATE product SET access_config='{}',runtime_config='{"offlineDebounce":[]}' WHERE id=$1`,
	} {
		exec(sql)
		raw, err = s.internal.ResolveProductScript(t.Context(), s.tenant, s.pid, 2)
		require.NoError(t, err)
		assert.Equal(t, source, raw.GetSource())
		assert.Equal(t, fixed.GetSourceSha256(), raw.GetSourceSha256())
	}
	exec("DELETE FROM product_script_version WHERE product_id=$1 AND version=2")
	_, err = s.internal.ResolveProductScript(t.Context(), s.tenant, s.pid, 2)
	assert.Equal(t, "PRODUCT_SCRIPT_NOT_FOUND", errorx.ReasonOf(err))
}

// TestScriptTopicBinding 验证合并后的权限与开关，透传产品发布的先决条件以及复制时的基线和用量。
func TestScriptTopicBinding(t *testing.T) {
	s := newScriptFlow(t, newFlowEnv(t), true)
	ctx := s.user(t, s.tenant)
	model := productv1.NewThingModelServiceClient(s.conn)
	_, err := model.PublishThingModelDraft(ctx, &productv1.PublishThingModelDraftRequest{Name: s.parent + "/thingModelDraft"})
	require.NoError(t, err)
	_, err = s.products.PublishProduct(ctx, &productv1.PublishProductRequest{Name: s.parent})
	assert.Equal(t, "script_not_published", metaOf(err)["rule"])
	create := func(access productv1.TopicClass_Access) (*productv1.TopicClass, error) {
		return s.topics.CreateTopicClass(ctx, &productv1.CreateTopicClassRequest{
			Parent:     s.parent,
			TopicClass: &productv1.TopicClass{Path: "sample", Access: access, ScriptEnabled: true},
		})
	}
	_, err = create(productv1.TopicClass_ACCESS_SUB)
	assert.Equal(t, "script_requires_publish", metaOf(err)["rule"])
	_, err = create(productv1.TopicClass_ACCESS_ALL)
	assert.Equal(t, "PRODUCT_SCRIPT_REQUIRED", reasonOf(err))
	s.save(t, "raw")
	s.publish(t)
	_, err = create(productv1.TopicClass_ACCESS_PUB)
	assert.Equal(t, "PRODUCT_SCRIPT_REQUIRED", reasonOf(err))
	assert.Equal(t, "transformPayload", metaOf(err)["function"])
	s.save(t, "all")
	s.publish(t)
	c, err := create(productv1.TopicClass_ACCESS_ALL)
	require.NoError(t, err)
	assert.True(t, c.GetScriptEnabled())
	update := &productv1.UpdateTopicClassRequest{TopicClass: &productv1.TopicClass{
		Name: c.GetName(), Access: productv1.TopicClass_ACCESS_SUB,
	}}
	_, err = s.topics.UpdateTopicClass(ctx, update)
	assert.Equal(t, "TOPIC_CLASS_INVALID", reasonOf(err))
	assert.Equal(t, "script_requires_publish", metaOf(err)["rule"])
	update.TopicClass = &productv1.TopicClass{Name: c.GetName(), Description: "上行"}
	c, err = s.topics.UpdateTopicClass(ctx, update)
	require.NoError(t, err)
	assert.True(t, c.GetScriptEnabled())
	s.save(t, "raw")
	_, err = s.scripts.PublishScriptDraft(ctx, &productv1.PublishScriptDraftRequest{Name: s.draft})
	assert.Equal(t, "transformPayload", metaOf(err)["function"])
	assert.Equal(t, "topic_class", metaOf(err)["required_by"])
	p, err := s.products.PublishProduct(ctx, &productv1.PublishProductRequest{Name: s.parent})
	require.NoError(t, err)
	assert.Equal(t, int64(2), p.GetScriptVersion())
	cfg, err := s.downstream(t, s.device).ResolveProductConfig(t.Context(), productclient.ByID(s.tenant, s.pid))
	require.NoError(t, err)
	assert.Equal(t, int64(2), cfg.GetScriptVersion())
	require.Len(t, cfg.GetTopicClasses(), 1)
	assert.True(t, cfg.GetTopicClasses()[0].GetScriptEnabled())
	s.copyWithDraft(t)
	update.TopicClass = &productv1.TopicClass{Name: c.GetName(), Etag: c.GetEtag()}
	update.UpdateMask = &fieldmaskpb.FieldMask{Paths: []string{"script_enabled"}}
	c, err = s.topics.UpdateTopicClass(ctx, update)
	require.NoError(t, err)
	assert.False(t, c.GetScriptEnabled())
	assert.Equal(t, int64(3), s.publish(t).GetVersion())
}

func (s *scriptFlow) copyWithDraft(t *testing.T) {
	t.Helper()
	ctx := s.user(t, s.tenant)
	old := s.bytes(t)
	p, err := s.products.CopyProduct(ctx, &productv1.CopyProductRequest{Name: s.parent, DisplayName: "副本"})
	require.NoError(t, err)
	assert.Zero(t, p.GetScriptVersion())
	copied, err := s.scripts.GetScriptDraft(ctx, &productv1.GetScriptDraftRequest{Name: p.GetName() + "/scriptDraft"})
	require.NoError(t, err)
	assert.Equal(t, "raw", copied.GetSource(), "复制未发布的草稿")
	assert.Zero(t, copied.GetBaseVersion())
	assert.True(t, copied.GetChanged())
	assert.Equal(t, `"2"`, copied.GetEtag())
	versions, err := s.scripts.ListScriptVersions(ctx, &productv1.ListScriptVersionsRequest{Parent: p.GetName()})
	require.NoError(t, err)
	assert.Empty(t, versions.GetScriptVersions())
	classes, err := s.topics.ListTopicClasses(ctx, &productv1.ListTopicClassesRequest{Parent: p.GetName()})
	require.NoError(t, err)
	require.Len(t, classes.GetTopicClasses(), 1)
	assert.False(t, classes.GetTopicClasses()[0].GetScriptEnabled())
	var docBytes int64
	s.scalar(t, &docBytes, "SELECT octet_length(content) FROM product_tsl_draft WHERE product_id=$1", s.pid)
	assert.Equal(t, old+docBytes+biz.ProductOverheadBytes+3, s.bytes(t))
}

// interleave 在全部发布请求都已读完草稿并进入外部调用时执行 change；否则达不到屏障，测试超时失败。
func (s *scriptFlow) interleave(t *testing.T, n int, change func()) []error {
	t.Helper()
	ctx, cancel := context.WithTimeout(s.user(t, s.tenant), 8*time.Second)
	defer cancel()
	gate := &scriptGate{started: make(chan struct{}, n), resume: make(chan struct{})}
	s.runner.gate.Store(gate)
	release := sync.OnceFunc(func() { s.runner.gate.Store(nil); close(gate.resume) })
	var wg sync.WaitGroup
	defer wg.Wait()
	defer release()
	outcomes := make([]error, n)
	for i := range n {
		wg.Go(func() {
			_, outcomes[i] = s.scripts.PublishScriptDraft(ctx, &productv1.PublishScriptDraftRequest{Name: s.draft})
		})
	}
	for range n {
		select {
		case <-gate.started:
		case <-ctx.Done():
			t.Fatal("脚本检查未按期到达屏障")
		}
	}
	if change != nil {
		change()
	}
	release()
	wg.Wait()
	return outcomes
}

func assertOneConflict(t *testing.T, errs []error) {
	t.Helper()
	reasons := make([]string, len(errs))
	for i, err := range errs {
		if err != nil {
			reasons[i] = reasonOf(err)
		}
	}
	assert.ElementsMatch(t, []string{"", "CONFLICT"}, reasons)
}

// TestScriptRaces 从同一个虚拟草稿开始并发写入，随后确定性交错发布与其他变更。
func TestScriptRaces(t *testing.T) {
	s := newScriptFlow(t, newFlowEnv(t), true)
	ctx := s.user(t, s.tenant)
	var wg sync.WaitGroup
	var errs [2]error
	for i, source := range []string{"first", "second"} {
		wg.Go(func() {
			_, errs[i] = s.scripts.UpdateScriptDraft(ctx, &productv1.UpdateScriptDraftRequest{
				ScriptDraft: &productv1.ScriptDraft{Name: s.draft, Source: source, Etag: `"1"`},
			})
		})
	}
	wg.Wait()
	assertOneConflict(t, errs[:])
	assert.Equal(t, 1, s.count(t, "audit.product.script_draft.updated"))
	for _, src := range []string{"v1", "v2", "v3"} {
		s.save(t, src)
		results := s.interleave(t, 2, nil)
		assertOneConflict(t, results)
	}
	versions, err := s.scripts.ListScriptVersions(ctx, &productv1.ListScriptVersionsRequest{Parent: s.parent})
	require.NoError(t, err)
	require.Len(t, versions.GetScriptVersions(), 3)
	for i, v := range versions.GetScriptVersions() {
		assert.Equal(t, int64(3-i), v.GetVersion())
	}
	s.save(t, "new")
	results := s.interleave(t, 1, func() { s.save(t, "raw") })
	require.Equal(t, "CONFLICT", reasonOf(results[0]))
	results = s.interleave(t, 1, func() {
		_, err := s.topics.CreateTopicClass(ctx, &productv1.CreateTopicClassRequest{
			Parent:     s.parent,
			TopicClass: &productv1.TopicClass{Path: "custom", Access: productv1.TopicClass_ACCESS_PUB, ScriptEnabled: true},
		})
		require.NoError(t, err)
	})
	require.Equal(t, "PRODUCT_SCRIPT_INVALID", reasonOf(results[0]))
	assert.Equal(t, "transformPayload", metaOf(results[0])["function"])
	assert.Equal(t, 3, s.count(t, "audit.product.script_version.published"))
	s.deleteDuringCheck(t)
}

// deleteDuringCheck 交错物模型、Topic 类、脚本发布与产品删除，检查生效顺序与库侧死锁计数。
func (s *scriptFlow) deleteDuringCheck(t *testing.T) {
	t.Helper()
	ctx := s.user(t, s.tenant)
	tms := productv1.NewThingModelServiceClient(s.conn)
	var writes [3]error
	result := s.interleave(t, 1, func() {
		var wg sync.WaitGroup
		wg.Go(func() {
			_, writes[0] = tms.PublishThingModelDraft(ctx, &productv1.PublishThingModelDraftRequest{Name: s.parent + "/thingModelDraft"})
		})
		wg.Go(func() {
			_, writes[1] = s.topics.CreateTopicClass(ctx, &productv1.CreateTopicClassRequest{
				Parent:     s.parent,
				TopicClass: &productv1.TopicClass{Path: "other", Access: productv1.TopicClass_ACCESS_PUB},
			})
		})
		wg.Go(func() { _, writes[2] = s.products.DeleteProduct(ctx, &productv1.DeleteProductRequest{Name: s.parent}) })
		wg.Wait()
	})
	require.NoError(t, writes[2])
	for _, err := range writes[:2] {
		if err != nil {
			assert.Equal(t, "PRODUCT_NOT_FOUND", reasonOf(err))
		}
	}
	assert.Equal(t, "PRODUCT_NOT_FOUND", reasonOf(result[0]))
	var deadlocks int
	s.scalar(t, &deadlocks, "SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()")
	assert.Zero(t, deadlocks)
}

// TestScriptRollback 在发布和草稿写入的末尾触发用量超限，验证数据、事件和审计一起回滚。
func TestScriptRollback(t *testing.T) {
	s := newScriptFlow(t, newFlowEnv(t), false)
	ctx := s.user(t, s.tenant)
	first := s.save(t, "transform")
	limit := s.cfg.Quota.TSLBytesPerTenant
	_, err := s.admin.Exec(t.Context(), "UPDATE product_tenant_usage SET tsl_bytes=$1 WHERE tenant_id=$2", limit, s.tenant)
	require.NoError(t, err)
	_, err = s.scripts.UpdateScriptDraft(ctx, &productv1.UpdateScriptDraftRequest{
		ScriptDraft: &productv1.ScriptDraft{Name: s.draft, Source: "one byte longer"},
	})
	require.Equal(t, "QUOTA_EXCEEDED", reasonOf(err))
	_, err = s.scripts.PublishScriptDraft(ctx, &productv1.PublishScriptDraftRequest{Name: s.draft})
	require.Equal(t, "QUOTA_EXCEEDED", reasonOf(err))
	assert.Equal(t, biz.QuotaTSLBytesPerTenant, metaOf(err)["quota"])
	d, err := s.scripts.GetScriptDraft(ctx, &productv1.GetScriptDraftRequest{Name: s.draft})
	require.NoError(t, err)
	assert.True(t, proto.Equal(first, d))
	assert.Equal(t, 1, s.count(t, "audit.product.script_draft.updated"))
	assert.Equal(t, 0, s.count(t, "audit.product.script_version.published"))
	assert.Equal(t, 1, s.count(t, "dom.product.product.changed"))
	versions, err := s.scripts.ListScriptVersions(ctx, &productv1.ListScriptVersionsRequest{Parent: s.parent})
	require.NoError(t, err)
	assert.Empty(t, versions.GetScriptVersions())
	assert.Equal(t, limit, s.bytes(t))
	_, err = s.admin.Exec(t.Context(), `ALTER TABLE mq_outbox ADD CONSTRAINT fail_run_audit
 CHECK(subject <> 'audit.product.script_draft.executed')`)
	require.NoError(t, err)
	result, err := s.scripts.RunScriptDraft(ctx, &productv1.RunScriptDraftRequest{
		Name:           s.draft,
		ScriptFunction: productv1.ScriptFunction_SCRIPT_FUNCTION_RAW_TO_PROTOCOL, Data: []byte("private-input"),
	})
	assert.Equal(t, "UNAVAILABLE", reasonOf(err))
	assert.Nil(t, result)
}
