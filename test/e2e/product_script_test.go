//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// scriptGateway 用权限限定的应用身份执行产品脚本用例。创建角色、应用与 AK 后不再使用管理员会话。
type scriptGateway struct {
	g      *gateway
	signer *authn.AKSKSigner
}

func newScriptGateway(t *testing.T) *scriptGateway {
	t.Helper()
	g := newGateway(t)
	_, admin := g.tenantAdmin(t)
	var role iamv1.Role
	admin.call(t, http.MethodPost, "/api/v1/roles", &iamv1.Role{
		Code: "script_editor", DisplayName: "解析脚本测试", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
		Permissions: []string{
			"product:product:create", "product:product:publish", "product:thingModel:publish",
			"product:script:read", "product:script:update", "product:script:run", "product:script:publish", "product:script:revert",
			"product:topicClass:create", "product:topicClass:update",
		},
	}).decode(t, &role)
	var app iamv1.App
	admin.call(t, http.MethodPost, "/api/v1/apps", &iamv1.App{
		DisplayName: "解析脚本应用", Roles: []string{role.GetName()},
	}).decode(t, &app)
	var key iamv1.AccessKey
	admin.call(t, http.MethodPost, "/api/v1/"+app.GetName()+"/accessKeys", &iamv1.AccessKey{}).decode(t, &key)
	signer, err := authn.NewAKSKSigner(key.GetAccessKeyId(), []byte(key.GetSecretAccessKey()), clock.Real())
	require.NoError(t, err)
	return &scriptGateway{g: g, signer: signer}
}

func (s *scriptGateway) call(t *testing.T, method, path string, msg proto.Message) gwReply {
	t.Helper()
	if msg == nil {
		return s.raw(t, method, path, nil)
	}
	body, err := protojson.Marshal(msg)
	require.NoError(t, err)
	return s.raw(t, method, path, body)
}

// raw 对请求的原始 JSON 字节签名，保留未带掩码时显式出现的 false。只在限流且未产生副作用时重新签名重试。
func (s *scriptGateway) raw(t *testing.T, method, path string, body []byte) gwReply {
	t.Helper()
	var reply gwReply
	var callErr error
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		var req *http.Request
		req, callErr = http.NewRequestWithContext(ctx, method, s.g.base+path, bytes.NewReader(body))
		if callErr != nil {
			return true
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if callErr = s.signer.Sign(req); callErr != nil {
			return true
		}
		reply, callErr = gwDo(req)
		return callErr != nil || reply.status != http.StatusTooManyRequests || reply.body.Reason != errorx.ReasonRateLimited
	}, productComputeWait, iamPollInterval, "%s %s 持续限流", method, path)
	require.NoError(t, callErr)
	return reply
}

const scriptRawDecode = `function rawDataToProtocol(bytes) {
  if (bytes.length < 1) { throw new TypeError("private-value"); }
  return { speed: bytes[0] };
}
function transformPayload(topic, bytes) { return { speed: bytes[0] }; }`

func (s *scriptGateway) save(t *testing.T, path, source string) *productv1.ScriptDraft {
	t.Helper()
	var draft productv1.ScriptDraft
	s.call(t, http.MethodPatch, path+"?updateMask=source", &productv1.ScriptDraft{Source: source}).decode(t, &draft)
	require.Equal(t, source, draft.GetSource())
	return &draft
}

func (s *scriptGateway) publish(t *testing.T, path string, draft *productv1.ScriptDraft) *productv1.ScriptVersion {
	t.Helper()
	var v productv1.ScriptVersion
	start := time.Now()
	s.call(t, http.MethodPost, path+":publish", &productv1.PublishScriptDraftRequest{Etag: draft.GetEtag()}).decode(t, &v)
	t.Logf("解析脚本发布 v%d，耗时 %s（含网关与限流等待）", v.GetVersion(), time.Since(start))
	assert.Empty(t, v.GetSource())
	assert.Equal(t, draft.GetSourceSha256(), v.GetSourceSha256())
	assert.True(t, strings.HasPrefix(v.GetCreator(), "app:"))
	return &v
}

func TestProductScriptOverGateway(t *testing.T) {
	s := newScriptGateway(t)
	var p productv1.Product
	s.call(t, http.MethodPost, "/api/v1/products", &productv1.Product{
		DisplayName: "透传水泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, DataFormat: productv1.DataFormat_DATA_FORMAT_RAW,
		Category: productWaterPump,
	}).decode(t, &p)
	product := "/api/v1/" + p.GetName()
	path := product + "/scriptDraft"
	var model productv1.ThingModelVersion
	s.call(t, http.MethodPost, product+"/thingModelDraft:publish", &productv1.PublishThingModelDraftRequest{}).decode(t, &model)
	denied := s.call(t, http.MethodPost, product+":publish", &productv1.PublishProductRequest{})
	require.Equal(t, "PRODUCT_NOT_PUBLISHABLE", denied.body.Reason, denied.raw)
	assert.Contains(t, denied.raw, "script_not_published")
	s.checkLoadErrors(t, path)
	draft := s.save(t, path, scriptRawDecode)
	var run productv1.RunScriptDraftResponse
	req := &productv1.RunScriptDraftRequest{
		ScriptFunction: productv1.ScriptFunction_SCRIPT_FUNCTION_RAW_TO_PROTOCOL, Data: []byte{27}, Etag: draft.GetEtag(),
	}
	s.call(t, http.MethodPost, path+":run", req).decode(t, &run)
	assert.Equal(t, productv1.RunScriptDraftResponse_OUTCOME_OK, run.GetOutcome())
	assert.JSONEq(t, `{"speed":27}`, string(run.GetData()))
	assert.Equal(t, draft.GetSourceSha256(), run.GetSourceSha256())
	req.Data = nil
	s.call(t, http.MethodPost, path+":run", req).decode(t, &run)
	assert.Equal(t, productv1.RunScriptDraftResponse_OUTCOME_EXCEPTION, run.GetOutcome())
	assert.Regexp(t, `[0-9]+:[0-9]+`, run.GetErrorMessage())
	assert.NotContains(t, run.GetErrorMessage(), "private-value")
	v1 := s.publish(t, path, draft)
	require.Equal(t, int64(1), v1.GetVersion())
	s.checkTopic(t, product)
	var published productv1.Product
	s.call(t, http.MethodPost, product+":publish", &productv1.PublishProductRequest{}).decode(t, &published)
	assert.Equal(t, int64(1), published.GetScriptVersion())
	changed := s.save(t, path, scriptRawDecode+"\n// v2")
	assert.Equal(t, int64(2), s.publish(t, path, changed).GetVersion())
	var restored productv1.ScriptDraft
	s.call(t, http.MethodPost, path+":revert", &productv1.RevertScriptDraftRequest{ScriptVersion: v1.GetName()}).decode(t, &restored)
	require.Equal(t, scriptRawDecode, restored.GetSource())
	require.Equal(t, int64(1), restored.GetBaseVersion())
	assert.Equal(t, int64(3), s.publish(t, path, &restored).GetVersion())
}

func (s *scriptGateway) checkLoadErrors(t *testing.T, path string) {
	t.Helper()
	for _, source := range []string{
		"function rawDataToProtocol( {",
		"throw new Error('private-value');\n" + scriptRawDecode,
		"while (true) {}\n" + scriptRawDecode,
	} {
		draft := s.save(t, path, source)
		if strings.HasPrefix(source, "function") {
			var out productv1.RunScriptDraftResponse
			s.call(t, http.MethodPost, path+":run", &productv1.RunScriptDraftRequest{
				ScriptFunction: productv1.ScriptFunction_SCRIPT_FUNCTION_RAW_TO_PROTOCOL, Etag: draft.GetEtag(),
			}).decode(t, &out)
			assert.Equal(t, productv1.RunScriptDraftResponse_OUTCOME_COMPILE_ERROR, out.GetOutcome())
			assert.NotEmpty(t, out.GetErrorMessage())
		}
		denied := s.call(t, http.MethodPost, path+":publish", &productv1.PublishScriptDraftRequest{Etag: draft.GetEtag()})
		require.Equal(t, "PRODUCT_SCRIPT_INVALID", denied.body.Reason, denied.raw)
		assert.Contains(t, denied.raw, "load_failed")
		assert.NotContains(t, denied.raw, "private-value")
	}
}

func (s *scriptGateway) checkTopic(t *testing.T, product string) {
	t.Helper()
	var c productv1.TopicClass
	s.call(t, http.MethodPost, product+"/topicClasses", &productv1.TopicClass{
		Path: "binary", Access: productv1.TopicClass_ACCESS_PUB, ScriptEnabled: true,
	}).decode(t, &c)
	require.True(t, c.GetScriptEnabled())
	endpoint := "/api/v1/" + c.GetName()
	s.raw(t, http.MethodPatch, endpoint, []byte(`{"description":"x","scriptEnabled":false}`)).decode(t, &c)
	require.Equal(t, "x", c.GetDescription())
	assert.True(t, c.GetScriptEnabled())
	stale := &productv1.TopicClass{Etag: c.GetEtag(), Description: "y"}
	s.call(t, http.MethodPatch, endpoint, stale).decode(t, &c)
	assert.Equal(t, "y", c.GetDescription())
	assert.True(t, c.GetScriptEnabled())
	assert.Equal(t, http.StatusConflict, s.call(t, http.MethodPatch, endpoint, stale).status)
	s.call(t, http.MethodPatch, endpoint+"?updateMask=script_enabled", &productv1.TopicClass{
		Etag: c.GetEtag(), ScriptEnabled: false,
	}).decode(t, &c)
	assert.False(t, c.GetScriptEnabled())
	assert.Equal(t, "y", c.GetDescription())
}

// TestProductJSONTopicScript 验证 JSON 产品只实现自定义 Topic 入口时也可发布脚本。
func TestProductJSONTopicScript(t *testing.T) {
	_, api := newGateway(t).tenantAdmin(t)
	p := api.createProduct(t, &productv1.Product{DisplayName: "自定义报文", NodeType: productv1.NodeType_NODE_TYPE_DIRECT})
	const transform = "function transformPayload(topic, bytes) { return { length: bytes.length }; }"
	v := api.publishScript(t, p.GetName(), transform)
	assert.Equal(t, []productv1.ScriptFunction{productv1.ScriptFunction_SCRIPT_FUNCTION_TRANSFORM_PAYLOAD},
		v.GetImplementedFunctions())
	var list productv1.ListScriptVersionsResponse
	api.call(t, http.MethodGet, "/api/v1/"+p.GetName()+"/scriptVersions", nil).decode(t, &list)
	require.Len(t, list.GetScriptVersions(), 1)
	assert.True(t, proto.Equal(v, list.GetScriptVersions()[0]))
	var full productv1.ScriptVersion
	api.call(t, http.MethodGet, "/api/v1/"+v.GetName(), nil).decode(t, &full)
	assert.Equal(t, transform, full.GetSource())
	var c productv1.TopicClass
	api.call(t, http.MethodPost, "/api/v1/"+p.GetName()+"/topicClasses", &productv1.TopicClass{
		Path: "sample", Access: productv1.TopicClass_ACCESS_ALL, ScriptEnabled: true,
	}).decode(t, &c)
	assert.True(t, c.GetScriptEnabled())
}
