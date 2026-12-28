package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/buildinfo"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

// docsWire 返回只含文档钩子所需依赖的装配上下文。
func docsWire(t *testing.T, enabled bool) *wireCtx {
	t.Helper()
	cfg := conf.DefaultConfig()
	cfg.Features.APIDocs = enabled
	return &wireCtx{
		cfg: &cfg, routes: gatewayRoutes(t),
		errors: httpx.ErrorWriter{Catalog: errorx.NewCatalog(), Domain: conf.Name + ".iot"},
	}
}

// apiDoc 是合并文档中测试关心的部分。
type apiDoc struct {
	Info  map[string]string       `json:"info"`
	Tags  []struct{ Name string } `json:"tags"`
	Paths map[string]map[string]struct {
		OperationID string                `json:"operationId"`
		Security    []map[string][]string `json:"security"`
		Responses   map[string]json.RawMessage
		Parameters  []struct {
			Name string `json:"name"`
			In   string `json:"in"`
		} `json:"parameters"`
	} `json:"paths"`
	Definitions map[string]json.RawMessage `json:"definitions"`
}

// TestRegisterDocs 以内嵌的真实生成文档与后端登记表合并（设计第 8.7 节、第 18 节 T5 验收：合并结果只含已登记路由）。
func TestRegisterDocs(t *testing.T) {
	t.Parallel()
	w := docsWire(t, true)
	comps, err := registerDocs(w)
	require.NoError(t, err)
	assert.Empty(t, comps)
	require.NotNil(t, w.stages.docs)
	mux := http.NewServeMux()
	require.NoError(t, w.stages.docs(mux))

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, service.OpenAPIPath, http.NoBody))
	require.Equal(t, http.StatusOK, rec.Code)
	raw := rec.Body.String()
	var doc apiDoc
	require.NoError(t, json.Unmarshal([]byte(raw), &doc))

	assert.Equal(t, map[string]string{"title": docsTitle, "version": buildinfo.Get().Version}, doc.Info)
	tags := make([]string, 0, len(doc.Tags))
	for _, tg := range doc.Tags {
		tags = append(tags, tg.Name)
	}
	assert.Equal(t, []string{
		"AuthService", "AccountService", "TenantService", "SecurityPolicyService", "UserService", "SessionService",
		"DepartmentService", "RoleService", "MenuService", "AppService", "AuditService",
		"CategoryService", "ProductService", "ThingModelService", "TopicClassService", "ScriptService",
		"DeviceService", "DeviceGroupService", "DeviceImportTaskService", "DeviceExportTaskService",
		"DeviceCertificateService", "DeviceSessionService", "ProcessorScriptCircuitService",
		"PropertyService", "DeviceLogService", "MessageTraceService", "DlqMessageService", "DlqReplayTaskService",
		"AnalysisService", "RollupPolicyService", "DataExportTaskService",
		"CommandService", "BroadcastService", "CommandScriptCircuitService",
		"RuleService", "SinkService", "SubscriptionService",
		"AlarmTemplateService", "AlarmPolicyService", "AlarmSilenceService", "OnCallGroupService",
		"AlarmService", "AlarmExportTaskService",
		"ChannelService", "ContactService", "TemplateService", "RouteService", "AnnouncementService",
		"NotificationService", "PreferenceService", "InboxService", "MyAnnouncementService",
	}, tags, "只含已登记服务，按登记顺序")

	// 操作与路由表一一对应：operationId 为 <服务>_<方法>，与路由的 RPC 全名对应
	want := map[string]bool{}
	for _, r := range w.routes.Routes() {
		want[operationID(t, r.RPC)] = true
	}
	security := map[string][]map[string][]string{}
	for p, item := range doc.Paths {
		assert.NotContains(t, p, "{name", "路径变量已按 expand_slashed_path_patterns 展开：%s", p)
		var placeholders []string
		for _, part := range strings.Split(p, "{")[1:] {
			name, _, _ := strings.Cut(part, "}")
			name, _, _ = strings.Cut(name, "=")
			placeholders = append(placeholders, name)
		}
		for method, op := range item {
			assert.True(t, want[op.OperationID], "%s %s 的操作 %s 不在路由表中", method, p, op.OperationID)
			var pathParams []string
			for _, prm := range op.Parameters {
				if prm.In == "path" {
					pathParams = append(pathParams, prm.Name)
				}
			}
			assert.ElementsMatch(t, placeholders, pathParams, "%s %s 的路径参数与路径中的占位符一一对应", method, p)
			delete(want, op.OperationID)
			security[op.OperationID] = op.Security
			assert.Contains(t, string(op.Responses["default"]), "#/definitions/ErrorBody", op.OperationID)
		}
	}
	assert.Empty(t, want, "路由表中的路由都在文档中")
	for _, p := range []string{"/api/v1/account", "/api/v1/account:changePassword", "/api/v1/securityPolicy"} {
		assert.Contains(t, doc.Paths, p, "单例资源路径（http 注解变量只匹配字面量）在文档中且没有路径参数")
	}
	for name := range doc.Definitions {
		assert.NotContains(t, name, "Internal", "未登记的 InternalService 的消息不进入文档")
	}

	bearer := map[string][]string{service.SecurityBearer: {}}
	accessKey := map[string][]string{service.SecurityAccessKey: {}}
	for op, sec := range map[string][]map[string][]string{
		"AuthService_Login":                             {},
		"AuthService_RefreshToken":                      {},
		"AuthService_Logout":                            {bearer},
		"AccountService_GetAccount":                     {bearer},
		"UserService_CreateUser":                        {bearer},
		"UserService_GetUser":                           {bearer, accessKey},
		"AuditService_ListAuditLogs":                    {bearer, accessKey},
		"AppService_CreateAccessKey":                    {bearer},
		"TenantService_DisableTenant":                   {bearer},
		"AuthService_VerifyLoginMfa":                    {},
		"AuthService_StartLoginMfaEnrollment":           {},
		"AuthService_CompleteLoginMfaEnrollment":        {},
		"AuthService_GetLoginOptions":                   {},
		"AuthService_StartOidcLogin":                    {},
		"AuthService_CompleteOidcLogin":                 {},
		"AuthService_LoginWithLdap":                     {},
		"AccountService_CompleteAccountMfaEnrollment":   {bearer},
		"AccountService_RegenerateAccountRecoveryCodes": {bearer},
		"UserService_AppointUserOfficer":                {bearer},
		"UserService_BatchResetUserPasswords":           {bearer},
		"TenantService_DeleteTenant":                    {bearer},
		"TenantService_UndeleteTenant":                  {bearer},
		"TenantService_GetTenantPurge":                  {bearer},
		"DeviceService_ListSubDevices":                  {bearer, accessKey},
		"DeviceService_AttachSubDevices":                {bearer, accessKey},
		"DeviceService_DetachSubDevices":                {bearer, accessKey},
		"DeviceLogService_ListDeviceLogs":               {bearer, accessKey},
		"DeviceLogService_ListJobLogs":                  {bearer, accessKey},
		"DeviceLogService_ListOtaLogs":                  {bearer, accessKey},
		// product：应用主体可管理产品与物模型，密钥操作与品类写入只允许用户（product 设计第 9.3 节）
		"ProductService_GetProduct":                {bearer, accessKey},
		"ProductService_ResetProductSecret":        {bearer},
		"ProductService_RevealProductSecret":       {bearer},
		"CategoryService_CreateCategory":           {bearer},
		"ThingModelService_PublishThingModelDraft": {bearer, accessKey},
		"TopicClassService_CreateTopicClass":       {bearer, accessKey},
		// device：应用主体可以建设备、重置密钥与使用任务，查看密钥只允许用户（device 设计第 9.2、9.4 节）
		"DeviceService_CreateDevice":                                  {bearer, accessKey},
		"DeviceService_ResetDeviceSecret":                             {bearer, accessKey},
		"DeviceService_RevealDeviceSecret":                            {bearer},
		"DeviceService_BatchRevealDeviceSecrets":                      {bearer},
		"DeviceGroupService_AddDeviceGroupDevices":                    {bearer, accessKey},
		"DeviceImportTaskService_GenerateDeviceImportUploadUrl":       {bearer, accessKey},
		"DeviceExportTaskService_GenerateDeviceExportTaskDownloadUrl": {bearer, accessKey},
		// 私钥只交付给用户，CSR 签发及查看、吊销也接受应用签名。
		"DeviceCertificateService_GetDeviceCertificate":      {bearer, accessKey},
		"DeviceCertificateService_ListDeviceCertificates":    {bearer, accessKey},
		"DeviceCertificateService_IssueDeviceCertificate":    {bearer, accessKey},
		"DeviceCertificateService_GenerateDeviceCertificate": {bearer},
		"DeviceCertificateService_RevokeDeviceCertificate":   {bearer, accessKey},
		"AnalysisService_AnalyzeDeviceStates":                {bearer, accessKey},
		"RuleService_TriggerRuleWebhook":                     {accessKey},
		"SubscriptionService_IssueSubscriptionGroupTicket":   {accessKey},
		"SubscriptionService_PullSubscriptionMessages":       {accessKey},
		"SubscriptionService_AckSubscriptionMessages":        {accessKey},
		"SubscriptionService_NackSubscriptionMessages":       {accessKey},
		"SubscriptionService_ExtendSubscriptionLeases":       {accessKey},
		"SubscriptionService_GetSubscriptionGroupStats":      {bearer, accessKey},
		"AlarmService_GetAlarm":                              {bearer, accessKey},
		"AlarmService_GetAlarmNote":                          {bearer},
		"InboxService_GetInboxMessage":                       {bearer},
	} {
		assert.Equal(t, sec, security[op], op)
		assert.NotNil(t, security[op], "%s 显式写入 security", op)
	}

	// 所有 $ref 都指向存在的定义
	for _, ref := range refs(raw) {
		name := strings.TrimPrefix(ref, "#/definitions/")
		assert.Contains(t, doc.Definitions, name, "引用 %s 没有定义", ref)
	}
}

// operationID 返回 RPC 全名 /<包>.<服务>/<方法> 在文档中的 operationId：<服务短名>_<方法>（protoc-gen-openapiv2 的默认规则）。
func operationID(t *testing.T, rpc string) string {
	t.Helper()
	svc, method := splitRPC(t, rpc)
	return svc[strings.LastIndex(svc, ".")+1:] + "_" + method
}

func TestOperationID(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "UserService_GetUser", operationID(t, "/iot.iam.v1.UserService/GetUser"))
	assert.Equal(t, "ThingModelService_PublishThingModelDraft",
		operationID(t, "/iot.product.v1.ThingModelService/PublishThingModelDraft"))
	assert.Equal(t, "DeviceImportTaskService_GenerateDeviceImportUploadUrl",
		operationID(t, "/iot.device.v1.DeviceImportTaskService/GenerateDeviceImportUploadUrl"))
	assert.Equal(t, "DeviceCertificateService_GenerateDeviceCertificate",
		operationID(t, "/iot.pki.v1.DeviceCertificateService/GenerateDeviceCertificate"))
}

// refs 返回文档中全部 "$ref" 的值（去重）。
func refs(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, `"$ref":"`)[1:] {
		ref, _, _ := strings.Cut(part, `"`)
		if !slices.Contains(out, ref) {
			out = append(out, ref)
		}
	}
	return out
}

func TestRegisterDocsDisabled(t *testing.T) {
	t.Parallel()
	w := docsWire(t, false)
	comps, err := registerDocs(w)
	require.NoError(t, err)
	assert.Empty(t, comps)
	assert.Nil(t, w.stages.docs, "features.api_docs = false 时不注册 /docs/")
}
