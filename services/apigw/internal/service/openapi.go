package service

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// OpenAPI 聚合（设计第 8.7 节）：只读取后端登记表中服务所在 proto 文件的 *.swagger.json，按路由表与 AuthRule 合并为
// 一份 OpenAPI 2.0 文档。所有变换只依据 proto 注解与 apigw 自身的错误体，不修改生成文件（API-152）。

// 安全方案名：iam 各对外 proto 文件的 openapiv2_swagger 选项中声明（API-151），合并时据 AuthRule 的主体类型引用。
const (
	// SecurityBearer 为用户访问令牌（Authorization: Bearer <JWT>）。
	SecurityBearer = "BearerAuth"
	// SecurityAccessKey 为应用 AK/SK 签名。
	SecurityAccessKey = "AccessKeyAuth"
)

// errorBodyDefinition 是合并文档中统一错误体的定义名；每个操作的 default 响应引用它。
const errorBodyDefinition = "ErrorBody"

// OpenAPIInfo 是合并文档的 info。
type OpenAPIInfo struct {
	// Title 为文档标题。
	Title string `json:"title"`
	// Version 为构建版本。
	Version string `json:"version"`
}

// swaggerDoc 是 protoc-gen-openapiv2 输出的顶层结构；出现未列出的顶层字段即合并失败，避免静默丢弃。
type swaggerDoc struct {
	Swagger             string                                `json:"swagger"`
	Info                json.RawMessage                       `json:"info"`
	Tags                []swaggerTag                          `json:"tags"`
	Consumes            []string                              `json:"consumes"`
	Produces            []string                              `json:"produces"`
	Paths               map[string]map[string]json.RawMessage `json:"paths"`
	Definitions         map[string]json.RawMessage            `json:"definitions"`
	SecurityDefinitions map[string]json.RawMessage            `json:"securityDefinitions"`
	Security            []map[string][]string                 `json:"security"`
}

type swaggerTag struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// mergedDoc 是合并结果；map 按键排序编码，输出稳定。
type mergedDoc struct {
	Swagger             string                                `json:"swagger"`
	Info                OpenAPIInfo                           `json:"info"`
	Tags                []swaggerTag                          `json:"tags"`
	Consumes            []string                              `json:"consumes,omitempty"`
	Produces            []string                              `json:"produces,omitempty"`
	Paths               map[string]map[string]json.RawMessage `json:"paths"`
	Definitions         map[string]json.RawMessage            `json:"definitions"`
	SecurityDefinitions map[string]json.RawMessage            `json:"securityDefinitions"`
	Security            []map[string][]string                 `json:"security,omitempty"`
}

// isSwaggerMethod 判断 key 是否为 Swagger 2.0 路径项中的操作键。
func isSwaggerMethod(key string) bool {
	switch key {
	case "get", "put", "post", "delete", "options", "head", "patch":
		return true
	default:
		return false
	}
}

// docOperation 是登记服务中一个方法在文档中的期望：operationId 为 <服务名>_<方法名>（protoc-gen-openapiv2 的默认规则）。
type docOperation struct {
	route biz.Route
	rule  *commonv1.AuthRule
	input protoreflect.MessageDescriptor // 请求消息，用于把路由模板中的字段路径换算为文档中的参数名
}

// docFile 是一个需要读取的 *.swagger.json 及其中已登记的服务与方法。
type docFile struct {
	path       string
	services   map[string]bool         // 已登记服务的短名（即文档中的 tag 名）
	operations map[string]docOperation // operationId → 期望
}

// MergeOpenAPI 由 fsys（api.OpenAPIFS()）中已登记服务所在文件的文档合并出北向 OpenAPI 文档（JSON），在启动时调用一次。
// 合并规则：paths 取并集，同一路径同一方法重复即失败；只保留已登记服务的操作，且与路由表逐条对应（HTTP 方法与路径骨架
// 一致，每条路由恰好出现一次）；http 注解中只匹配字面量的变量（如 {name=account}）在路径中没有占位符，其路径参数从文档
// 删除，其余与占位符不对应的路径参数即失败；definitions 同名内容必须相同；tags 只保留已登记服务；securityDefinitions、
// 默认 security、consumes 与 produces 各文件必须一致；每个操作按 AuthRule 写入 security（匿名为 []），并加引用统一
// 错误体的 default 响应。
func MergeOpenAPI(fsys fs.FS, files DescriptorResolver, specs []BackendSpec, routes *biz.RouteTable,
	info OpenAPIInfo,
) ([]byte, error) {
	docs, err := docFiles(files, specs, routes)
	if err != nil {
		return nil, fmt.Errorf("apigw: 合并 OpenAPI: %w", err)
	}
	m := &merger{
		out: mergedDoc{
			Swagger: "2.0", Info: info,
			Paths: map[string]map[string]json.RawMessage{}, Definitions: map[string]json.RawMessage{},
		},
		seen: map[string]bool{},
	}
	var errs []error
	for i, d := range docs {
		if err := m.add(fsys, d, i == 0); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", d.path, err))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("apigw: 合并 OpenAPI: %w", err)
	}
	if err := m.finish(routes); err != nil {
		return nil, fmt.Errorf("apigw: 合并 OpenAPI: %w", err)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m.out); err != nil {
		return nil, fmt.Errorf("apigw: 编码 OpenAPI: %w", err)
	}
	return buf.Bytes(), nil
}

// docFiles 按登记顺序列出需要读取的文档：由服务描述符取所在 proto 文件（同一文件只读一次），并按 RPC 关联路由表与 AuthRule。
func docFiles(files DescriptorResolver, specs []BackendSpec, routes *biz.RouteTable) ([]*docFile, error) {
	byRPC := make(map[string]biz.Route, routes.Len())
	for _, r := range routes.Routes() {
		byRPC[r.RPC] = r
	}
	var docs []*docFile
	index := map[string]*docFile{}
	for _, b := range specs {
		for _, s := range b.Services {
			d, err := files.FindDescriptorByName(s.FullName)
			if err != nil {
				return nil, fmt.Errorf("服务 %s 不在 proto 注册表中: %w", s.FullName, err)
			}
			sd, ok := d.(protoreflect.ServiceDescriptor)
			if !ok {
				return nil, fmt.Errorf("%s 不是服务", s.FullName)
			}
			path := strings.TrimSuffix(sd.ParentFile().Path(), ".proto") + ".swagger.json"
			df := index[path]
			if df == nil {
				df = &docFile{path: path, services: map[string]bool{}, operations: map[string]docOperation{}}
				index[path] = df
				docs = append(docs, df)
			}
			df.services[string(sd.Name())] = true
			methods := sd.Methods()
			for i := range methods.Len() {
				md := methods.Get(i)
				rpc := fmt.Sprintf("/%s/%s", sd.FullName(), md.Name())
				r, ok := byRPC[rpc]
				if !ok {
					return nil, fmt.Errorf("%s 不在路由表中", rpc)
				}
				rule, _ := proto.GetExtension(md.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
				id := string(sd.Name()) + "_" + string(md.Name())
				df.operations[id] = docOperation{route: r, rule: rule, input: md.Input()}
			}
		}
	}
	return docs, nil
}

type merger struct {
	out  mergedDoc
	seen map[string]bool // 已写入文档的 RPC
}

// add 读取并合并一个文档；first 为第一个文档，其文件级选项作为其余文档的比较基准。
func (m *merger) add(fsys fs.FS, d *docFile, first bool) error {
	raw, err := fs.ReadFile(fsys, d.path)
	if err != nil {
		return fmt.Errorf("读取文档: %w", err)
	}
	var doc swaggerDoc
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return fmt.Errorf("解析文档: %w", err)
	}
	if doc.Swagger != "2.0" {
		return fmt.Errorf("swagger 版本 %q 不是 2.0", doc.Swagger)
	}
	if err := m.fileOptions(doc, first); err != nil {
		return err
	}
	for _, t := range doc.Tags {
		if d.services[t.Name] {
			if err := m.addTag(t); err != nil {
				return err
			}
		}
	}
	var errs []error
	for path, item := range doc.Paths {
		for method, op := range item {
			if err := m.addOperation(d, path, method, op); err != nil {
				errs = append(errs, fmt.Errorf("%s %s: %w", strings.ToUpper(method), path, err))
			}
		}
	}
	for name, def := range doc.Definitions {
		if err := m.addDefinition(name, def); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// fileOptions 校验文件级选项：securityDefinitions 须包含 apigw 引用的两个安全方案；各文件的 securityDefinitions、
// 默认 security、consumes 与 produces 必须一致。
func (m *merger) fileOptions(doc swaggerDoc, first bool) error {
	if first {
		for _, name := range []string{SecurityBearer, SecurityAccessKey} {
			if _, ok := doc.SecurityDefinitions[name]; !ok {
				return fmt.Errorf("缺少安全方案 %s（openapiv2_swagger 选项，API-151）", name)
			}
		}
		m.out.SecurityDefinitions, m.out.Security = doc.SecurityDefinitions, doc.Security
		m.out.Consumes, m.out.Produces = doc.Consumes, doc.Produces
		return nil
	}
	if !jsonEqualMaps(m.out.SecurityDefinitions, doc.SecurityDefinitions) ||
		!reflect.DeepEqual(m.out.Security, doc.Security) {
		return errors.New("securityDefinitions 或默认 security 与其他文件不一致（openapiv2_swagger 选项须相同）")
	}
	if !slices.Equal(m.out.Consumes, doc.Consumes) || !slices.Equal(m.out.Produces, doc.Produces) {
		return errors.New("consumes 或 produces 与其他文件不一致")
	}
	return nil
}

func (m *merger) addTag(t swaggerTag) error {
	for _, prev := range m.out.Tags {
		if prev.Name == t.Name {
			if prev != t {
				return fmt.Errorf("tag %s 与其他文件中的同名 tag 不同", t.Name)
			}
			return nil
		}
	}
	m.out.Tags = append(m.out.Tags, t)
	return nil
}

// addOperation 合并一个操作：未登记服务的操作丢弃；已登记的须对应路由表中的路由（HTTP 方法与路径骨架都一致），
// 路径参数与路径中的占位符一一对应（只匹配字面量的变量的参数删除），写入按 AuthRule 计算的 security 与引用统一
// 错误体的 default 响应。
func (m *merger) addOperation(d *docFile, path, method string, raw json.RawMessage) error {
	if !isSwaggerMethod(method) {
		return fmt.Errorf("不支持的路径项字段 %q", method)
	}
	var op map[string]json.RawMessage
	if err := json.Unmarshal(raw, &op); err != nil {
		return fmt.Errorf("解析操作: %w", err)
	}
	var id string
	if err := json.Unmarshal(op["operationId"], &id); err != nil {
		return fmt.Errorf("读取 operationId: %w", err)
	}
	expected, registered := d.operations[id]
	if !registered {
		// 同一文件中未登记服务的操作不进入北向文档
		if svc, _, _ := strings.Cut(id, "_"); d.services[svc] {
			return fmt.Errorf("操作 %s 不对应已登记服务的方法", id)
		}
		return nil
	}
	if !strings.EqualFold(expected.route.Method, method) {
		return fmt.Errorf("操作 %s 的方法与路由表中的 %s 不一致", id, expected.route.Method)
	}
	if pathSkeleton(path) != pathSkeleton(expected.route.Template) {
		return fmt.Errorf("操作 %s 的路径与路由表中的 %s 不一致", id, expected.route.Template)
	}
	if m.seen[expected.route.RPC] {
		return fmt.Errorf("路由 %s 在文档中重复", expected.route.RPC)
	}
	if err := rewriteOperation(op, path, expected); err != nil {
		return fmt.Errorf("操作 %s: %w", id, err)
	}
	item := m.out.Paths[path]
	if item == nil {
		item = map[string]json.RawMessage{}
		m.out.Paths[path] = item
	}
	if _, dup := item[method]; dup {
		return errors.New("路径与方法在合并结果中重复")
	}
	encoded, err := json.Marshal(op)
	if err != nil {
		return fmt.Errorf("编码操作 %s: %w", id, err)
	}
	item[method] = encoded
	m.seen[expected.route.RPC] = true
	return nil
}

// rewriteOperation 按路由与 AuthRule 改写已登记的操作：整理路径参数，写入 security 与引用统一错误体的 default 响应。
func rewriteOperation(op map[string]json.RawMessage, path string, o docOperation) error {
	params, err := pathParameters(path, o, op["parameters"])
	if err != nil {
		return err
	}
	if params == nil {
		delete(op, "parameters")
	} else {
		op["parameters"] = params
	}
	security, err := operationSecurity(o)
	if err != nil {
		return err
	}
	if op["security"], err = json.Marshal(security); err != nil {
		return fmt.Errorf("编码 security: %w", err)
	}
	op["responses"], err = withDefaultResponse(op["responses"])
	return err
}

// pathVar 匹配路径模板中的变量：{x}、{x=pattern}；第 1 组为变量名（字段路径或占位符名），第 2 组为匹配模式。
var pathVar = regexp.MustCompile(`\{([^}=]+)(?:=([^}]*))?\}`)

// pathSkeleton 把模板变量替换为其匹配模式（无模式时为 *），用于比较路由模板与生成文档中的路径：
// 路由 /api/v1/{name=users/*} 与文档 /api/v1/users/{user} 都得到 /api/v1/users/*；{name=account} 得到 account。
func pathSkeleton(p string) string {
	return pathVar.ReplaceAllStringFunc(p, func(v string) string {
		if m := pathVar.FindStringSubmatch(v); m[2] != "" {
			return m[2]
		}
		return "*"
	})
}

// pathParameters 整理操作的 parameters，使 in: path 的参数与 path 中的占位符一一对应：protoc-gen-openapiv2 展开只匹配
// 字面量的变量（如 {name=account} → /api/v1/account）后仍输出该变量的必填路径参数，这类参数从文档删除；其余不对应
// 占位符的路径参数、或没有参数的占位符即失败。非路径参数原样保留；结果为空时返回 nil（省略 parameters）。
func pathParameters(path string, o docOperation, raw json.RawMessage) (json.RawMessage, error) {
	literal, err := literalVars(o)
	if err != nil {
		return nil, err
	}
	var placeholders []string
	for _, m := range pathVar.FindAllStringSubmatch(path, -1) {
		placeholders = append(placeholders, m[1])
	}
	var params []json.RawMessage
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &params); err != nil {
			return nil, fmt.Errorf("解析 parameters: %w", err)
		}
	}
	out := make([]json.RawMessage, 0, len(params))
	matched := map[string]bool{}
	for _, p := range params {
		var head struct {
			Name string `json:"name"`
			In   string `json:"in"`
		}
		if err := json.Unmarshal(p, &head); err != nil {
			return nil, fmt.Errorf("解析参数: %w", err)
		}
		switch {
		case head.In != "path":
			out = append(out, p)
		case slices.Contains(placeholders, head.Name):
			matched[head.Name] = true
			out = append(out, p)
		case literal[head.Name]:
			// 只匹配字面量的变量在路径中没有占位符，参数无处填写，删除
		default:
			return nil, fmt.Errorf("路径参数 %s 不在路径 %s 中", head.Name, path)
		}
	}
	for _, name := range placeholders {
		if !matched[name] {
			return nil, fmt.Errorf("路径 %s 中的变量 %s 没有对应的路径参数", path, name)
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return json.Marshal(out)
}

// literalVars 返回路由模板中只匹配字面量的变量（模式不含 *，如 {name=account}、{account.name=account}）在文档中的
// 参数名：字段路径逐段取 JSON 名（生成选项 json_names_for_fields=true），无法解析的字段即失败。
func literalVars(o docOperation) (map[string]bool, error) {
	out := map[string]bool{}
	for _, m := range pathVar.FindAllStringSubmatch(o.route.Template, -1) {
		if m[2] == "" || strings.Contains(m[2], "*") {
			continue
		}
		name, err := jsonFieldPath(o.input, m[1])
		if err != nil {
			return nil, fmt.Errorf("路由 %s 的变量 %s: %w", o.route.Template, m[1], err)
		}
		out[name] = true
	}
	return out, nil
}

// jsonFieldPath 把请求消息 md 中的字段路径（如 security_policy.name）换算为 JSON 名路径（securityPolicy.name）。
func jsonFieldPath(md protoreflect.MessageDescriptor, fieldPath string) (string, error) {
	segs := strings.Split(fieldPath, ".")
	names := make([]string, 0, len(segs))
	for _, seg := range segs {
		var fd protoreflect.FieldDescriptor
		if md != nil {
			fd = md.Fields().ByName(protoreflect.Name(seg))
		}
		if fd == nil {
			return "", fmt.Errorf("字段 %s 不在请求消息中", seg)
		}
		names = append(names, fd.JSONName())
		md = fd.Message()
	}
	return strings.Join(names, "."), nil
}

// operationSecurity 按 AuthRule 计算操作的安全要求：匿名为 []（不需要认证）；其余按允许的主体类型（未声明时按 API-121
// 默认 USER 与 APP）列出 Bearer（USER）与 AK/SK（APP），任一满足即可。SERVICE 主体不经 apigw。
func operationSecurity(o docOperation) ([]map[string][]string, error) {
	if o.route.Anonymous {
		return []map[string][]string{}, nil
	}
	types := o.rule.GetPrincipalTypes()
	if len(types) == 0 {
		types = []commonv1.PrincipalType{
			commonv1.PrincipalType_PRINCIPAL_TYPE_USER, commonv1.PrincipalType_PRINCIPAL_TYPE_APP,
		}
	}
	var out []map[string][]string
	for _, p := range []struct {
		t      commonv1.PrincipalType
		scheme string
	}{
		{commonv1.PrincipalType_PRINCIPAL_TYPE_USER, SecurityBearer},
		{commonv1.PrincipalType_PRINCIPAL_TYPE_APP, SecurityAccessKey},
	} {
		if slices.Contains(types, p.t) {
			out = append(out, map[string][]string{p.scheme: {}})
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s 不接受用户或应用主体，北向无可用的认证方式", o.route.RPC)
	}
	return out, nil
}

// withDefaultResponse 在 responses 中加入引用统一错误体的 default 响应；生成文档已带 default 即失败
// （生成选项 disable_default_errors=true，不应出现）。
func withDefaultResponse(raw json.RawMessage) (json.RawMessage, error) {
	responses := map[string]json.RawMessage{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &responses); err != nil {
			return nil, fmt.Errorf("解析 responses: %w", err)
		}
	}
	if _, ok := responses["default"]; ok {
		return nil, errors.New("生成文档已有 default 响应")
	}
	responses["default"] = json.RawMessage(
		`{"description":"错误响应（统一错误体，HTTP 状态见 code，原因见 reason）","schema":{"$ref":"#/definitions/` +
			errorBodyDefinition + `"}}`)
	return json.Marshal(responses)
}

func (m *merger) addDefinition(name string, def json.RawMessage) error {
	if name == errorBodyDefinition {
		return fmt.Errorf("定义名 %s 与 apigw 的统一错误体冲突", name)
	}
	prev, ok := m.out.Definitions[name]
	if !ok {
		m.out.Definitions[name] = def
		return nil
	}
	if !jsonEqual(prev, def) {
		return fmt.Errorf("定义 %s 与其他文件中的同名定义内容不同", name)
	}
	return nil
}

// finish 校验路由表中每条路由都已写入文档，并加入统一错误体定义。
func (m *merger) finish(routes *biz.RouteTable) error {
	var missing []string
	for _, r := range routes.Routes() {
		if !m.seen[r.RPC] {
			missing = append(missing, r.Method+" "+r.Template+"（"+r.RPC+"）")
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return fmt.Errorf("以下路由不在生成的 OpenAPI 文档中（需重新执行 make proto）：%s", strings.Join(missing, "、"))
	}
	m.out.Definitions[errorBodyDefinition] = json.RawMessage(errorBodySchema)
	return nil
}

// errorBodySchema 是统一错误体（httpx.ErrorBody）的 Swagger 定义（API 设计规范错误体 {code, reason, message, requestId, details}）；
// 属性与 required 由 TestErrorBodySchemaMatchesHTTPX 守护，与 httpx.ErrorBody 的 JSON 字段保持同步。
const errorBodySchema = `{
  "type": "object",
  "description": "平台统一错误响应体（AIP-193 的 JSON 表达）",
  "required": ["code", "reason", "message"],
  "properties": {
    "code": {"type": "integer", "format": "int32", "description": "HTTP 状态码"},
    "reason": {"type": "string", "description": "全局唯一的错误原因（UPPER_SNAKE），客户端据此分支处理"},
    "message": {"type": "string", "description": "按 Accept-Language 本地化的消息，只用于展示"},
    "requestId": {"type": "string", "description": "请求 ID，排障时提供"},
    "details": {
      "type": "array",
      "description": "结构化详情，按 @type 区分：google.rpc.ErrorInfo（reason、domain、metadata）、google.rpc.BadRequest",
      "items": {"type": "object", "additionalProperties": {}}
    }
  }
}`

func jsonEqual(a, b json.RawMessage) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}

func jsonEqualMaps(a, b map[string]json.RawMessage) bool {
	if !slices.Equal(slices.Sorted(maps.Keys(a)), slices.Sorted(maps.Keys(b))) {
		return false
	}
	for k, v := range a {
		if !jsonEqual(v, b[k]) {
			return false
		}
	}
	return true
}
