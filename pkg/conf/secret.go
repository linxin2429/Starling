package conf

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// 密钥检查（CFG-50～CFG-52、SEC-05）。
//
// 配置结构体用 secret 标签标注敏感字段（类型为 string、[]byte 或以它们为底层类型的命名类型）：
//
//	type DBConfig struct {
//		DSN      string `koanf:"dsn"      secret:"dsn"`          // 连接串：检查其中内嵌的口令（若有）
//		Password string `koanf:"password" secret:""`             // 必填，默认最小长度
//		Token    string `koanf:"token"    secret:"optional"`     // 可为空（功能未启用），非空时检查强度
//		HMACKey  string `koanf:"hmac_key" secret:"min=32"`       // 必填，最少 32 个字符
//	}
//
// 标签取值为逗号分隔的选项：required（默认）、optional、min=N、dsn、keyring、ca、file。
// dsn 表示字段是连接串或 URL（如 postgres://user:pass@host/db、redis://:pass@host、
// "host=… password=…"），字段本身不是密钥：允许为空、允许不含口令，含口令时对内嵌口令执行同样的检查，
// 防止把默认口令写进连接串绕过检查。
// keyring 还检查密钥环中每个版本的密钥字节。ca 和 file 分别检查可选的 CA 信任文件与凭据文件内容。
// Load 解码完成后在预发布和生产环境强制检查；其他环境只检查标签和指纹清单格式。

// DefaultSecretMinLength 是密钥的默认最小长度（字符数）。
const DefaultSecretMinLength = 16

// minDistinctRunes 是密钥至少包含的不同字符数，用于拦截 "aaaaaaaa…"、"abababab…" 这类低熵值。
const minDistinctRunes = 5

// maxSecretWalkDepth 是遍历配置结构体的最大深度，防止异常的自引用结构导致无限递归。
const maxSecretWalkDepth = 32

// knownWeakSecrets 是已知的默认值与弱口令（小写比较）：各组件的出厂默认口令、常见弱口令，
// 以及本仓库 configs/、deploy/compose 中使用的开发口令。新增开发口令时同步加入（CFG-52）。
var knownWeakSecrets = []string{
	// 常见弱口令
	"password", "passw0rd", "p@ssw0rd", "p@ssword", "password1", "password123", "pass", "pwd",
	"123456", "1234567", "12345678", "123456789", "1234567890", "000000", "111111", "123123",
	"qwerty", "qwerty123", "abc123", "letmein", "welcome", "iloveyou", "monkey", "dragon",
	"admin", "admin123", "administrator", "root", "toor", "guest", "user", "test", "testing",
	"secret", "secret123", "default", "changeme", "changeit", "public", "private", "master",
	"token", "apikey", "api-key", "jwt-secret", "jwtsecret", "secretkey", "secret-key",
	// 组件出厂默认口令
	"taosdata", "postgres", "mysql", "redis", "valkey", "nats", "minioadmin", "minio123",
	"seaweedfs", "grafana", "rabbitmq", "elastic", "neo4j", "openbao", "vault",
	// 项目相关
	"iot", "iot-platform", "iotplatform", "starling", "dev", "development", "local", "localhost",
}

// weakMarkers 是密钥中出现即视为占位符或开发口令的片段（小写比较）。
var weakMarkers = []string{
	"changeme", "change-me", "change_me", "replaceme", "replace-me", "replace_me",
	"placeholder", "example", "dummy", "insecure", "notsecure", "not-secure", "do-not-use",
	"fixme", "xxxxxx",
}

// devPrefixes 是开发 / 测试口令的常见前缀（小写比较），例如 deploy/compose 使用的 dev-pg-app。
var devPrefixes = []string{"dev-", "dev_", "test-", "test_", "local-", "local_", "demo-", "demo_"}

// Environment 由配置结构体或其任意层级的字段（如 app.Config）实现，告知 Load 当前是否为生产环境。
type Environment interface {
	// IsProd 表示是否为生产环境。
	IsProd() bool
}

// SecretEnvironment 允许预发布等环境单独启用严格密钥检查。生产环境始终检查。
type SecretEnvironment interface {
	// StrictSecrets 表示是否强制检查密钥，不影响迁移、KMS 或副本策略。
	StrictSecrets() bool
}

// SecretPolicy 是密钥检查策略。
type SecretPolicy struct {
	// MinLength 为未通过 min=N 单独指定时的最小长度（字符数），≤ 0 时取 DefaultSecretMinLength。
	MinLength int
	// Weak 为追加的已知弱口令（大小写不敏感），与内置列表合并使用。
	Weak []string
	// DenySHA256 为禁止使用的密钥值的 SHA-256 摘要（十六进制，大小写不敏感），
	// 用于按指纹拦截开发签名密钥、本地 keyring、开发 CA 等不便以明文列出的值。
	DenySHA256 []string
}

// WithSecretPolicy 指定预发布和生产环境的检查策略。重复调用时累加弱口令与禁用指纹。
func WithSecretPolicy(p SecretPolicy) Option {
	return func(o *options) {
		if p.MinLength > 0 {
			o.secretPolicy.MinLength = p.MinLength
		}
		o.secretPolicy.Weak = append(o.secretPolicy.Weak, p.Weak...)
		o.secretPolicy.DenySHA256 = append(o.secretPolicy.DenySHA256, p.DenySHA256...)
	}
}

// secretSpec 是解析后的 secret 标签。
type secretSpec struct {
	optional  bool
	dsn       bool // 字段是连接串，只检查其中内嵌的口令
	keyring   bool // 密钥环的版本号不参与单把密钥的指纹
	ca        bool // 可选 CA 信任文件
	file      bool // 可选凭据文件
	minLength int  // 0 表示使用策略默认值
}

func parseSecretTag(tag string) (secretSpec, error) {
	var spec secretSpec
	var required bool
	for opt := range strings.SplitSeq(tag, ",") {
		opt = strings.TrimSpace(opt)
		length, hasLength := strings.CutPrefix(opt, "min=")
		switch {
		case opt == "":
		case opt == "required" || opt == "true":
			required = true
		case opt == "optional":
			spec.optional = true
		case opt == "dsn":
			spec.dsn = true
		case opt == "keyring":
			spec.keyring = true
		case opt == "ca":
			spec.ca = true
		case opt == "file":
			spec.file = true
		case hasLength:
			n, err := strconv.Atoi(length)
			if err != nil || n < 1 {
				return spec, fmt.Errorf("min 必须为正整数：%q", opt)
			}
			spec.minLength = n
		default:
			return spec, fmt.Errorf("未知选项 %q（可选 required、optional、min=N、dsn、keyring、ca、file）", opt)
		}
	}
	return spec, spec.validate(tag, required)
}

func (spec secretSpec) validate(tag string, required bool) error {
	if spec.ca && tag != "ca" || spec.file && tag != "file" || spec.dsn && (spec.optional || spec.keyring) {
		return errors.New("ca 和 file 必须单独使用，dsn 只能与 min=N 同时使用")
	}
	if required && (spec.optional || spec.dsn) {
		return errors.New("required 不能与 optional、dsn 同时使用")
	}
	return nil
}

// secretField 是遍历时发现的一个密钥字段。
type secretField struct {
	path  string
	value string
	spec  secretSpec
}

type secretWalker struct {
	production bool
	strict     bool
	denySHA256 []string
	fields     []secretField
	errs       []error
}

// CheckSecrets 检查 target 中全部带 secret 标签的字段，返回汇总的错误；错误信息只包含配置键与原因，不含密钥的值。
//
// 检查项：必填字段为空；属于已知默认值或弱口令；包含占位符或开发口令标记；摘要命中 DenySHA256；
// 长度小于要求；不同字符数过少。target 可以是结构体或指向结构体的指针。
func CheckSecrets(target any, policy SecretPolicy) error {
	return collectSecrets(target).check(policy)
}

func (w *secretWalker) check(policy SecretPolicy) error {
	if len(w.errs) > 0 {
		return errors.Join(w.errs...)
	}
	var errs []error
	weak := map[string]struct{}{}
	for _, word := range knownWeakSecrets {
		weak[word] = struct{}{}
	}
	for _, word := range policy.Weak {
		weak[strings.ToLower(word)] = struct{}{}
	}
	policy.DenySHA256 = slices.Concat(policy.DenySHA256, w.denySHA256)
	deny, err := policy.denyList()
	if err != nil {
		return err
	}
	minLen := policy.MinLength
	if minLen <= 0 {
		minLen = DefaultSecretMinLength
	}
	for _, f := range w.fields {
		if problem := secretProblem(f, minLen, weak, deny); problem != "" {
			errs = append(errs, fmt.Errorf("%s: %s", f.path, problem))
		}
	}
	return errors.Join(errs...)
}

// secretProblem 返回密钥值的问题描述；合格时返回空字符串。
func secretProblem(f secretField, minLen int, weak map[string]struct{}, deny denyList) string {
	if f.spec.ca {
		return deny.caFileProblem(f.value)
	}
	if f.spec.file {
		if f.value == "" {
			return ""
		}
		raw, err := readCredentialFile(f.value)
		if err != nil {
			return "无法读取凭据文件"
		}
		f.value = strings.TrimSpace(string(raw))
		clear(raw)
	}
	if f.spec.dsn {
		return dsnProblem(f, minLen, weak, deny)
	}
	return credentialProblem(f, minLen, weak, deny)
}

func credentialProblem(f secretField, minLen int, weak map[string]struct{}, deny denyList) string {
	if f.value == "" {
		if f.spec.optional {
			return ""
		}
		return "密钥为空"
	}
	lower := strings.ToLower(strings.TrimSpace(f.value))
	if _, ok := weak[lower]; ok {
		return "使用了已知的默认值或弱口令"
	}
	for _, m := range weakMarkers {
		if strings.Contains(lower, m) {
			return "包含占位符标记，疑似未替换的示例值"
		}
	}
	for _, p := range devPrefixes {
		if strings.HasPrefix(lower, p) {
			return "疑似开发或测试环境的口令"
		}
	}
	if deny.matches(f.value) || f.spec.keyring && deny.matchesKeyring(f.value) {
		return "命中禁止使用的密钥指纹"
	}
	if f.spec.minLength > 0 {
		minLen = f.spec.minLength
	}
	if utf8.RuneCountInString(f.value) < minLen {
		return fmt.Sprintf("长度不足（要求至少 %d 个字符）", minLen)
	}
	if distinctRunes(f.value) < minDistinctRunes {
		return "字符种类过少"
	}
	return ""
}

// dsnProblem 检查连接串中内嵌的口令：不含口令时合格，含口令时按普通密钥检查（min=N 作用于内嵌口令）。
func dsnProblem(f secretField, minLen int, weak map[string]struct{}, deny denyList) string {
	password, err := dsnPassword(f.value)
	if err != nil {
		return err.Error()
	}
	if password == "" {
		return ""
	}
	inner := f
	inner.value = password
	if problem := credentialProblem(inner, minLen, weak, deny); problem != "" {
		return "内嵌口令" + problem
	}
	return ""
}

func distinctRunes(s string) int {
	seen := map[rune]struct{}{}
	for _, r := range s {
		seen[r] = struct{}{}
	}
	return len(seen)
}

// collectSecrets 遍历 target，返回全部密钥字段与标签错误。
func collectSecrets(target any) *secretWalker {
	w := &secretWalker{}
	v := reflect.ValueOf(target)
	if !v.IsValid() {
		w.errs = append(w.errs, errors.New("conf: 密钥检查的目标不能为空"))
		return w
	}
	w.walk(v, "", 0)
	return w
}

func (w *secretWalker) walk(v reflect.Value, path string, depth int) {
	if depth > maxSecretWalkDepth || isNilRef(v) {
		return
	}
	w.inspectEnvironment(v)
	if v.Type() == reflect.TypeFor[Fingerprints]() {
		w.denySHA256 = append(w.denySHA256, strings.Fields(v.String())...)
		return
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		w.walk(v.Elem(), path, depth+1)
	case reflect.Struct:
		w.walkStruct(v, path, depth)
	case reflect.Slice, reflect.Array:
		if isBytes(v.Type()) {
			return
		}
		for i := range v.Len() {
			w.walk(v.Index(i), joinPath(path, strconv.Itoa(i)), depth+1)
		}
	case reflect.Map:
		keys := v.MapKeys()
		slices.SortFunc(keys, func(a, b reflect.Value) int { return strings.Compare(fmt.Sprint(a), fmt.Sprint(b)) })
		for _, k := range keys {
			w.walk(v.MapIndex(k), joinPath(path, fmt.Sprint(k)), depth+1)
		}
	default:
	}
}

func (w *secretWalker) walkStruct(v reflect.Value, path string, depth int) {
	t := v.Type()
	for i := range t.NumField() {
		sf := t.Field(i)
		if !sf.IsExported() {
			continue
		}
		name, squash := fieldKey(sf)
		fieldPath := joinPath(path, name)
		if squash {
			fieldPath = path
		}
		tag, isSecret := sf.Tag.Lookup("secret")
		if !isSecret {
			w.walk(v.Field(i), fieldPath, depth+1)
			continue
		}
		spec, err := parseSecretTag(tag)
		if err != nil {
			w.errs = append(w.errs, fmt.Errorf("%s: secret 标签非法: %w", fieldPath, err))
			continue
		}
		if spec.dsn && sf.Type.Kind() == reflect.Slice && sf.Type.Elem().Kind() == reflect.String {
			for j := range v.Field(i).Len() {
				w.fields = append(w.fields, secretField{
					path: joinPath(fieldPath, strconv.Itoa(j)), value: v.Field(i).Index(j).String(), spec: spec,
				})
			}
			continue
		}
		value, ok := secretValue(v.Field(i))
		if !ok {
			w.errs = append(w.errs, fmt.Errorf("%s: secret 标签只能用于 string 或 []byte 字段，实际为 %s", fieldPath, sf.Type))
			continue
		}
		w.fields = append(w.fields, secretField{path: fieldPath, value: value, spec: spec})
	}
}

// fieldKey 返回字段对应的配置键，以及是否需要展开到父级（mapstructure 的 squash 语义）。
func fieldKey(sf reflect.StructField) (string, bool) {
	tag := sf.Tag.Get("koanf")
	name, opts, _ := strings.Cut(tag, ",")
	if strings.Contains(","+opts+",", ",squash,") || (sf.Anonymous && tag == "") {
		return "", true
	}
	if name == "" {
		name = strings.ToLower(sf.Name)
	}
	return name, false
}

// secretValue 读取 string / []byte（含以它们为底层类型的命名类型）字段的值。
func secretValue(v reflect.Value) (string, bool) {
	switch {
	case v.Kind() == reflect.String:
		return v.String(), true
	case isBytes(v.Type()):
		return string(v.Bytes()), true
	default:
		return "", false
	}
}

func isBytes(t reflect.Type) bool {
	return t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8
}

func joinPath(prefix, name string) string {
	if prefix == "" {
		return name
	}
	return prefix + "." + name
}

// inspectEnvironment 与收集密钥共用一次递归，避免聚合配置、切片或 map 中的环境声明被遗漏。
func (w *secretWalker) inspectEnvironment(v reflect.Value) {
	if w.production || v.Kind() == reflect.Interface || !v.CanInterface() {
		return
	}
	w.checkEnvironment(v.Interface())
	if v.Kind() != reflect.Pointer && v.CanAddr() {
		w.checkEnvironment(v.Addr().Interface())
	}
}

func (w *secretWalker) checkEnvironment(v any) {
	if env, ok := v.(Environment); ok && env.IsProd() {
		w.production = true
	} else if env, ok := v.(SecretEnvironment); ok && env.StrictSecrets() {
		w.strict = true
	}
}

// isNilRef 判断值是否为 nil 指针或 nil 接口（对其调用值接收者方法会 panic）。
func isNilRef(v reflect.Value) bool {
	return (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) && v.IsNil()
}

// checkSecretsOnLoad 在预发布和生产环境执行完整检查，其他环境只检查标签和指纹清单格式。
func checkSecretsOnLoad(target any, policy SecretPolicy) error {
	w := collectSecrets(target)
	if w.production || w.strict {
		if err := w.check(policy); err != nil {
			env := "预发布"
			if w.production {
				env = "生产"
			}
			return fmt.Errorf("conf: %s环境密钥检查未通过，拒绝启动: %w", env, err)
		}
		return nil
	}
	if len(w.errs) > 0 {
		return fmt.Errorf("conf: %w", errors.Join(w.errs...))
	}
	_, err := (SecretPolicy{DenySHA256: w.denySHA256}).denyList()
	return err
}
