package conf

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"sort"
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
// 标签取值为逗号分隔的选项：required（默认）、optional、min=N、dsn。
// dsn 表示字段是连接串或 URL（如 postgres://user:pass@host/db、redis://:pass@host、
// "host=… password=…"），字段本身不是密钥：允许为空、允许不含口令，含口令时对内嵌口令执行同样的检查，
// 防止把默认口令写进连接串绕过检查。
// Load 解码完成后，若配置处于生产环境（见 Environment），自动调用 CheckSecrets，不通过即返回错误、拒绝启动；
// 非生产环境只校验标签本身的写法。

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

// WithSecretPolicy 指定 Load 在生产环境下执行密钥检查时使用的策略。
func WithSecretPolicy(p SecretPolicy) Option {
	return func(o *options) { o.secretPolicy = p }
}

// secretSpec 是解析后的 secret 标签。
type secretSpec struct {
	optional  bool
	dsn       bool // 字段是连接串，只检查其中内嵌的口令
	minLength int  // 0 表示使用策略默认值
}

func parseSecretTag(tag string) (secretSpec, error) {
	var spec secretSpec
	var required bool
	for _, opt := range strings.Split(tag, ",") {
		opt = strings.TrimSpace(opt)
		switch {
		case opt == "":
		case opt == "required" || opt == "true":
			required = true
		case opt == "optional":
			spec.optional = true
		case opt == "dsn":
			spec.dsn = true
		case strings.HasPrefix(opt, "min="):
			n, err := strconv.Atoi(strings.TrimPrefix(opt, "min="))
			if err != nil || n < 1 {
				return spec, fmt.Errorf("min 必须为正整数：%q", opt)
			}
			spec.minLength = n
		default:
			return spec, fmt.Errorf("未知选项 %q（可选 required、optional、min=N、dsn）", opt)
		}
	}
	if required && (spec.optional || spec.dsn) {
		return spec, errors.New("required 不能与 optional、dsn 同时使用")
	}
	return spec, nil
}

// secretField 是遍历时发现的一个密钥字段。
type secretField struct {
	path  string
	value string
	spec  secretSpec
}

// CheckSecrets 检查 target 中全部带 secret 标签的字段，返回汇总的错误；错误信息只包含配置键与原因，不含密钥的值。
//
// 检查项：必填字段为空；属于已知默认值或弱口令；包含占位符或开发口令标记；摘要命中 DenySHA256；
// 长度小于要求；不同字符数过少。target 可以是结构体或指向结构体的指针。
func CheckSecrets(target any, policy SecretPolicy) error {
	fields, errs := collectSecrets(target)
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	weak := map[string]struct{}{}
	for _, w := range knownWeakSecrets {
		weak[w] = struct{}{}
	}
	for _, w := range policy.Weak {
		weak[strings.ToLower(w)] = struct{}{}
	}
	deny := map[string]struct{}{}
	for _, d := range policy.DenySHA256 {
		deny[strings.ToLower(d)] = struct{}{}
	}
	minLen := policy.MinLength
	if minLen <= 0 {
		minLen = DefaultSecretMinLength
	}
	for _, f := range fields {
		if problem := secretProblem(f, minLen, weak, deny); problem != "" {
			errs = append(errs, fmt.Errorf("%s: %s", f.path, problem))
		}
	}
	return errors.Join(errs...)
}

// secretProblem 返回密钥值的问题描述；合格时返回空字符串。
func secretProblem(f secretField, minLen int, weak, deny map[string]struct{}) string {
	if f.spec.dsn {
		return dsnProblem(f, minLen, weak, deny)
	}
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
	sum := sha256.Sum256([]byte(f.value))
	if _, ok := deny[hex.EncodeToString(sum[:])]; ok {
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
func dsnProblem(f secretField, minLen int, weak, deny map[string]struct{}) string {
	password, err := dsnPassword(f.value)
	if err != nil {
		return err.Error()
	}
	if password == "" {
		return ""
	}
	inner := f
	inner.value, inner.spec.dsn, inner.spec.optional = password, false, false
	if problem := secretProblem(inner, minLen, weak, deny); problem != "" {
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
func collectSecrets(target any) ([]secretField, []error) {
	w := &secretWalker{}
	v := reflect.ValueOf(target)
	if !v.IsValid() {
		return nil, []error{errors.New("conf: 密钥检查的目标不能为空")}
	}
	w.walk(v, "", 0)
	return w.fields, w.errs
}

type secretWalker struct {
	fields []secretField
	errs   []error
}

func (w *secretWalker) walk(v reflect.Value, path string, depth int) {
	if depth > maxSecretWalkDepth {
		return
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			w.walk(v.Elem(), path, depth+1)
		}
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
		sort.Slice(keys, func(i, j int) bool { return fmt.Sprint(keys[i]) < fmt.Sprint(keys[j]) })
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

// isProduction 判断配置是否处于生产环境：target 本身或其任意层级的导出字段（含嵌入字段、指针）
// 实现 Environment 且 IsProd 返回 true。递归查找保证 app.Config 嵌套在聚合配置（如 allinone）中时
// 检查同样生效，不会因为结构层级变化而静默放行。
func isProduction(target any) bool {
	v := reflect.ValueOf(target)
	if !v.IsValid() {
		return false
	}
	return findProduction(v, 0)
}

func findProduction(v reflect.Value, depth int) bool {
	if depth > maxSecretWalkDepth || isNilRef(v) {
		return false
	}
	if isProdValue(v) {
		return true
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		return findProduction(v.Elem(), depth+1)
	case reflect.Struct:
		t := v.Type()
		for i := range t.NumField() {
			if t.Field(i).IsExported() && findProduction(v.Field(i), depth+1) {
				return true
			}
		}
	default:
	}
	return false
}

// isProdValue 判断 v（或可寻址时的 &v，以支持指针接收者）是否实现 Environment 且处于生产环境。
func isProdValue(v reflect.Value) bool {
	if !v.CanInterface() {
		return false
	}
	if env, ok := v.Interface().(Environment); ok {
		return env.IsProd()
	}
	if v.Kind() != reflect.Pointer && v.CanAddr() {
		if env, ok := v.Addr().Interface().(Environment); ok {
			return env.IsProd()
		}
	}
	return false
}

// isNilRef 判断值是否为 nil 指针或 nil 接口（对其调用值接收者方法会 panic）。
func isNilRef(v reflect.Value) bool {
	return (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) && v.IsNil()
}

// checkSecretsOnLoad 在 Load 中调用：生产环境执行完整检查，其他环境只校验标签写法。
func checkSecretsOnLoad(target any, policy SecretPolicy) error {
	if isProduction(target) {
		if err := CheckSecrets(target, policy); err != nil {
			return fmt.Errorf("conf: 生产环境密钥检查未通过，拒绝启动: %w", err)
		}
		return nil
	}
	if _, errs := collectSecrets(target); len(errs) > 0 {
		return fmt.Errorf("conf: %w", errors.Join(errs...))
	}
	return nil
}
