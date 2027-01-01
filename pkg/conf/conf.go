// Package conf 加载服务配置，遵循 12-Factor 原则（详见 docs/standards/configuration.md）。
//
// 加载顺序（后者覆盖前者）：
//
//  1. 结构体默认值：调用方在 Load 之前填好；
//  2. YAML 文件：WithFile / WithOptionalFile；
//  3. 环境变量：前缀由 WithEnvPrefix 指定，例如 IOT_DEVICE_；
//  4. Secret 文件：以 _FILE 结尾的环境变量，读取其指向文件的内容作为值，适配 K8s / Docker secret。
//
// 环境变量映射规则：去掉前缀后转小写，双下划线 "__" 表示层级。例如：
//
//	IOT_DEVICE_DB__MAX_CONNS=50          → db.max_conns
//	IOT_DEVICE_DB__PASSWORD_FILE=/run/s  → db.password（值为文件内容）
//
// 结构体字段使用 `koanf:"..."` 标签；time.Duration 支持 "5s" 形式，[]string 支持逗号分隔。
// 若目标实现了 Validator，加载完成后会调用 Validate 做校验。
//
// 带 secret 标签的字段由 CheckSecrets 检查。目标或嵌套字段声明生产环境或开启严格检查时
// （如 app.Config 的 staging 和 prod），Load 会拒绝空值、默认值、弱口令与开发密钥（CFG-50、SEC-05）。
package conf

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-viper/mapstructure/v2"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/confmap"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/v2"
)

const (
	delim      = "."
	nestSep    = "__"
	fileSuffix = "_FILE"
)

// Validator 由配置结构体实现，在加载完成后被调用。
type Validator interface {
	Validate() error
}

type options struct {
	strictKeys  bool
	files       []fileSpec
	envPrefix   string
	envSections map[string]bool
	environ     func() []string
	readFile    func(string) ([]byte, error)
	// secretPolicy 为预发布和生产环境的密钥检查策略。
	secretPolicy SecretPolicy
}

type fileSpec struct {
	path     string
	optional bool
}

// Option 配置 Load 的行为。
type Option func(*options)

// WithStrictKeys 让独立部署的进程拒绝未声明的配置，防止意外继承其他单元的密钥。
func WithStrictKeys() Option {
	return func(o *options) { o.strictKeys = true }
}

// WithFile 加载必需的 YAML 文件，文件不存在时报错。
func WithFile(path string) Option {
	return func(o *options) { o.files = append(o.files, fileSpec{path: path}) }
}

// WithOptionalFile 加载可选的 YAML 文件，文件不存在时忽略；path 为空时不做任何事。
func WithOptionalFile(path string) Option {
	return func(o *options) {
		if path != "" {
			o.files = append(o.files, fileSpec{path: path, optional: true})
		}
	}
}

// WithEnvPrefix 指定环境变量前缀（如 "IOT_DEVICE_"），为空则不读取环境变量。
func WithEnvPrefix(prefix string) Option {
	return func(o *options) { o.envPrefix = prefix }
}

// WithEnvSections 将环境变量限制在指定的顶层配置段（如 "migrate"）或完整键（如 "audit.retention"）。
// 先筛选再读取 *_FILE。不指定此选项时加载所有段，空列表不加载任何段。YAML 仍按目标结构体解码。
func WithEnvSections(keys ...string) Option {
	allowed := make(map[string]bool, len(keys))
	for _, key := range keys {
		allowed[envKey(key)] = true
	}
	return func(o *options) { o.envSections = allowed }
}

// WithEnviron 替换环境变量来源（仅用于测试）。
func WithEnviron(environ func() []string) Option {
	return func(o *options) { o.environ = environ }
}

// Load 按顺序加载配置到 target（必须为结构体指针），在 target 实现 Validator 时执行校验，
// 处于预发布或生产环境时执行密钥检查。
func Load(target any, opts ...Option) error {
	o := options{environ: os.Environ, readFile: os.ReadFile}
	for _, opt := range opts {
		opt(&o)
	}
	k := koanf.New(delim)
	for _, f := range o.files {
		if err := loadFile(k, f); err != nil {
			return err
		}
	}
	if o.envPrefix != "" {
		values, err := envValues(o)
		if err != nil {
			return err
		}
		if err := k.Load(confmap.Provider(values, delim), nil); err != nil {
			return fmt.Errorf("conf: 加载环境变量: %w", err)
		}
	}
	if err := unmarshal(k, target, o.strictKeys); err != nil {
		return err
	}
	if v, ok := target.(Validator); ok {
		if err := v.Validate(); err != nil {
			return fmt.Errorf("conf: 配置校验失败: %w", err)
		}
	}
	return checkSecretsOnLoad(target, o.secretPolicy)
}

func loadFile(k *koanf.Koanf, f fileSpec) error {
	if _, err := os.Stat(f.path); err != nil {
		if f.optional && errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("conf: 配置文件 %s: %w", f.path, err)
	}
	if err := k.Load(file.Provider(filepath.Clean(f.path)), yaml.Parser()); err != nil {
		return fmt.Errorf("conf: 解析配置文件 %s: %w", f.path, err)
	}
	return nil
}

// envValues 将带前缀的环境变量转换为扁平键值；_FILE 后缀的变量读取文件内容。
func envValues(o options) (map[string]any, error) {
	values := map[string]any{}
	files := map[string]any{}
	for _, kv := range o.environ() {
		name, value, ok := strings.Cut(kv, "=")
		if !ok || !strings.HasPrefix(name, o.envPrefix) {
			continue
		}
		// CLI 已经消费 CONFIG 作为路径。严格模式仅忽略这个保留变量。
		if o.strictKeys && name == o.envPrefix+"CONFIG" {
			continue
		}
		raw, isFile := strings.CutSuffix(strings.TrimPrefix(name, o.envPrefix), fileSuffix)
		key := envKey(raw)
		section, _, _ := strings.Cut(key, delim)
		if key == "" || (o.envSections != nil && !o.envSections[section] && !o.envSections[key]) {
			continue
		}
		if isFile {
			data, err := o.readFile(filepath.Clean(value))
			if err != nil {
				return nil, fmt.Errorf("conf: 读取 secret 文件 %s（来自 %s）: %w", value, name, err)
			}
			files[key] = strings.TrimRight(string(data), "\r\n")
			continue
		}
		values[key] = value
	}
	// CFG-05：同名 *_FILE 始终优先，避免环境变量顺序覆盖已挂载的密钥或拒绝清单。
	maps.Copy(values, files)
	return values, nil
}

func envKey(key string) string {
	return strings.ToLower(strings.ReplaceAll(key, nestSep, delim))
}

func unmarshal(k *koanf.Koanf, target any, strictKeys bool) error {
	err := k.UnmarshalWithConf("", target, koanf.UnmarshalConf{
		Tag: "koanf",
		DecoderConfig: &mapstructure.DecoderConfig{
			DecodeHook: mapstructure.ComposeDecodeHookFunc(
				mapstructure.StringToTimeDurationHookFunc(),
				mapstructure.StringToSliceHookFunc(","),
				mapstructure.TextUnmarshallerHookFunc(),
			),
			Result:           target,
			ErrorUnused:      strictKeys,
			WeaklyTypedInput: true,
			TagName:          "koanf",
		},
	})
	if err != nil {
		return fmt.Errorf("conf: 解码配置: %w", err)
	}
	return nil
}
