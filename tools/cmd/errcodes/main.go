// Command errcodes 从 proto 描述集中收集全部错误原因枚举，检查 reason 全局唯一，并生成错误码文档。
//
// 用法：
//
//	buf build -o .cache/api.binpb                     # 在 api/ 下执行，描述集需包含源码注释（buf 默认包含）
//	errcodes -descriptor-set .cache/api.binpb -out docs/api/error-codes.md          # 生成文档（make proto）
//	errcodes -descriptor-set .cache/api.binpb -out docs/api/error-codes.md -check   # 只校验（make lint-proto）
//
// 被 (iot.common.v1.error_default_code) 标注的枚举视为错误原因枚举，reason 与 code 的推导规则与
// protoc-gen-go-errors 相同（见 tools/internal/errorenum）。检查项：
//
//   - 枚举值必须以枚举名对应的前缀开头（与插件一致）；
//   - reason 符合 ERR-01 的格式；
//   - reason 跨全部 proto 包唯一（ERR-02），且不得占用 pkg/errorx 的保留 reason（UNKNOWN、CANCELED）；
//   - 枚举值选项 (iot.common.v1.http_status) 只出现在 iot.common.v1.CommonErrorReason 中，取值 400–599（ERR-07）。
//
// 文档的「HTTP 状态」列优先取 http_status 标注，未标注时按错误类别推算。
//
// 退出码：0 通过；1 检查不通过或文档与 proto 不一致；2 参数或输入错误。
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/linxin2429/Starling/tools/internal/errorenum"
)

// reserved 是 pkg/errorx 内置、不在任何 proto 枚举中的 reason，proto 中不得重名。
var reserved = map[string]string{
	"UNKNOWN":  "pkg/errorx 用于无法识别的枚举值，生成的 Reason() 也以它兜底",
	"CANCELED": "pkg/errorx 用于 context.Canceled 的转换",
}

// httpStatusEnum 是唯一允许标注 http_status 的错误枚举（ERR-07：HTTP 入口传输类 reason）。
const httpStatusEnum = "iot.common.v1.CommonErrorReason"

// 描述符中各字段的字段号，用于拼接 SourceCodeInfo 的路径。
const (
	fileMessageTypeField = 4 // FileDescriptorProto.message_type
	fileEnumTypeField    = 5 // FileDescriptorProto.enum_type
	msgNestedTypeField   = 3 // DescriptorProto.nested_type
	msgEnumTypeField     = 4 // DescriptorProto.enum_type
	enumValueField       = 2 // EnumDescriptorProto.value
)

// entry 是一个错误原因。
type entry struct {
	reason     string
	code       int32
	httpStatus int32  // http_status 标注的固定北向状态；0 表示未标注
	value      string // 枚举值全名，如 COMMON_ERROR_REASON_NOT_FOUND
	comment    string
	deprecated bool
}

// northboundStatus 返回北向 REST 的 HTTP 状态：有 http_status 标注时取标注值，否则按错误类别推算。
func (en entry) northboundStatus() int {
	if en.httpStatus != 0 {
		return int(en.httpStatus)
	}
	return errorenum.HTTPStatus(en.code)
}

// errorEnum 是一个错误原因枚举。
type errorEnum struct {
	pkg         string // proto 包名
	name        string // 相对包的枚举名（嵌套枚举形如 Outer.Inner）
	file        string
	comment     string
	defaultCode int32
	entries     []entry
}

func (e *errorEnum) fullName() string {
	if e.pkg == "" {
		return e.name
	}
	return e.pkg + "." + e.name
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run 执行检查与生成，返回进程退出码。
func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("errcodes", flag.ContinueOnError)
	fs.SetOutput(stderr)
	descPath := fs.String("descriptor-set", "", "buf build 生成的描述集文件（需包含源码注释）")
	out := fs.String("out", "", "错误码文档路径，如 docs/api/error-codes.md")
	check := fs.Bool("check", false, "只校验文档与 proto 一致，不写文件")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *descPath == "" || *out == "" {
		fmt.Fprintln(stderr, "errcodes: 必须指定 -descriptor-set 与 -out")
		return 2
	}
	set, err := loadDescriptorSet(*descPath)
	if err != nil {
		fmt.Fprintln(stderr, "errcodes:", err)
		return 2
	}
	enums, err := collect(set)
	if err != nil {
		fmt.Fprintln(stderr, "errcodes:", err)
		return 1
	}
	if errs := validate(enums); len(errs) > 0 {
		for _, e := range errs {
			fmt.Fprintln(stderr, "✗", e)
		}
		return 1
	}
	doc := render(enums)
	if *check {
		return checkDoc(*out, doc, stdout, stderr)
	}
	if err := writeDoc(*out, doc); err != nil {
		fmt.Fprintln(stderr, "errcodes:", err)
		return 2
	}
	fmt.Fprintf(stdout, "✓ reason 全局唯一（%d 个），已生成 %s\n", countReasons(enums), *out)
	return 0
}

func loadDescriptorSet(path string) (*descriptorpb.FileDescriptorSet, error) {
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("读取描述集: %w", err)
	}
	// buf 的 Image 与 FileDescriptorSet 线格式兼容，多出的 buf 扩展字段作为未知字段忽略。
	set := &descriptorpb.FileDescriptorSet{}
	if err := proto.Unmarshal(data, set); err != nil {
		return nil, fmt.Errorf("解析描述集 %s: %w", path, err)
	}
	return set, nil
}

func checkDoc(path string, want []byte, stdout, stderr io.Writer) int {
	got, err := os.ReadFile(filepath.Clean(path))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		fmt.Fprintln(stderr, "errcodes:", err)
		return 2
	}
	if !bytes.Equal(got, want) {
		fmt.Fprintf(stderr, "✗ %s 与 proto 中的错误枚举不一致，请执行 make proto 并提交\n", path)
		return 1
	}
	fmt.Fprintf(stdout, "✓ reason 全局唯一，%s 与 proto 一致\n", path)
	return 0
}

func writeDoc(path string, doc []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return fmt.Errorf("创建目录: %w", err)
	}
	if err := os.WriteFile(path, doc, 0o600); err != nil {
		return fmt.Errorf("写入 %s: %w", path, err)
	}
	return nil
}

// collect 收集描述集中的全部错误原因枚举，按包名、枚举名排序。
func collect(set *descriptorpb.FileDescriptorSet) ([]*errorEnum, error) {
	var enums []*errorEnum
	for _, f := range set.GetFile() {
		comments := commentIndex(f)
		visit := func(e *descriptorpb.EnumDescriptorProto, name string, path []int32) error {
			ee, err := convertEnum(f, e, name, path, comments)
			if err != nil || ee == nil {
				return err
			}
			enums = append(enums, ee)
			return nil
		}
		for i, e := range f.GetEnumType() {
			if err := visit(e, e.GetName(), appendPath(nil, fileEnumTypeField, i)); err != nil {
				return nil, err
			}
		}
		for i, m := range f.GetMessageType() {
			if err := walkMessage(m, m.GetName(), appendPath(nil, fileMessageTypeField, i), visit); err != nil {
				return nil, err
			}
		}
	}
	sort.Slice(enums, func(i, j int) bool {
		if enums[i].pkg != enums[j].pkg {
			return enums[i].pkg < enums[j].pkg
		}
		return enums[i].name < enums[j].name
	})
	return enums, nil
}

// walkMessage 递归访问消息中嵌套的枚举。
func walkMessage(m *descriptorpb.DescriptorProto, name string, path []int32,
	visit func(*descriptorpb.EnumDescriptorProto, string, []int32) error,
) error {
	for i, e := range m.GetEnumType() {
		if err := visit(e, name+"."+e.GetName(), appendPath(path, msgEnumTypeField, i)); err != nil {
			return err
		}
	}
	for i, n := range m.GetNestedType() {
		if err := walkMessage(n, name+"."+n.GetName(), appendPath(path, msgNestedTypeField, i), visit); err != nil {
			return err
		}
	}
	return nil
}

func appendPath(path []int32, field int32, idx int) []int32 {
	out := make([]int32, 0, len(path)+2)
	return append(append(out, path...), field, int32(idx)) //nolint:gosec // 下标远小于 int32 上限
}

// convertEnum 把带错误注解的枚举转换为 errorEnum；未标注的枚举返回 nil。
func convertEnum(f *descriptorpb.FileDescriptorProto, e *descriptorpb.EnumDescriptorProto, name string,
	path []int32, comments map[string]string,
) (*errorEnum, error) {
	defaultCode, ok := errorenum.CodeOption(e.GetOptions(), errorenum.FieldErrorDefaultCode)
	if !ok {
		return nil, nil //nolint:nilnil // 非错误原因枚举，调用方跳过
	}
	ee := &errorEnum{
		pkg:         f.GetPackage(),
		name:        name,
		file:        f.GetName(),
		comment:     comments[pathKey(path)],
		defaultCode: defaultCode,
	}
	for i, v := range e.GetValue() {
		if v.GetNumber() == 0 {
			continue
		}
		reason, err := errorenum.Reason(e.GetName(), v.GetName())
		if err != nil {
			return nil, fmt.Errorf("%s（%s）: %w", ee.fullName(), ee.file, err)
		}
		code, ok := errorenum.CodeOption(v.GetOptions(), errorenum.FieldErrorCode)
		if !ok {
			code = defaultCode
		}
		httpStatus, _ := errorenum.HTTPStatusOption(v.GetOptions())
		ee.entries = append(ee.entries, entry{
			reason:     reason,
			code:       code,
			httpStatus: httpStatus,
			value:      v.GetName(),
			comment:    comments[pathKey(appendPath(path, enumValueField, i))],
			deprecated: v.GetOptions().GetDeprecated(),
		})
	}
	return ee, nil
}

// commentIndex 返回「路径 → 前置注释」索引。
func commentIndex(f *descriptorpb.FileDescriptorProto) map[string]string {
	idx := map[string]string{}
	for _, loc := range f.GetSourceCodeInfo().GetLocation() {
		if c := loc.GetLeadingComments(); c != "" {
			idx[pathKey(loc.GetPath())] = normalizeComment(c)
		}
	}
	return idx
}

func pathKey(path []int32) string {
	parts := make([]string, len(path))
	for i, p := range path {
		parts[i] = strconv.Itoa(int(p))
	}
	return strings.Join(parts, ".")
}

// normalizeComment 把多行注释合并为一行，便于放入表格：
// 两侧都是 ASCII 字符时以空格连接，涉及中文等非 ASCII 字符时直接连接。
func normalizeComment(c string) string {
	var b strings.Builder
	prev := ""
	for _, l := range strings.Split(c, "\n") {
		l = strings.TrimSpace(l)
		if l == "" {
			continue
		}
		if prev != "" {
			last, _ := utf8.DecodeLastRuneInString(prev)
			first, _ := utf8.DecodeRuneInString(l)
			if last < utf8.RuneSelf && first < utf8.RuneSelf {
				b.WriteByte(' ')
			}
		}
		b.WriteString(l)
		prev = l
	}
	return b.String()
}

// validate 检查 reason 格式、保留字与全局唯一性，返回全部问题。
func validate(enums []*errorEnum) []error {
	var errs []error
	seen := map[string]string{} // reason → 首次出现的位置
	for _, ee := range enums {
		for _, en := range ee.entries {
			where := fmt.Sprintf("%s.%s（%s）", ee.pkg, en.value, ee.file)
			if !errorenum.ValidReason(en.reason) {
				errs = append(errs, fmt.Errorf("reason %q 格式非法（ERR-01：UPPER_SNAKE_CASE，3–63 个字符）：%s", en.reason, where))
			}
			if why, ok := reserved[en.reason]; ok {
				errs = append(errs, fmt.Errorf("reason %q 为保留字（%s）：%s", en.reason, why, where))
			}
			errs = append(errs, checkHTTPStatus(ee, en, where)...)
			if first, ok := seen[en.reason]; ok {
				errs = append(errs, fmt.Errorf("reason %q 重复（ERR-02 要求全平台唯一）：%s 与 %s", en.reason, first, where))
				continue
			}
			seen[en.reason] = where
		}
	}
	return errs
}

// checkHTTPStatus 检查 http_status 标注（ERR-07）：只允许出现在 CommonErrorReason 中，取值 400–599。
func checkHTTPStatus(ee *errorEnum, en entry, where string) []error {
	if en.httpStatus == 0 {
		return nil
	}
	var errs []error
	if ee.fullName() != httpStatusEnum {
		errs = append(errs, fmt.Errorf("http_status 只允许标注在 %s 中（ERR-07）：%s", httpStatusEnum, where))
	}
	if !errorenum.ValidHTTPStatus(en.httpStatus) {
		errs = append(errs, fmt.Errorf("http_status %d 非法，只允许 400–599（ERR-07）：%s", en.httpStatus, where))
	}
	return errs
}

func countReasons(enums []*errorEnum) int {
	n := 0
	for _, ee := range enums {
		n += len(ee.entries)
	}
	return n
}

// render 生成错误码文档（Markdown）。输出只依赖输入，保证生成结果稳定。
func render(enums []*errorEnum) []byte {
	var b bytes.Buffer
	b.WriteString("# 错误码一览\n\n")
	b.WriteString("<!-- 本文件由 tools/cmd/errcodes 根据 api/proto 生成，请勿手工修改；修改 proto 后执行 make proto 更新。 -->\n\n")
	b.WriteString("本文列出平台全部错误原因（reason），由 `make proto` 从 proto 描述集生成；")
	b.WriteString("`make lint-proto` 与 `make check-generated` 会校验 reason 全局唯一、本文与 proto 一致。")
	b.WriteString("错误模型、HTTP 映射与新增 reason 的流程见 [错误码规范](../standards/error-codes.md)。\n\n")
	fmt.Fprintf(&b, "- 错误枚举 %d 个，reason %d 个。\n", len(enums), countReasons(enums))
	b.WriteString("- reason 在全平台唯一（ERR-02）；")
	keys := make([]string, 0, len(reserved))
	for k := range reserved {
		keys = append(keys, "`"+k+"`")
	}
	sort.Strings(keys)
	b.WriteString(strings.Join(keys, "、"))
	b.WriteString(" 由 `pkg/errorx` 保留，不得在 proto 中定义。\n")
	b.WriteString("- 「HTTP 状态」为北向 REST 返回的状态码：默认由错误类别决定（`errorx.Code.HTTPStatus`），")
	b.WriteString("标注 `http_status` 的 reason 使用固定状态码。\n")

	for i, ee := range enums {
		if i == 0 || ee.pkg != enums[i-1].pkg {
			fmt.Fprintf(&b, "\n## %s\n", displayPkg(ee.pkg))
		}
		fmt.Fprintf(&b, "\n### %s\n\n", ee.name)
		fmt.Fprintf(&b, "- 定义：`%s` 中的 `%s`\n", ee.file, ee.fullName())
		fmt.Fprintf(&b, "- 默认类别：`%s`\n", errorenum.CodeName(ee.defaultCode))
		if ee.comment != "" {
			fmt.Fprintf(&b, "- 说明：%s\n", escapeCell(ee.comment))
		}
		b.WriteString("\n| reason | 类别 | HTTP 状态 | 说明 |\n|---|---|---|---|\n")
		for _, en := range ee.entries {
			desc := escapeCell(en.comment)
			if en.deprecated {
				desc = strings.TrimSpace("**已废弃**。" + desc)
			}
			fmt.Fprintf(&b, "| `%s` | `%s` | %d | %s |\n",
				en.reason, errorenum.CodeName(en.code), en.northboundStatus(), desc)
		}
	}
	return b.Bytes()
}

func displayPkg(pkg string) string {
	if pkg == "" {
		return "（无包名）"
	}
	return pkg
}

// escapeCell 把注释转换为可以安全放入 Markdown 表格单元格的文本：
// 转义管道符；反引号代码片段之外的 _ 与 * 也转义，避免被解析为强调（如 FOO_BAR_ 前缀）。
func escapeCell(s string) string {
	var b strings.Builder
	inCode := false
	for _, r := range s {
		switch {
		case r == '`':
			inCode = !inCode
		case r == '|':
			b.WriteByte('\\')
		case !inCode && (r == '_' || r == '*'):
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}
