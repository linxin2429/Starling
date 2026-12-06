package tsl

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

// jkind 是 JSON 值的种类。
type jkind uint8

const (
	jObject jkind = iota + 1
	jArray
	jString
	jNumber
	jBool
	jNull
)

var jkindNames = map[jkind]string{
	jObject: "对象", jArray: "数组", jString: "字符串", jNumber: "数值", jBool: "布尔值", jNull: "null",
}

// jnode 是保留键顺序的 JSON 语法树节点。
type jnode struct {
	kind    jkind
	members []jmember // jObject
	items   []*jnode  // jArray
	text    string    // jString 的值，jNumber 的字面量
	b       bool      // jBool
}

type jmember struct {
	key string
	val *jnode
}

// parseTree 解析 JSON 文档为语法树：检查大小、UTF-8、嵌套深度（对象与数组各计一层）与重复键，
// 并要求文档只含一个值。失败返回描述问题的 Issue。开销与文档大小成线性关系。
func parseTree(doc []byte) (*jnode, *Issue) {
	if len(doc) > MaxDocumentBytes {
		return nil, &Issue{
			Severity: SeverityError, Rule: RuleLimitExceeded,
			Message: fmt.Sprintf("文档 %d 字节，超过上限 %d", len(doc), MaxDocumentBytes),
		}
	}
	if !utf8.Valid(doc) {
		return nil, docIssue(RuleInvalidDocument, "", "文档不是合法的 UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber()
	b := &treeBuilder{dec: dec}
	root, err := b.value(0)
	if err != nil {
		return nil, b.issue(err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, docIssue(RuleInvalidDocument, "", "文档在第一个 JSON 值之后还有内容")
	}
	return root, nil
}

func docIssue(rule, path, msg string) *Issue {
	return &Issue{Severity: SeverityError, Rule: rule, Path: path, Message: msg}
}

// treeBuilder 构建语法树。当前值的路径以分段栈记录、只在报告问题时拼接，使构建开销与键名长度无关。
type treeBuilder struct {
	dec  *json.Decoder
	segs []pathSeg
	fail *Issue
}

// pathSeg 是路径的一段：对象的键，或数组下标（isIndex 为真）。
type pathSeg struct {
	key     string
	index   int
	isIndex bool
}

// path 拼接当前值的路径，形如 properties[0].dataType；键名经 clip 截断。
func (b *treeBuilder) path() string {
	var sb strings.Builder
	for _, s := range b.segs {
		if s.isIndex {
			sb.WriteString("[" + strconv.Itoa(s.index) + "]")
			continue
		}
		if sb.Len() > 0 {
			sb.WriteByte('.')
		}
		sb.WriteString(clip(s.key))
	}
	return sb.String()
}

// errTree 表示 treeBuilder.fail 中已记录了问题。
var errTree = errors.New("tsl: 文档不合法")

func (b *treeBuilder) issue(err error) *Issue {
	if b.fail != nil {
		return b.fail
	}
	return docIssue(RuleInvalidDocument, "", "文档不是合法的 JSON："+err.Error())
}

// failf 以当前路径记录问题。
func (b *treeBuilder) failf(rule, format string, args ...any) error {
	b.fail = docIssue(rule, b.path(), fmt.Sprintf(format, args...))
	return errTree
}

func (b *treeBuilder) value(depth int) (*jnode, error) {
	tok, err := b.dec.Token()
	if err != nil {
		return nil, err
	}
	switch t := tok.(type) {
	case json.Delim:
		if depth+1 > MaxDepth {
			return nil, b.failf(RuleLimitExceeded, "嵌套深度超过上限 %d", MaxDepth)
		}
		if t == '{' {
			return b.object(depth + 1)
		}
		return b.array(depth + 1)
	case string:
		return &jnode{kind: jString, text: t}, nil
	case json.Number:
		return &jnode{kind: jNumber, text: t.String()}, nil
	case bool:
		return &jnode{kind: jBool, b: t}, nil
	default:
		return &jnode{kind: jNull}, nil
	}
}

func (b *treeBuilder) object(depth int) (*jnode, error) {
	n := &jnode{kind: jObject}
	seen := map[string]bool{}
	top := len(b.segs)
	b.segs = append(b.segs, pathSeg{})
	for b.dec.More() {
		tok, err := b.dec.Token()
		if err != nil {
			return nil, err
		}
		key, _ := tok.(string) // 对象内 More 为真时下一个 token 一定是键（解码器保证）
		b.segs[top] = pathSeg{key: key}
		if seen[key] {
			return nil, b.failf(RuleDuplicateKey, "重复的键 %q", clip(key))
		}
		seen[key] = true
		val, err := b.value(depth)
		if err != nil {
			return nil, err
		}
		n.members = append(n.members, jmember{key: key, val: val})
	}
	b.segs = b.segs[:top]
	if _, err := b.dec.Token(); err != nil {
		return nil, err
	}
	return n, nil
}

func (b *treeBuilder) array(depth int) (*jnode, error) {
	n := &jnode{kind: jArray}
	top := len(b.segs)
	b.segs = append(b.segs, pathSeg{isIndex: true})
	for b.dec.More() {
		b.segs[top].index = len(n.items)
		val, err := b.value(depth)
		if err != nil {
			return nil, err
		}
		n.items = append(n.items, val)
	}
	b.segs = b.segs[:top]
	if _, err := b.dec.Token(); err != nil {
		return nil, err
	}
	return n, nil
}

func joinPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}
