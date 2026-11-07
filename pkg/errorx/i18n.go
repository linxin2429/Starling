package errorx

import (
	"sort"
	"strconv"
	"strings"
	"sync"
)

// 平台支持的语言标签（BCP 47）。
const (
	LangZhCN = "zh-CN"
	LangEnUS = "en-US"
)

// Catalog 为错误原因提供多语言消息模板。
//
// 模板中的 {key} 占位符会被错误 Metadata 中同名键的值替换，例如：
//
//	"设备 {device_id} 不存在" + metadata{"device_id": "d1"} → "设备 d1 不存在"
//
// Catalog 并发安全，通常在服务启动时注册、运行期只读。
type Catalog struct {
	mu   sync.RWMutex
	msgs map[string]map[string]string // lang → reason → template
}

// NewCatalog 创建空的消息目录。
func NewCatalog() *Catalog {
	return &Catalog{msgs: map[string]map[string]string{}}
}

// Register 为语言 lang 注册一批 reason → 模板。
func (c *Catalog) Register(lang string, msgs map[string]string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.msgs[lang]
	if !ok {
		m = make(map[string]string, len(msgs))
		c.msgs[lang] = m
	}
	for k, v := range msgs {
		m[k] = v
	}
}

// Languages 返回已注册的语言列表（已排序）。
func (c *Catalog) Languages() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.msgs))
	for l := range c.msgs {
		out = append(out, l)
	}
	sort.Strings(out)
	return out
}

// Localize 按语言优先级返回本地化消息；均未注册时回退为错误的默认消息。
func (c *Catalog) Localize(e *Error, langs ...string) string {
	if e == nil {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, lang := range langs {
		if tpl, ok := c.msgs[lang][e.reason]; ok {
			return render(tpl, e.metadata)
		}
	}
	return e.message
}

func render(tpl string, md map[string]string) string {
	if len(md) == 0 || !strings.Contains(tpl, "{") {
		return tpl
	}
	pairs := make([]string, 0, len(md)*2)
	for k, v := range md {
		pairs = append(pairs, "{"+k+"}", v)
	}
	return strings.NewReplacer(pairs...).Replace(tpl)
}

// ParseAcceptLanguage 解析 HTTP Accept-Language 头，按权重从高到低返回与 supported 匹配的语言。
// 匹配规则：完全匹配优先，其次按主语言子标签匹配（如 "zh" 匹配 "zh-CN"）。
func ParseAcceptLanguage(header string, supported ...string) []string {
	type cand struct {
		tag string
		q   float64
		idx int
	}
	var cands []cand
	for i, part := range strings.Split(header, ",") {
		tag, params, _ := strings.Cut(strings.TrimSpace(part), ";")
		if tag == "" {
			continue
		}
		q := 1.0
		if v, ok := strings.CutPrefix(strings.TrimSpace(params), "q="); ok {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				q = f
			}
		}
		cands = append(cands, cand{tag: tag, q: q, idx: i})
	}
	sort.SliceStable(cands, func(i, j int) bool { return cands[i].q > cands[j].q })
	var out []string
	seen := map[string]bool{}
	for _, cd := range cands {
		if m := matchLang(cd.tag, supported); m != "" && !seen[m] && cd.q > 0 {
			seen[m] = true
			out = append(out, m)
		}
	}
	return out
}

func matchLang(tag string, supported []string) string {
	for _, s := range supported {
		if strings.EqualFold(s, tag) {
			return s
		}
	}
	primary, _, _ := strings.Cut(tag, "-")
	for _, s := range supported {
		sp, _, _ := strings.Cut(s, "-")
		if strings.EqualFold(sp, primary) {
			return s
		}
	}
	return ""
}
