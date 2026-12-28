package rulecommand

import (
	"crypto/sha256"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"
)

// RetryWindow 与 command 的首次尝试起算去重上限一致。接收端承诺还应覆盖其网络和协议重投期限。
const RetryWindow = 10 * time.Minute

// Targets 为部署时提供、所有副本一致且只有运维可修改的审核清单。空清单不允许任何规则命令。
type Targets struct {
	Revision int64    `koanf:"revision"`
	Entries  []Target `koanf:"entries"`
}

// Target 精确绑定租户、产品、版本和具体操作。验收证据保存在受控环境，配置中只保留摘要。
type Target struct {
	TenantID       string        `koanf:"tenant_id"`
	ProductID      string        `koanf:"product_id"`
	ModelVersion   int64         `koanf:"model_version"`
	ScriptVersion  int64         `koanf:"script_version"`
	Kind           string        `koanf:"kind"`
	Identifier     string        `koanf:"identifier"`
	Risk           string        `koanf:"risk"`
	DedupKey       string        `koanf:"dedup_key"`
	DedupRetention time.Duration `koanf:"dedup_retention"`
	RetryHorizon   time.Duration `koanf:"retry_horizon"`
	EvidenceSHA256 string        `koanf:"evidence_sha256"`
}

// Selection 由已校验的动作和产品快照构造。set 可带多个属性，invoke 和 message 各限一个目标。
type Selection struct {
	TenantID, ProductID         string
	ModelVersion, ScriptVersion int64
	Kind                        string
	Identifiers                 []string
}

// Approval 记录用户预览所需的风险、重复提示和派发时需冻结的摘要。
type Approval struct {
	Digest    [32]byte
	Dangerous bool
	MayRepeat bool
	VerifyKey bool
}

type key struct {
	tenant, product string
	model, script   int64
	kind, id        string
}

var (
	fullDigest = regexp.MustCompile(`^[a-f0-9]{64}$`)
	path       = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}(/[A-Za-z0-9_-]{1,64}){0,4}$`)
	field      = regexp.MustCompile(`^([A-Za-z0-9_-]{1,64}:)?[A-Za-z0-9_-]{1,64}$`)
)

func (t Target) valid() bool {
	if !validID(t.TenantID) || !validID(t.ProductID) || t.ModelVersion < 0 || t.ScriptVersion < 0 ||
		!fullDigest.MatchString(t.EvidenceSHA256) || (t.Risk != "normal" && t.Risk != "dangerous") {
		return false
	}
	return t.validIdentifier() && t.validDedup()
}

func (t Target) validIdentifier() bool {
	switch t.Kind {
	case "set", "invoke":
		if t.ModelVersion == 0 || !field.MatchString(t.Identifier) {
			return false
		}
	case "message":
		if len(t.Identifier) > 150 || !path.MatchString(t.Identifier) {
			return false
		}
	default:
		return false
	}
	return true
}

func (t Target) validDedup() bool {
	if t.DedupKey == "" {
		return t.Risk == "normal" && t.DedupRetention == 0 && t.RetryHorizon == 0
	}
	return t.RetryHorizon >= RetryWindow && t.DedupRetention >= t.RetryHorizon &&
		((t.Kind == "message" && t.DedupKey == "action_id") ||
			(t.Kind != "message" && t.DedupKey == "device_message_id"))
}

// Catalog 是已验证的只读清单索引。配置变更需整体重建，禁止给已经冻结的意图更换修订。
type Catalog struct {
	revision int64
	byKey    map[key]Target
}

// Compile 校验清单并生成按精确操作定位的不可变索引。重复项即使同值也拒绝。
func (ts Targets) Compile() (*Catalog, error) {
	if ts.Revision < 0 || (len(ts.Entries) > 0 && ts.Revision == 0) {
		return nil, errors.New("rule_command_targets: 非空清单需要正修订")
	}
	c := &Catalog{revision: ts.Revision, byKey: make(map[key]Target, len(ts.Entries))}
	for i := range ts.Entries {
		t := ts.Entries[i]
		k := key{t.TenantID, t.ProductID, t.ModelVersion, t.ScriptVersion, t.Kind, t.Identifier}
		if _, exists := c.byKey[k]; exists || !t.valid() {
			return nil, fmt.Errorf("rule_command_targets: entries[%d] 重复或缺少合格目标证明", i)
		}
		c.byKey[k] = t
	}
	return c, nil
}

// Validate 校验清单配置。
func (ts Targets) Validate() error {
	_, err := ts.Compile()
	return err
}

// Approve 对一条动作核实全部目标并返回应冻结的摘要。频繁调用方可用 Compile 复用索引。
func (ts Targets) Approve(sel Selection) ([32]byte, error) {
	c, err := ts.Compile()
	if err != nil {
		return [32]byte{}, err
	}
	a, err := c.Check(sel)
	return a.Digest, err
}

// Revision 返回已经编译的清单修订，未配置时为零。
func (c *Catalog) Revision() int64 {
	if c == nil {
		return 0
	}
	return c.revision
}

// Check 逐个核对操作，取最严格的风险要求，所有使用的清单项按标识符排序后加入摘要。
func (c *Catalog) Check(sel Selection) (Approval, error) {
	if c == nil || len(sel.Identifiers) == 0 || len(sel.Identifiers) > 200 ||
		(sel.Kind != "set" && len(sel.Identifiers) != 1) {
		return Approval{}, errors.New("rulecommand: 无效的目标数量")
	}
	var e encoder
	e.strings("starling.rule.command.target.v1", sel.TenantID, sel.ProductID, sel.Kind)
	e.number(c.revision)
	e.number(sel.ModelVersion)
	e.number(sel.ScriptVersion)
	e.number(int64(len(sel.Identifiers)))
	ids := slices.Clone(sel.Identifiers)
	slices.Sort(ids)
	var a Approval
	for i, id := range ids {
		t, ok := c.byKey[key{sel.TenantID, sel.ProductID, sel.ModelVersion, sel.ScriptVersion, sel.Kind, id}]
		if !ok || (i > 0 && id == ids[i-1]) {
			return Approval{}, errors.New("rulecommand: 操作未获批准或标识重复")
		}
		a.Dangerous = a.Dangerous || t.Risk == "dangerous"
		a.MayRepeat = a.MayRepeat || t.DedupKey == ""
		a.VerifyKey = a.VerifyKey || t.DedupKey != ""
		e.strings(id, t.Risk, t.DedupKey, t.EvidenceSHA256)
		e.number(int64(t.DedupRetention))
		e.number(int64(t.RetryHorizon))
	}
	a.Digest = sha256.Sum256(e)
	return a, nil
}

// HasBusinessKey 只认已审核 JSON 结构的顶层 action_id 或 Alink id。缺项、大小写变化和重复键均拒绝。
// 设备使用数字消息 ID 时，可接受与首次分配值完全一致的十进制数字。
func HasBusinessKey(payload []byte, custom bool, expected string) bool {
	var fields map[string]jsontext.Value
	if expected == "" || json.Unmarshal(payload, &fields) != nil {
		return false
	}
	raw := fields["id"]
	if custom {
		raw = fields["action_id"]
	} else if raw.Kind() == '0' {
		return string(raw) == expected
	}
	var actual string
	return json.Unmarshal(raw, &actual) == nil && actual == expected
}
