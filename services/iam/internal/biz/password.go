package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// 本文件实现口令策略（设计文档第 14 节「口令与哈希」，T2）：长度 8～128 字符、租户最小长度、字符类别、不含登录名、
// 内嵌常见弱口令表（总是生效）、不得与最近 history_count 次口令相同（逐个比对 argon2id，受哈希并发信号量约束）。
// 新口令写入时维护口令历史（新在前、含当前口令、≤ MaxPasswordHistory）。

// 口令长度与历史的硬边界。
const (
	// MinPasswordLength 是口令的最小字符数（任何租户策略都不能更低）。
	MinPasswordLength = 8
	// MaxPasswordLength 是口令的最大字符数（防止超长输入耗尽 CPU，与 proto 校验一致）。
	MaxPasswordLength = 128
	// MaxPasswordHistory 是保存的口令历史条数上限（iam_user.password_history，含当前口令）。
	MaxPasswordHistory = 24
)

// 口令策略的违反规则（ErrPasswordPolicy 的 metadata rule，与 errors.proto 注释一致）。
const (
	PasswordRuleMaxLength        = "max_length"
	PasswordRuleMinLength        = "min_length"
	PasswordRuleCharacterClasses = "character_classes"
	PasswordRuleContainsUsername = "contains_username"
	PasswordRuleWeak             = "weak_password"
	PasswordRuleReused           = "reused"
)

// Expired 判断口令自 updatedAt 起到 now 是否已超过最长使用期限（MaxAge 为 0 表示不过期）。
func (p PasswordPolicy) Expired(updatedAt, now time.Time) bool {
	return p.MaxAge > 0 && !now.Before(updatedAt.Add(p.MaxAge))
}

// Passwords 校验口令策略并生成新口令的哈希与历史（CreateUser、ResetUserPassword、本人改密、过期改密、bootstrap 共用）。
// 可并发使用。
type Passwords struct {
	hasher PasswordHasher
	weak   WeakPasswordChecker
}

// NewPasswords 创建口令策略。
func NewPasswords(hasher PasswordHasher, weak WeakPasswordChecker) *Passwords {
	return &Passwords{hasher: hasher, weak: weak}
}

// Hasher 返回口令哈希端口（登录校验、NeedsRehash 升级使用）。
func (p *Passwords) Hasher() PasswordHasher { return p.hasher }

// policyViolation 返回违反规则 rule 的 ErrPasswordPolicy（metadata 只有 rule，与 errors.proto 的注释一致）。
func policyViolation(rule string) error {
	return ErrPasswordPolicy.WithMetadata("rule", rule)
}

// Validate 校验口令的静态规则（不做哈希比对），按 max_length、min_length、character_classes、contains_username、
// weak_password 的顺序返回第一个违反的规则（ErrPasswordPolicy，metadata rule）。policy 须为生效策略
// （PolicyBounds.Effective 的结果）；username 为空时不校验 contains_username。
func (p *Passwords) Validate(policy PasswordPolicy, username, password string) error {
	n := utf8.RuneCountInString(password)
	switch {
	case n > MaxPasswordLength:
		return policyViolation(PasswordRuleMaxLength)
	case n < max(policy.MinLength, MinPasswordLength):
		return policyViolation(PasswordRuleMinLength)
	case characterClasses(password) < policy.MinCharacterClasses:
		return policyViolation(PasswordRuleCharacterClasses)
	case policy.ForbidUsername && username != "" &&
		strings.Contains(strings.ToLower(password), strings.ToLower(username)):
		return policyViolation(PasswordRuleContainsUsername)
	case p.weak.IsWeak(password):
		return policyViolation(PasswordRuleWeak)
	}
	return nil
}

// characterClasses 返回口令包含的字符类别数：小写字母、大写字母、数字、其他字符。
func characterClasses(s string) int {
	var lower, upper, digit, other bool
	for _, r := range s {
		switch {
		case unicode.IsLower(r):
			lower = true
		case unicode.IsUpper(r):
			upper = true
		case unicode.IsDigit(r):
			digit = true
		default:
			other = true
		}
	}
	n := 0
	for _, b := range []bool{lower, upper, digit, other} {
		if b {
			n++
		}
	}
	return n
}

// CheckReuse 判断新口令是否与最近 policy.HistoryCount 次口令相同：候选为当前哈希 currentHash 与历史 history
// （新在前）去重后的前 HistoryCount 个，逐个用 argon2id 比对（受哈希并发信号量约束，HistoryCount ≤ 24）。
// 相同时返回 ErrPasswordPolicy（rule = reused）；HistoryCount 为 0 时不比对。哈希格式非法或排队超时返回错误。
func (p *Passwords) CheckReuse(ctx context.Context, policy PasswordPolicy, currentHash string, history []string,
	password string,
) error {
	limit := min(policy.HistoryCount, MaxPasswordHistory)
	if limit <= 0 {
		return nil
	}
	var candidates []string
	for _, h := range append([]string{currentHash}, history...) {
		if h != "" && !slices.Contains(candidates, h) {
			candidates = append(candidates, h)
		}
	}
	for _, h := range candidates[:min(limit, len(candidates))] {
		same, err := p.hasher.Verify(ctx, password, h)
		if err != nil {
			return fmt.Errorf("比对口令历史: %w", err)
		}
		if same {
			return policyViolation(PasswordRuleReused)
		}
	}
	return nil
}

// Prepare 校验新口令（Validate + CheckReuse）并计算哈希，返回写入 UserRepo.SetPassword / InsertUsers 的列值：
// 历史为新哈希在前、接上 currentHash 与原历史（去重，截断到 MaxPasswordHistory）。新建用户传空的 currentHash 与 history。
// changeRequired 为下次登录是否必须改密（管理员创建 / 重置为 true，本人改密为 false）。
func (p *Passwords) Prepare(ctx context.Context, policy PasswordPolicy, username, password, currentHash string,
	history []string, changeRequired bool,
) (PasswordChange, error) {
	if err := p.Validate(policy, username, password); err != nil {
		return PasswordChange{}, err
	}
	if err := p.CheckReuse(ctx, policy, currentHash, history, password); err != nil {
		return PasswordChange{}, err
	}
	hash, err := p.hasher.Hash(ctx, password)
	if err != nil {
		return PasswordChange{}, fmt.Errorf("计算口令哈希: %w", err)
	}
	return PasswordChange{
		Hash: hash, History: nextPasswordHistory(hash, currentHash, history),
		ChangeRequired: changeRequired,
	}, nil
}

// nextPasswordHistory 返回写入新口令后的历史：新哈希在前，接上当前哈希与原历史，去重并截断到 MaxPasswordHistory。
func nextPasswordHistory(hash, currentHash string, history []string) []string {
	out := []string{hash}
	for _, h := range append([]string{currentHash}, history...) {
		if len(out) == MaxPasswordHistory {
			break
		}
		if h != "" && !slices.Contains(out, h) {
			out = append(out, h)
		}
	}
	return out
}
