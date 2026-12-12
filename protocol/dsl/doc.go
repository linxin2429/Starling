// Package dsl 是设备检索 DSL（AIP-160 子集）的解析、校验与规范输出，以及固件版本的「版本序」，只依赖标准库
// （device 设计第 5.5 节、第 5.8 节）。字段白名单与取值类型由调用方以 Schema 给出；DSL 到 SQL 的编译在调用方。
//
// # 文法
//
//	filter      = ws expression ws EOF ;
//	expression  = sequence { ws "AND" ws sequence } ;   (* AND 优先级最低 *)
//	sequence    = factor { ws "OR" ws factor } ;        (* OR 高于 AND *)
//	factor      = [ "NOT" ws ] term ;
//	term        = "(" ws expression ws ")" | comparison ;
//	comparison  = field ws comparator ws value ;
//	field       = name | name "." key ;
//	name        = lower { lower | digit | "_" } ;
//	key         = ( letter | "_" ) { letter | digit | "_" } ;   (* 1～64 字节 *)
//	comparator  = "=" | "!=" | "<" | "<=" | ">" | ">=" | ":" ;
//	value       = string | bare ;
//	string      = '"' { char | "\" ( '"' | "\" | "*" ) } '"' ;
//	bare        = ( letter | "_" | "*" ) { letter | digit | "_" } ;
//	ws          = { " " | "\t" } ;
//
// 关键字 AND、OR、NOT 只认大写，且只在作为完整单词（[A-Za-z0-9_] 的最长连续串）出现时是关键字。
// 优先级 NOT > OR > AND（a AND b OR c 即 a AND (b OR c)）；AND、OR 左结合。不支持隐式 AND、- 取反、
// 函数调用与数值字面量。
//
// 字符串的 char 为除 " 与 \ 之外、不含控制字符的 UTF-8 字符；以未转义的 * 结尾表示前缀匹配，\* 是字面的星号。
// 裸值 * 只用于 :（存在判断）。
//
// # 校验
//
// Parse 先按文法解析，同时检查字节数、比较个数、括号与 NOT 的层数、单值字节数；再按源码顺序用 Schema
// 校验每个比较的字段、运算符与取值；最后检查规范形式的字节数与层数。错误为 *Error{Pos, Rule, Message}。
//
// # 规范形式
//
// Filter.String 输出规范形式，同义写法得到相同的输出，用于保存动态分组的条件与分页令牌的 FilterHash。
// 规范形式是 Parse 的不动点：Parse(f.String()) 成功，且其 String 与 f.String 相同。
package dsl
