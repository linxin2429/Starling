# 0060 P1 device 前置 P-D3：protocol/dsl、identity、tag

| 项目 | 内容 |
|---|---|
| 编号 | 0060 |
| 日期 | 2026-12-11 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) §5.2、§5.4、§5.5、§5.8、§17、§19（P-D3）、D2、D12；[0057](0057-device-design-and-contracts.md)（设计与契约）；[设备协议](protocol/device-protocol-v1.md) §2.1、§4.7、§7.3；[testing](standards/testing.md) TEST-32～TEST-34；[dependency-management](standards/dependency-management.md) DEP-02 |

## 一、计划

### 1.1 背景与目标

device 服务（0057 设计）的设备检索、动态分组、导出与设备集合解析共用一种检索 DSL；设备身份（`productKey`、`deviceName`、ClientId）与标签规则被 device、connector、SDK、模拟器共用。设计第 5.8 节把这些规则放进零依赖的 `protocol` 模块，作为 device T1 之前的前置任务 P-D3。

目标：交付第 5.8 节列出的 `protocol/dsl`、`protocol/identity`、`protocol/tag` 全部 API 与 fuzz，`protocol/topic` 改用 `identity.ValidateProductKey`，满足第 17 节 protocol 行的验收。

### 1.2 范围

- 做：
  - `protocol/dsl`：第 5.5.1 节文法的解析器（AIP-160 子集）；按 `Schema` 校验字段、运算符与取值（枚举、UUID 资源名、RFC 3339、版本串，以及字段自带的格式校验）；第 5.5.4 节的上限与 `rule`；第 5.5.6 节的规范形式 `Filter.String()`；前序遍历 `Walk`；第 5.5.7 节的版本序 `CompareVersion` 与保序编码 `VersionKey`。
  - `protocol/identity`：`ValidateProductKey`、`ValidateDeviceName`、`ClientID`、`ParseClientID`，以及 DSL 前缀匹配所需的 `ValidateDeviceNamePrefix`。
  - `protocol/tag`：`ValidateKey`、`IsReserved`、`ValidateValue`、`ValidateSet`。
  - `protocol/topic`：未导出的 `validProductKey` 改为调用 `identity.ValidateProductKey`；`topic.MaxDeviceNameBytes` 保留，与 `identity.MaxDeviceNameBytes` 对照测试。
  - `protocol/doc.go` 登记新子包。
  - 单测（第 17 节 protocol 行全部条目）与 fuzz（第 5.8 节四个目标）。
- 不做：
  - DSL 到 SQL 的编译器 `dslsql`（device T2）；设备字段白名单的 `Schema` 实例（device biz，T2）。
  - `group` 相关的规则（`too_many_groups`、`group_not_found`、`group_in_group_filter`）：需要查询分组，由 device biz 在 `Parse` 之后用 `Walk` 判定。
  - 设备签名包（协议 §2.5，移交 P2 connector，设计 L-05）。

### 1.3 方案要点

- **零依赖**：三个包只用标准库，`protocol/go.mod` 不变；`dsl` 与 `topic` 引用同模块的 `identity`。
- **解析分两遍**：第一遍按文法做递归下降，同时检查字节数、比较个数、括号与 `NOT` 的层数、单值字节数，嵌套层数在递归前检查，栈深有上界；第二遍按源码顺序逐个比较校验字段、运算符与取值。语法错误先于语义错误报告。所有错误为 `*dsl.Error{Pos, Rule, Message}`，`Message` 不回显取值。
- **关键字按整词识别**：`AND`、`OR`、`NOT` 只在作为完整的单词（`[A-Za-z0-9_]` 的最长连续串）出现时是关键字，`NOTx`、`STATE_ONLINEAND` 都是普通单词；关键字只认大写。
- **规范形式**：比较与 `AND` / `OR` 两侧各一个空格；字符串统一双引号，只在 `"`、`\` 与位于末尾的字面 `*` 处转义；`AND` 下的 `OR`、`OR` 下的 `AND`、`NOT` 下的复合表达式加括号，其余括号去掉（`AND`、`OR` 各自可结合）；`NOT` 下的 `NOT` 写作 `NOT (NOT …)`（文法不允许连续 `NOT`）。
- **不动点的保证**：规范形式可能比输入长（补空格、补混用处的括号）或更深（混用处补括号）。`Parse` 对规范形式同样检查字节数与深度上限，超出时报 `too_long` / `too_deep`，因此任何被接受的输入，其规范形式也被接受且再次规范化后不变。
- **版本序编码**：按 `.`、`-` 切段（`+` 之后为构建元数据，不参与比较）；数字段编码为 `0x01` + 4 字节大端，非数字段编码为 `0x02` + 原字节 + `0x00`；末尾取值为 0 的数字段去掉（缺失段视为 0）。编码无前缀歧义，字节序与逐段比较一致。
- **标签与身份的错误**：`identity` 返回哨兵错误（`ErrInvalidProductKey` 等）；`tag` 返回带 `Rule` 与（合法时的）`Key` 的 `*tag.Error`，biz 据此生成 `field.tags` 与 `rule`，不回显取值。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无（新增库；device T1 起使用） |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |
| 共享库 | `protocol` 模块新增 3 个子包；`protocol/topic` 内部实现改为复用 `identity`，对外行为不变 |

### 1.5 风险与回滚

- DSL 的规范形式会写入动态分组与分页令牌的 `FilterHash`，上线后改变输出等于改变存储值；单测以 golden 用例固定规范输出。
- 版本序编码会在 P4 写入 `device.fw_version_key`，编码在 P1 冻结；单测固定若干编码字节。
- 回滚：回退本次提交；目前没有调用方。

### 1.6 验证方式

- `protocol` 模块内 `go build ./...`、`go vet ./...`、`go test -race -shuffle=on ./...`，覆盖率 ≥ 80%（三个新包各自 ≥ 80%）。
- fuzz 各目标运行 ≥ 60s 无失败：`FuzzParse`、`FuzzVersionKey`、`FuzzParseClientID`、`FuzzValidateKey`，以及 `topic` 的 `FuzzValidateUserClass` 回归。
- `golangci-lint run ./...` 在 `protocol` 目录下 0 问题。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `protocol/dsl/doc.go` | 包文档：文法、校验顺序、规范形式 |
| 新增 | `protocol/dsl/ast.go` | `Op`、`ValueKind`、`Value`、`Expr`（`*And`、`*Or`、`*Not`、`*Compare`，带 `Pos()`）、`Walk` |
| 新增 | `protocol/dsl/schema.go` | 上限常量、`FieldType`、`Field`、`Schema`、`Limits`；Schema 定义检查；按字段校验运算符与取值（含 RFC 3339 严格校验） |
| 新增 | `protocol/dsl/parse.go` | `Filter`、`Parse`：递归下降解析、上限检查、语义校验、规范形式的上限检查 |
| 新增 | `protocol/dsl/format.go` | `Filter.String` 规范形式；规范形式层数检查 |
| 新增 | `protocol/dsl/error.go` | `Error{Pos, Rule, Message}` 与 9 个 `Rule*` 常量 |
| 新增 | `protocol/dsl/version.go` | `CompareVersion`、`VersionKey`、`ErrInvalidVersion` |
| 新增 | `protocol/dsl/helpers_test.go`、`parse_test.go`、`schema_test.go`、`version_test.go`、`fuzz_test.go` | 设备字段白名单的测试 Schema；文法、优先级、转义、前缀、上限边界（含规范形式的层数与字节数边界）、每个 `rule`、Schema 定义错误、RFC 3339 时间、不动点、版本序与编码 golden；`FuzzParse`、`FuzzVersionKey` |
| 新增 | `protocol/identity/identity.go` | 身份常量、`ValidateProductKey`、`ValidateDeviceName`、`ValidateDeviceNamePrefix`、`ClientID`、`ParseClientID` 与哨兵错误 |
| 新增 | `protocol/identity/identity_test.go`、`fuzz_test.go` | 字符集与长度边界、ClientId 拆分；`FuzzParseClientID` |
| 新增 | `protocol/tag/tag.go` | 标签常量、`ValidateKey`、`IsReserved`、`ValidateValue`、`ValidateSet`、`Error{Rule, Key, Message}` |
| 新增 | `protocol/tag/tag_test.go`、`fuzz_test.go` | 键、保留前缀、值、条数 100 / 101、合计 4096 / 4097 字节；`FuzzValidateKey` |
| 新增 | `docs/0060-protocol-dsl-identity-tag.md` | 本记录 |
| 修改 | `protocol/topic/topic.go` | 删除 `validProductKey` 与私有长度常量，改用 `identity.ValidateProductKey`、`identity.MaxProductKeyBytes`；对外行为不变 |
| 修改 | `protocol/topic/topic_test.go` | `TestDeviceNameBoundMatchesIdentity`：`topic.MaxDeviceNameBytes` 与 `identity.MaxDeviceNameBytes` 对照 |
| 修改 | `protocol/doc.go` | 登记 `identity`、`tag`、`dsl` |
| 修改 | `docs/design/device.md` | 第 5.5.1～5.5.7 节、第 5.8 节按 2.2 的决定描述实现后的有效行为；第 19 节末尾登记勘误 |

`protocol/go.mod` 未改动，仍只依赖标准库。

### 2.2 与计划的偏差

与设计第 5.5.4 节的偏差：上限同时作用于输入与其规范形式。规范形式会在 `AND` / `OR` 混用处补括号（计入层数），并在比较与 `AND` / `OR` 两侧补空格（计入字节数），因此源串在 1024 字节、10 层以内，也可能因规范形式超限而报 `too_long`（`Pos` 为 0）/ `too_deep`（`Pos` 为超限节点的位置），`Message` 写明是「规范形式」超限。这样做是为了保证规范形式是不动点（动态分组保存的条件可以再次解析）。该偏差已经设计负责人确认，设计第 5.5.4 节已写明「上限同时作用于输入与其规范形式；规范形式在 AND、OR 混用处补的括号计入层数」，并在 service 的错误映射说明中提示这一点。

以下是设计第 5.5、5.8 节未写明、实现时确定的细节。已经设计负责人确认，并同步修改设计第 5.5.1～5.5.7 节与第 5.8 节，使其描述实现后的有效行为；设计第 19 节末尾登记了勘误：

| 项 | 决定 | 理由 |
|---|---|---|
| `dsl.Field` 新增 `Collection`、`Validate` | `TypeUUID` 的取值为 `"{Collection}/{uuid}"`；`Validate func(Value) bool` 为可选的附加格式校验 | 第 5.5.2 节要求 `group="<裸 ID>"`、productKey 含非法字符等返回 `value_invalid`，第 5.8 节的 `Field` 无法表达集合段与 productKey、deviceName 的字符集 |
| `Schema` 定义检查 | `Parse` 对以下定义错误返回非 `*Error` 的错误：`Limits` 放宽或为负；字段名不符合 `name` 文法；类型未定义；`Ops` 为空或含未定义的运算符；`AllowAny` 与 `OpHas` 不成对；`Prefix` 用于非 `TypeText` 或不含 `OpEq` 的字段；`TypeEnum` 的 `Enum` 为空或含不能写成裸值的取值；`(Name, DynamicKey)` 重复 | 这些定义在运行时永远匹配不到或设置不生效，用户只会看到 `syntax` / `unknown_field` / `operator_not_allowed`；device T2 登记白名单配错时应在第一次解析就失败 |
| 时间格式 | 按 RFC 3339 第 5.6 节 `date-time` 严格校验：`YYYY-MM-DDThh:mm:ss[.小数](Z\|±hh:mm)`，各字段检查范围（偏移小时 00～23），再用 `time.Parse` 检查日期是否存在。`T`、`Z` 只接受大写；不接受闰秒 `60` | `time.Parse(time.RFC3339, …)` 在快速路径失败后退回通用解析，会接受 1 位小时、逗号小数点、偏移 `+24:00`，这些写法会进入规范形式与 `FilterHash`。RFC 允许小写 `t` / `z`，只接受大写使规范形式唯一，并与 `time.RFC3339` 一致，T2 编译器可直接用 `time.Parse` 取值；`time.Parse` 不支持闰秒 |
| `identity.ValidateDeviceNamePrefix` | 新增：1～64 个 deviceName 字符 | `device_name` 的前缀匹配需要校验前缀，`ValidateDeviceName` 要求至少 4 字节 |
| 取值形式 | 枚举只接受裸值；文本、UUID、时间、版本只接受带引号字符串；其他形式为 `value_invalid` | 第 5.5.2 节对 state 写明裸值、对资源名与时间写明带引号；统一后规范形式唯一 |
| UUID 大小写 | 只接受 36 字符小写带连字符形式 | 资源名由 API 输出（小写）；不做大小写归一，规范形式与源串一致 |
| 关键字识别 | `AND`、`OR`、`NOT` 须是完整单词（`[A-Za-z0-9_]` 最长串） | 文法中 `ws` 可为空，按字面会把 `NOTx`、`STATE_ONLINEAND` 拆开；按整词识别没有歧义，`"1"AND`、`NOT(` 仍可用 |
| 只含空白的条件 | 与空串相同，返回 nil Filter | 文法要求至少一个比较；空白视为未填写 |
| `:` 的规范写法 | 与其他比较一样两侧加空格：`tags.region : *` | 第 5.5.6 节「二元运算两侧各一个空格」 |
| `NOT NOT` | 文法不允许连续 `NOT`，`Not{Not{…}}` 规范输出为 `NOT (NOT …)`，不化简 | 遵循文法；化简会改变用户写的结构 |
| `Expr` 接口 | 增加未导出方法，只有本包的 4 种节点实现 | 编译器（`dslsql`）可以对节点做穷尽的类型分支 |
| 版本串格式 | `main [ "+" build ]`，两部分都是以 `.` 或 `-` 分隔的非空段，段只含 `[A-Za-z0-9_]`；不另设长度上限（DSL 中受单值 256 字节约束） | 第 5.5.7 节只给出比较规则，未定义合法字符 |
| `VersionKey` 编码 | 去掉末尾值为 0 的数字段；数字段 `0x01` + 4 字节大端，非数字段 `0x02` + 原字节 + `0x00` | 「1.2 = 1.2.0」要求相等的版本编码相同；golden 用例固定 |
| `tag` 的错误 | `*tag.Error{Rule, Key, Message}`，`Rule` 取 `invalid_key`、`invalid_value`、`too_many`、`too_large`；`Key` 只在键合法而值不合法时填写；`ValidateSet` 按键的字节序检查，结果确定 | biz 生成 `field.tags` 与 `rule`，导入明细的 `detail` 形如 `tags.region: invalid_value` 且不回显取值；保留前缀的 `reserved_key` 由 biz 用 `IsReserved` 判定 |
| `identity` 的错误 | 哨兵错误 `ErrInvalidProductKey`、`ErrInvalidDeviceName`、`ErrInvalidDeviceNamePrefix`、`ErrInvalidClientID`；另导出 `MinProductKeyBytes`、`MaxProductKeyBytes` | 调用方只需区分是哪个标识不合法；`topic` 的长度预算引用 `MaxProductKeyBytes` |
| 动态键字段名 | 测试 Schema 用 `tags`（第 5.5.2 节白名单），不是第 5.8 节 `Compare.Field` 注释中的 `tag` | 白名单与资源字段一致；字段名由调用方的 Schema 决定，`dsl` 不固定 |

与设计终稿的核对：本任务最初依据 0057 的评审稿实现，0057 终稿（提交 `d07fdc0`，含第 3 轮定向复核）提交后，本任务的改动移到该提交之上。终稿相对评审稿的修订集中在查询连接池、按租户的查询并发、`pkg/lro` 与 outbox 的验收条目，第 5.5 节只改动第 5.5.5 节「代价」一条（连接池与并发，属于 device T1、T2），第 5.8 节、第 17 节 protocol 行与第 19 节 P-D3 行没有变化，ADR-0035、ADR-0036 的修订不涉及 `protocol`。逐条核对第 5.5.1～5.5.7 节与第 5.8 节后，实现满足终稿要求，没有需要修改的代码与测试。之后 main 合入 device P-D1（`199e539`，只改 `iam` 与 `pkg/crypto` 的注释文件），本任务的改动再移到该提交之上，没有冲突。

评审处理：

| 发现 | 结论 | 处理 |
|---|---|---|
| `validTime` 用 `time.Parse` 校验，比 RFC 3339 宽松又更严格 | 成立 | 改为按 `date-time` 产生式的严格校验器（见上表「时间格式」）；新增 `TestValidTime`（37 个用例），`TestParseErrors` 补 1 位小时、逗号小数点、`+24:00`、小写 `t` / `z` 四个 `value_invalid` 用例 |
| 规范形式上限是对第 5.5.4 节的收紧，记录却写「无偏差」 | 成立 | 本节开头列为与设计的偏差；`Parse` 文档写明上限同时作用于输入与规范形式；2.4 加入 0057 终稿同步项 |
| 规范形式层数的 10 / 11 边界没测到，`tooDeep` 中 `*Not` 超限分支未覆盖 | 成立 | 通过用例改为 `mixed(5, NOT 比较)`（规范形式恰为 10 层，并在 `MaxDepth: 9` 下断言超限）；新增 `mixed(5, NOT (NOT 比较))` 拒绝用例，断言 `Pos` 为外层 `NOT` 的偏移（该分支返回 `NOT (NOT …)` 的外层节点）；`mixed(6, 比较)` 断言 `Pos` 为最内层 `OR` 的左操作数；`FuzzParse` 种子加入这三个输入与 `longCanon`；`dsl` 覆盖率 100% |
| `Schema.limits()` 只检查 `Limits` 与类型，文档与实际不符 | 成立 | 按上表「Schema 定义检查」补齐，并额外检查 `OpHas` 缺 `AllowAny`、`Ops` 含未定义运算符、`Prefix` 的适用范围、`Enum` 取值可写成裸值；新增 `TestSchemaDefinition`，每项一个子测试，另有同名不同 `DynamicKey` 的合法用例 |
| 多场景测试未用 `t.Run` 子测试（TEST-09） | 成立 | 列出的测试全部改为用例切片加 `name` 与 `t.Run`、`t.Parallel()`，`map` 用例改为切片；同类写法的 `TestParseEmpty`、`TestErrorTextHasNoValue` 与 `identity`、`tag` 的 `TestErrorTextHasNoInput` 一并改写。用例名沿用 `protocol/tsl` 的中文写法 |

### 2.3 验证结果

在 `protocol/` 目录下执行：

| 命令 | 结果 |
|---|---|
| `go build ./...`、`go vet ./...` | 通过 |
| `go test -race -shuffle=on -count=1 -cover ./...` | 全部通过；覆盖率 `dsl` 100%、`identity` 100%、`tag` 100%、`topic` 100%（`tsl` 98.6%、`tsl/tsltest` 94.6% 不变） |
| `../.cache/tools/bin/golangci-lint run ./...` | 0 issues |
| `go test -run='^$' -fuzz=<目标> -fuzztime=65s -parallel=3 ./<包>`，5 个目标并行 | 全部 PASS：`FuzzParse` 674 万次、`FuzzVersionKey` 707 万次、`FuzzParseClientID` 947 万次、`FuzzValidateKey` 636 万次、`FuzzValidateUserClass`（回归）823 万次；没有失败输入 |
| 评审修复后重跑 `go test -run='^$' -fuzz='^FuzzParse$' -fuzztime=65s -parallel=4 ./dsl`（只有 `dsl` 的被测代码改动） | PASS：595 万次，没有失败输入 |

移到 0057 终稿（`d07fdc0`）之上并同步设计文字后，在 `protocol/` 目录下重跑：

| 命令 | 结果 |
|---|---|
| `go build ./...`、`go vet ./...` | 通过 |
| `go test -race -shuffle=on -count=1 -cover ./...` | 全部通过；覆盖率 `dsl`、`identity`、`tag`、`topic` 均 100% |
| `../.cache/tools/bin/golangci-lint run ./...` | 0 issues |
| 5 个 fuzz 目标并行，各 `-fuzztime=65s -parallel=3` | 全部 PASS：`FuzzParse` 467 万次、`FuzzVersionKey` 596 万次、`FuzzParseClientID` 805 万次、`FuzzValidateKey` 519 万次、`FuzzValidateUserClass` 685 万次；没有失败输入 |

`protocol` 模块没有集成测试，因此未执行 `make test-integration`。移到 main（`199e539`）之上后，在仓库根目录执行 `make ci`，退出码 0（其他 worktree 同时运行 golangci-lint 时会争用系统临时目录下的锁，执行时把 `TMPDIR` 设为本 worktree 的 `tmp/`）：

| 检查 | 结果 |
|---|---|
| `lint`（golangci-lint 逐模块、buf lint、error reason 一致性、模块架构、actionlint、`tidy -diff`） | 全部通过，各模块 0 issues |
| `docs-lint` | markdownlint 0 issues；289 个 Mermaid 图（153 个文件）校验通过；改动记录与 ADR 命名检查通过 |
| `test`（`-race -shuffle=on`，逐模块） | 全部通过，没有失败的包 |
| `test-scripts` | `check-change-record.sh` 自测 17 项通过 |
| `cover-check` | `protocol/` 98.89%、`pkg/` 96.42%，各 biz 包达标 |
| `cover-diff`（基线 `main`） | 变更行覆盖率 99.34%（606/610）；未覆盖的 4 行是 `ast.go` 中 4 个空的 `expr()` 标记方法 |
| `secrets`（gitleaks） | no leaks found |

### 2.4 遗留问题与后续事项

- device T2：用 `Schema`（含 `Collection`、`Validate`）登记设备字段白名单，实现 `dslsql` 编译与 `group` 的三条规则（`too_many_groups`、`group_not_found`、`group_in_group_filter`）。
- P4 ota：`firmware_version` 去掉 `Unavailable`，按 `VersionKey` 写入 `fw_version_key`（D-N-6）。
