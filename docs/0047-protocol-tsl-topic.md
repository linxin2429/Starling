# 0047 protocol：物模型库 protocol/tsl 与 Topic 类校验 protocol/topic（product P-C1）

| 项目 | 内容 |
|---|---|
| 编号 | 0047 |
| 日期 | 2026-12-06 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [product 设计](design/product.md) §5.3～§5.6、§10、§17、§19（P-C1）；[0046](0046-product-design-and-contracts.md)；[设备协议](protocol/device-protocol-v1.md) §2.1、§3.3、§4.10、§5.1；TD-12、TD-16、TD-17、TD-50；TEST-32～TEST-35 |

## 一、计划

### 1.1 背景与目标

product 设计（0046）把物模型规则、规范 JSON、发布台账、兼容性与行长预算判定，以及 Topic 类校验都放在 `protocol` 模块，供 product 与 P2 的 processor、command、data、SDK、模拟器共用。`protocol` 目前只有 `doc.go`。本任务是 product 实现拆分的 P-C1，交付设计第 5.6 节代码块中的全部 API（运行时校验器除外，P2 交付），T2、T3、T4 依赖它。

目标：

- `protocol/tsl`：模型、严格解析 `Parse` 与宽容解析 `ParseCanonical`、规范输出 `Marshal` 与 golden 测试、`Digest`、格式演进规则写入包注释、结构校验（作用域、保留字段名、列名长度与查重、取值的最坏编码长度、数量上限）、列名与列类型、带 `format` 的发布台账与 `Plan`（兼容性、收紧项、预算与累积上限）。
- `protocol/tsl/tsltest`：最坏台账（最多列、最长列名、最多 `prop_ext` 属性）的构造函数，供 product T3 测量事件大小。
- `protocol/topic`：`ValidateUserClass`、`UserTopicTemplate` 与常量。
- 解析类代码的 fuzz（TEST-32、TEST-33），每个目标运行 ≥ 60s。
- `protocol/go.mod` 保持零第三方依赖，只用标准库。

### 1.2 范围

- 做：上述 API、单测、golden 测试、fuzz；`protocol/doc.go` 的包说明补充子包。
- 不做：运行时校验器（P-N-3，P2）；`topic.MatchFilter`（P-N-4，P2）；product 服务中的 proto ↔ `tsl.Model` 转换、`StorageSchema` 转换与预算对照测试（T2、T3）；`pkg/tdx` 的 `FromTSL` 删除（P-C2）。

### 1.3 方案要点

```mermaid
flowchart LR
  DOC["TSL JSON 文档"] -->|"Parse（严格）/ ParseCanonical（宽容）"| M["tsl.Model"]
  M -->|"Marshal（规范字节）"| DOC
  M -->|"Validate"| V["结构问题"]
  L["tsl.Ledger（format、版本、要素、累积列、prop_ext）"] -->|"Plan(model, opts)"| P["tsl.Plan：Next、Issues、Added、Widened、RowBytes、ColumnCount"]
  M --> P
```

- **解析**：先检查大小（512 KiB）与 UTF-8，再用 `encoding/json` 的 Token 流构建有序语法树，构建时检查嵌套深度（32 层）与重复键；之后按 schema 映射到 `Model`（键名大小写敏感），`Parse` 拒绝未知字段，`ParseCanonical` 忽略未知字段；未知的 schema、数据类型、`accessMode` / `level` / `callType` 两者都报错且满足 `errors.Is(err, ErrUnsupported)`。解析时规范化空值（空数组、空的可选 specs 记为 nil），使「解析 → 输出 → 再解析」得到相同的模型。
- **规范输出**：手写编码器，固定字段顺序、保留要素定义顺序、省略空值；`long` 的约束超出 ±(2^53−1) 时输出十进制字符串；字符串只转义 `"`、`\` 与控制字符。`Marshal` 先执行结构校验并检查输出不超过 512 KiB，保证输出总能被 `Parse` 接受。golden 测试冻结输出。
- **结构校验**：第 5.3 节与 D7 的全部规则，问题以 `Issue{Severity, Rule, Path, Message}` 返回，路径形如 `modules.pump.properties.speed.data_type`。列名长度与查重对「按列展开时会产生的列名」检查，与扩展阈值无关。
- **台账**：要素以作用域内的标识路径（`pump`、`pump:speed`、`loc.lng`、`reboot.inputs.delay`）为键（小写），记录种类、类型签名、存储位置、按列存储的 text 列宽上限、首次 / 最近版本、是否废弃；另有累积列（含来源要素）与 `prop_ext` 清单。JSON 带 `format`，高于 `LedgerFormat` 时 `UnmarshalLedger` 返回 `ErrUnsupported`。
- **规划**：`Plan` 先做结构校验，再逐要素与台账比较（`kind_changed`、`identifier_case_changed`、`type_changed`、`storage_relocated`、`column_name_conflict`），相对 `opts.Previous` 判定收紧项，按台账记录的存储位置计算下一份台账、新增与加宽的列，最后检查行长、列数、累积 `prop_ext` 属性数与台账大小。
- **topic**：`{path}` 1～5 级、每级 `[A-Za-z0-9_-]{1,64}`，`+` 与末级 `#` 只用于订阅类，path ≤ 150 字节；实例化长度与层级上限由常量表达式在编译期保证。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无（新增共享库，尚无调用方） |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无（`StorageSchema` 的列类型、编码取值与本库常量一一对应） |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

- 规范输出一旦被 product 存储即成为冻结契约：golden 测试守护，之后只能按第 5.5 节的演进规则变化。
- 台账 JSON 是持久化格式：带 `format`，读取方忽略未知字段。
- 回滚：本任务只新增代码，没有调用方，回滚即删除。

### 1.6 验证方式

- `protocol` 模块 `go test -race -shuffle=on ./...`，覆盖率 ≥ 80%。
- 每个 fuzz 目标 `go test -run='^$' -fuzz=... -fuzztime=60s`，结果记入本记录。
- `golangci-lint` 对 `protocol` 模块零告警；`make lint-arch`、`lint-tidy` 通过；`protocol/go.mod` 无 require。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `protocol/tsl/doc.go` | 包说明：解析与规范输出、`starling.tsl/v1` 的格式演进规则与两步上线、结构规则、台账与规划 |
| 新增 | `protocol/tsl/model.go` | 格式与数量上限常量、`ErrUnsupported`、`Model` 及要素与 specs 类型、`Type` / `AccessMode` / `Level` / `CallType`（取值与 proto 枚举一致） |
| 新增 | `protocol/tsl/issue.go` | `Severity`、`Issue`、`ValidationError`（含 `RuleUnsupported` 时满足 `errors.Is(err, ErrUnsupported)`）、全部规则常量、问题数上限 `MaxIssues`、问题中不受信文本的截断 |
| 新增 | `protocol/tsl/jsontree.go` | 有序 JSON 语法树：大小、UTF-8、嵌套深度、重复键、单值检查；路径以分段栈记录、只在出错时拼接 |
| 新增 | `protocol/tsl/parse.go` | `Parse`（严格）、`ParseCanonical`（宽容）：键名大小写敏感，先检查 schema，空值规范化，解析后执行 `Validate` |
| 新增 | `protocol/tsl/marshal.go` | `Model.Marshal` 规范输出（先校验，输出 ≤ 512 KiB）、`Digest` |
| 新增 | `protocol/tsl/validate.go` | `Validate`：标识符与作用域、完整标识符长度、保留字段名、显示信息长度（与 proto 一致）、类型与 specs、嵌套、数量上限、数组属性与参数对象的最坏编码长度、列名长度与查重；问题最多 `MaxIssues` 项，标识符不合法的要素路径用下标 |
| 新增 | `protocol/tsl/size.go` | 取值最坏编码长度的计算 |
| 新增 | `protocol/tsl/column.go` | 存储常量、`ColumnName`（`ErrInvalidIdentifier`、`ErrColumnNameTooLong`）、`ColumnType`、`ColumnBytes`、`Column`、`ExtEncoding`、`ExtProperty` |
| 新增 | `protocol/tsl/walk.go` | 模型要素遍历：作用域内的标识路径、类型签名、问题路径 |
| 新增 | `protocol/tsl/ledger.go` | `Ledger`（`LedgerFormat`、`ErrInvalidLedger`、`UnmarshalLedger`、`MarshalJSON` / `UnmarshalJSON`、访问器、`EncodedBytes`），台账 JSON 确定性输出与读取时的一致性检查 |
| 新增 | `protocol/tsl/plan.go` | `PlanOptions`、`Plan`、`Ledger.Plan`：兼容性、存储位置与列计算、废弃、prop_ext 清单、预算与累积上限 |
| 新增 | `protocol/tsl/compat.go` | 收紧项判定 |
| 新增 | `protocol/tsl/tsltest/tsltest.go` | `WorstLedger`、`WorstColumns`、`WorstExtProperties` |
| 新增 | `protocol/topic/topic.go` | 常量、`Access`、规则常量、`Error`、`ValidateUserClass`、`UserTopicTemplate`；实例化长度与层级上限的编译期保证 |
| 新增 | `protocol/tsl/*_test.go`、`protocol/tsl/testdata/golden/*`、`protocol/tsl/tsltest/tsltest_test.go`、`protocol/topic/*_test.go` | 单测、golden 测试（3 份输入与规范输出）、恶意输入回归测试（`adversarial_test.go`）、基准测试、fuzz |
| 修改 | `protocol/doc.go` | 包说明列出子包 |
| 新增 | `docs/0047-protocol-tsl-topic.md` | 本记录 |

### 2.2 与计划的偏差

- **写入 `prop_ext` 的 struct 属性的取值大小在 `Plan` 中检查**（与设计 §5.3、D10「定义期保证」的检查位置不同，需设计负责人确认）：struct 是否写入 `prop_ext` 取决于扩展阈值（服务配置）与台账记录的存储位置，`Validate()` 没有这两个输入；在 `Validate` 中无条件检查会拒绝合法的按列存储 struct（如 3 个 `text(1024)` 字段，最坏 JSON 约 18 KiB，按列只占 3078 字节）。数组属性与参数对象与存储位置无关，仍在 `Validate` 中检查。规则名与 reason 不变。后果：只调用 `Parse` / `Validate` 的路径（草稿保存、T2 的品类模板校验、T3 的「种子模板通过 Parse + Validate」验收）发现不了这类定义（例如只有一个 `text(5000)` 字段的 struct 能通过 `Validate`，在试算或发布时才由 `Plan` 报告 `value_size_exceeded`）；T2 / T3 校验品类与种子模板时须另以空台账、默认阈值执行 `Ledger.Plan` 并要求 `Errors()` 为空。`docs/design/product.md` 不在 P-C1 的文件归属内（§19），本任务不修改，设计更新见 2.5。
- **列名长度与查重与阈值无关**：`Validate` 对「按列存储时会展开的列名」检查（含可能写入 `prop_ext` 的 text 与 struct），使草稿保存的结果不依赖服务配置；只会多拒绝列名超过 64 字节且恰好写入 `prop_ext` 的少数定义。
- **`Plan` 自行执行 `Validate`**：设计注释为「m 须已通过 Validate」，实现另外先校验、不通过时只返回结构问题且 `Next` 为 nil；已先调用 `Validate` 的调用方结果不变，与设计约定兼容。`Next` 不为 nil 不代表没有结构问题（`Plan` 发现的 `value_size_exceeded` 时 `Next` 仍不为 nil），能否发布以 `Errors()` 为空判断。`Plan` 对调用方错误（模型为 nil、阈值超出 1～10240、首次发布提供 `Previous` 或再次发布缺少 `Previous`）返回 error。
- **问题列表有界**：`Parse` 与 `Validate` 收集的问题最多 `MaxIssues`（200，与设计 §5.4「`CheckThingModelDraft` 最多返回 200 条」一致）项，超出时最后一项为路径为空的 `limit_exceeded`，说明列表已截断；标识符为空或不合法的要素在路径中以下标表示（如 `properties[0]`），路径的每段不超过 64 字节；问题中引用的不受信文本（键名、不合法的标识符、取值字面量）截断到 64 字节。语法树构建只在出错时拼接路径。由此恶意文档（超长的不合法标识符加大量子要素、超长键名加大数组）的问题大小与解析开销都与输入规模线性相关且有界。
- **常量命名**：设计代码块中的枚举名为示意，实现加前缀以免冲突与歧义：`TypeInt`…`TypeArray`、`ColumnBool`…`ColumnVarchar`（二者都有 Int / Float 等）、`LevelInfo` / `LevelAlert` / `LevelError`、`CallSync` / `CallAsync`、`topic.AccessPub` / `AccessSub` / `AccessAll`；`ReadOnly`、`ReadWrite`、`ExtText`、`ExtJSON`、`SeverityError`、`SeverityWarning` 与设计相同。取值与 proto 枚举一致。
- **新增的导出项**：`ErrInvalidLedger`（台账损坏，product 映射为 `INTERNAL`）、`ErrInvalidIdentifier` 与 `ErrColumnNameTooLong`（`ColumnName` 的哨兵）、`MaxIssues`、`Ledger` 的 `MarshalJSON`（值接收者，`Ledger` 值与指针、作为结构体字段时序列化结果相同）/ `UnmarshalJSON`、`tsltest.WorstColumns` / `WorstExtProperties`、`topic.Rule*` 与 `topic.Error`。
- **测试断言不用 testify / go-cmp（TEST-13）**：`protocol/go.mod` 须保持零第三方依赖，测试只用标准库；结构体比较用 `reflect.DeepEqual`，失败时以 JSON 输出双方内容（`dump`）代替 `cmp.Diff`。
- **表驱动用例名（TEST-09）**：全部表驱动测试以 `t.Run(tt.name, …)` 子测试执行；列名、列类型、序列化、规划参数、最坏长度与恶意输入等用例用英文名，其余用例沿用仓库多数测试的中文描述（`-run` 以下划线代替空格仍可过滤）。
- **解析规则的细化**（设计未写明，按「严格、确定、可往返」取舍）：键名大小写敏感（`encoding/json` 默认不敏感）；文档须是合法 UTF-8；`null` 与 JSON 类型不符一律拒绝；整数约束接受数值或十进制字符串（`long` 超出 ±(2^53−1) 的写法，`int` 同样接受），浮点约束只接受数值；`long` 的 `step` 与 `min` / `max` 一样在超出 ±(2^53−1) 时输出字符串；字符串只转义引号、反斜杠与控制字符；空数组与空的可选 specs 解析为 nil，使「解析 → 输出 → 解析」得到相同的模型。
- **显示信息的长度**：`name` 1～64 字符、`description` ≤ 256、`unit` 与布尔 / 枚举标签 ≤ 32（规则 `required` / `too_long`），与 `thing_model.proto` 的 protovalidate 规则一致，保证导入的 TSL 文档都能转换为 proto。
- **结构规则名**：设计只点名了 `reserved_field_name`、`value_size_exceeded`、`limit_exceeded`、`column_name_too_long`、`column_name_conflict`，其余结构问题的规则名由本任务确定（`invalid_document`、`duplicate_key`、`unknown_field`、`unsupported`、`required`、`too_long`、`invalid_identifier`、`identifier_too_long`、`duplicate_identifier`、`specs_mismatch`、`invalid_specs`、`nesting_not_allowed`），product 都映射为 `PRODUCT_TSL_INVALID`。文档大小与嵌套深度按设计表格归入 `limit_exceeded`。
- **`element_removed` 的粒度**：删除的每个要素（模块、属性、事件、服务、参数、struct 字段）各计一项，删除模块时模块本身与其中的要素都列出；已废弃的要素不再重复警告。
- **golden 文件**：规范输出加一个换行保存（符合 `.editorconfig` 的 `insert_final_newline`），测试比较时去掉该换行；`go test -run TestMarshalGolden -update` 重写。
- **`tsltest.WorstLedger`**：先发布 127 个空版本，使列与 prop_ext 属性的首次版本号 ≥ 128，在 protobuf 中与版本上限 500 同为 2 字节 varint；列都是 64 字节列名的 `VARCHAR(8)`（多出宽度字段），列与属性全部废弃（多出废弃标记），得到编码最大的累积 schema。

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| `cd protocol && go test -count=1 -race -shuffle=on -cover ./...` | 通过；覆盖率 `tsl` 98.6%、`tsl/tsltest` 94.6%、`topic` 100% |
| `golangci-lint fmt --diff ./...`、`golangci-lint run ./...`（protocol 模块） | 无格式差异；0 issues |
| `make lint-arch` | 通过 |
| `GOWORK=off go mod tidy -diff`（protocol） | 无差异；`go.mod` 无 require |
| `markdownlint-cli2`（本记录） | 0 issues |
| fuzz `FuzzParse` 60s | 通过；1301 万次执行 |
| fuzz `FuzzPlan` 60s | 通过；776 万次执行 |
| fuzz `FuzzColumnName` 60s | 通过；1914 万次执行 |
| fuzz `FuzzColumnsDistinct` 60s | 通过；1545 万次执行 |
| fuzz `FuzzUnmarshalLedger` 60s | 通过；1952 万次执行 |
| fuzz `FuzzValidateUserClass` 60s | 通过；4516 万次执行（`protocol/topic` 未再改动） |
| 恶意输入回归（`TestParseAdversarialIssues`、`TestParseTreeCostIndependentOfKeyLength`） | 100 KiB 的不合法属性或模块标识符加 3 万个 struct 字段或 1000 个属性、200 个重复的 2 KB 不合法字段标识符：`Parse` 与 `ParseCanonical` 的问题数 ≤ 200 且单个问题 ≤ 1 KiB；250 KiB 键名加 13 万元素数组（518 KB 文档）：`Parse` 总分配约 19 MB（断言 ≤ 64 MiB） |
| `go test -bench=BenchmarkParsePlan1000 -benchmem`（1000 个属性的 `ParseCanonical` + 首次 `Plan`） | 约 5.7 ms/op、7.5 MB/op（AMD Ryzen 7 9800X3D） |
| `tsltest.WorstLedger` | 4092 列、1000 个 prop_ext 属性、行长 40928 字节、台账序列化 1900659 字节（< 2 MiB） |
| `make ci` | 通过：全部模块 golangci-lint 0 issues、buf lint、lint-arch、lint-tidy；markdownlint 177 个文件 0 issues、Mermaid 256 个图通过、改动记录命名检查通过；`-race` 单测全部 ok（`protocol/tsl` 98.6%、`tsl/tsltest` 94.6%、`topic` 100%）；覆盖率门禁 `protocol/` 98.49%；变更行覆盖率 98.28%（1659/1688，基线 main）；gitleaks 无泄漏 |
| `make test-integration` | 未执行：本任务只改 `protocol` 模块，没有 data 层与集成测试 |

### 2.4 评审情况

- 评审确认问题 3 项（P-C1-SEC-1 问题列表与路径随输入无界增长、P-C1-SEC-2 语法树路径拼接的分配放大、P-C1-STD-1 表驱动用例未用子测试）与次要问题 5 项（P-C1-COR-1 / STD-3 设计文档越界修改与检查位置、COR-2 `Ledger.MarshalJSON` 指针接收者、COR-3 `Plan.Next` 注释、STD-2 比较失败输出），驳回 0 项。
- 处理结论：SEC-1、SEC-2、COR-2、COR-3、STD-2 已修复并补回归测试；STD-1 的子测试部分已修复，其他表的中文用例名不改（见 2.2）；COR-1 / STD-3 撤回对 `docs/design/product.md` 的修改，检查位置的偏差与设计待更新项记入 2.2 与 2.5，待设计负责人确认。

### 2.5 遗留问题与后续事项

- 最坏台账序列化约 1.86 MiB，接近 `MaxLedgerBytes`（2 MiB）：累积列、prop_ext 属性都用满且名称都取最长时，台账大小先于其他上限触顶的可能性存在，届时返回 `ledger_size_exceeded`（设计预期的行为）。
- 运行时校验器（P-N-3）与 `topic.MatchFilter`（P-N-4）按设计在 P2 交付。
- 设计文档待更新（需设计负责人确认，不在 P-C1 文件归属内）：§5.3 写明写入 `prop_ext` 的 struct 属性的 `value_size_exceeded` 由 `Ledger.Plan` 检查（草稿试算与发布时报告，草稿保存不报告）；§5.6 `Plan` 的注释写明它先执行 `Validate`、不通过时 `Next` 为 nil；§5.6 补充 `MaxIssues`。
- product T2 / T3：品类模板与种子模板除 `Parse` + `Validate` 外，还须以空台账、默认阈值执行 `Ledger.Plan` 且 `Errors()` 为空；草稿保存发现不了写入 `prop_ext` 的超大 struct，`CheckThingModelDraft` 与发布会报告。
- product T2 的 proto ↔ `tsl.Model` 转换器需注意：proto 中空的可选 specs（如没有任何约束的 `IntegerSpecs`）转换为 nil，才能与 `ParseCanonical` 的结果一致（往返单测会发现）。
