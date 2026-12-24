// Package tsl 是物模型（TSL）库：模型结构、规范 TSL JSON、结构规则、列名与存储映射、发布台账与发布规划、取值校验，
// 供 product、processor、command、data、设备 SDK 与模拟器共用（product 设计第 5.3～5.6 节）。
//
// # 解析与规范输出
//
// Parse 严格解析不受信的输入（导入、种子模板），拒绝未知字段；ParseCanonical 宽容解析 product 产出的规范文档，
// 忽略未知的对象字段。两者对文档大小（MaxDocumentBytes）、嵌套深度（MaxDepth）、重复键与 UTF-8 的限制相同，
// 遇到不支持的 schema 版本、数据类型或枚举取值都报错（errors.Is(err, ErrUnsupported)），解析后都执行 Validate。
// Model.Marshal 输出规范字节：固定字段顺序、保留要素的定义顺序、省略空值、没有空白，long 的约束超出 ±(2^53−1)
// 时输出十进制字符串；规范输出是 Parse + Marshal 的不动点，Digest 是它的 SHA-256。
//
// # 格式演进（starling.tsl/v1）
//
// 同一 schema 版本内，已有字段的规范输出是冻结的契约（golden 测试守护）：
//
//   - 新增可选字段，且读取方忽略它时运行时校验、存储映射与调用语义都不变（如显示信息、标签、多语言名称）：
//     在 v1 内兼容新增，为空时省略，已有文档的输出不变。
//   - 新增或改变影响校验、存储或调用语义的内容（新数据类型、新约束、新枚举取值、改变已有字段的含义、「必填」标记）：
//     使用新的 schema 版本 starling.tsl/v2，旧读取方以 ErrUnsupported 显式失败。
//   - 删除或改名字段：v1 内不允许。
//
// 新内容分两步上线：先让全部读取方（product 各副本、processor、command、data，以及随版本发布的 SDK、模拟器）
// 升级到能读取它的版本；再打开 product 中该内容的功能开关（关闭时设置该内容返回 PRODUCT_TSL_INVALID，
// rule=feature_disabled），product 才接受并输出它。
//
// # 结构规则
//
// Validate 校验标识符（字母开头，只含字母、数字与单个下划线，不以下划线结尾，≤ 64 字节）与作用域（顶层作用域为
// 模块标识符与默认模块的属性、事件、服务标识符合计；每个模块内、每个 struct、每个参数列表各为一个作用域；
// 作用域内不区分大小写唯一）、带模块前缀的完整标识符 ≤ 64 字节、struct 字段的保留名 value / time、类型与 specs、
// 嵌套规则、数量上限、取值的最坏编码长度（数组属性、事件参数对象、服务输入与输出参数对象），以及展开后的列名
// （≤ 64 字节且互不相同）。
//
// # 发布台账与规划
//
// Ledger 是全部已发布版本的累积要素与存储列，只增不减；它的 JSON 带 format（LedgerFormat），读取方忽略未知字段，
// 读到更高的 format 时返回 ErrUnsupported。Ledger.Plan 按台账判定兼容性（种类、大小写、类型签名、存储位置、
// 列名冲突），相对最新已发布版本判定收紧项，计算下一份台账、新增与加宽的列，并检查行长、列数、累积 prop_ext
// 属性数与台账大小（口径与 pkg/tdx.CheckBudget 一致）。属性的存储位置在首次发布时确定：max_length 不超过扩展阈值
// 的 text 与标量为列，array、超阈值的 text、含超阈值 text 字段的 struct 写入 prop_ext；按列存储的 text 记录
// 首次发布时的阈值作为列宽上限。
//
// # 取值校验
//
// Compile 由物模型建立 Validator，逐个数据点校验属性、事件参数与服务参数，失败返回带设备错误码 6101～6108 的
// *ValueError。通过校验的取值已规范化，编码长度不超过定义期检查过的最坏长度，写入方不必再判断大小。包装形式
// {"value","time"}、时间戳（6109）、物模型未发布（6100）与宽松模式由调用方处理。
package tsl
