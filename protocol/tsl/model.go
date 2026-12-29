package tsl

import "errors"

// 格式与上限（product 设计第 5.3 节）。
const (
	// SchemaV1 是规范 TSL JSON 的 schema 版本。
	SchemaV1 = "starling.tsl/v1"
	// MaxDocumentBytes 是 TSL JSON 文档的大小上限。
	MaxDocumentBytes = 512 << 10
	// MaxDepth 是 TSL JSON 文档的嵌套深度上限（对象与数组各计一层）。
	MaxDepth = 32
	// MaxProperties 是全产品属性总数上限（含全部模块）。
	MaxProperties = 1000
	// MaxEvents 是全产品事件总数上限（含全部模块）。
	MaxEvents = 200
	// MaxServices 是全产品服务总数上限（含全部模块）。
	MaxServices = 200
	// MaxModules 是自定义模块数上限。
	MaxModules = 20
	// MaxParams 是每个事件或服务的参数数上限（输入、输出分别计）。
	MaxParams = 50
	// MaxStructFields 是 struct 字段数上限。
	MaxStructFields = 50
	// MaxEnumItems 是枚举项数上限。
	MaxEnumItems = 100
	// MaxArraySize 是数组元素数上限。
	MaxArraySize = 512
	// MaxTextLength 是 text 最大长度（UTF-8 字节）的上限。
	MaxTextLength = 10240
	// MaxIdentifierLen 是标识符的长度上限，也是带模块前缀的完整标识符的长度上限（字节）。
	MaxIdentifierLen = 64
	// MaxExtValueBytes 是 prop_ext 中 struct / array 单个取值的最坏编码长度上限。
	MaxExtValueBytes = 16 << 10
	// MaxEventParamsBytes 是事件输出参数对象的最坏编码长度上限（event.params）。
	MaxEventParamsBytes = 16000
	// MaxServiceParamsBytes 是服务输入、输出参数对象（分别计）的最坏编码长度上限（cmd_log）。
	MaxServiceParamsBytes = 16000
)

// 显示信息的长度上限（字符数），与 thing_model.proto 的校验规则一致，使通过校验的文档都能转换为 proto。
const (
	maxNameRunes        = 64
	maxDescriptionRunes = 256
	maxLabelRunes       = 32
)

// ErrUnsupported 表示文档或台账使用了本版本不支持的 schema 版本、数据类型、枚举取值或台账格式。
var ErrUnsupported = errors.New("tsl: 不支持的 schema 版本、数据类型或枚举取值")

// Model 是一个产品的物模型：默认模块的属性、事件、服务，以及自定义模块。
type Model struct {
	Properties []Property
	Events     []Event
	Services   []Service
	Modules    []Module
}

// Module 是自定义模块；模块内的要素在设备协议中写作 {module}:{identifier}。
type Module struct {
	Identifier, Name, Description string
	Properties                    []Property
	Events                        []Event
	Services                      []Service
}

// Property 是物模型属性。
type Property struct {
	Identifier, Name, Description string
	AccessMode                    AccessMode
	DataType                      DataType
}

// Event 是物模型事件。
type Event struct {
	Identifier, Name, Description string
	Level                         Level
	Outputs                       []Field
}

// Service 是物模型服务。
type Service struct {
	Identifier, Name, Description string
	CallType                      CallType
	Inputs, Outputs               []Field
}

// Field 是 struct 的字段、事件或服务的参数。
type Field struct {
	Identifier, Name string
	DataType         DataType
}

// DataType 是数据类型与取值约束；只有与 Type 对应的 specs 可以非空（int、long 用 Int，float、double 用 Float，
// date 没有 specs），enum、text、struct、array 的 specs 必填。
type DataType struct {
	Type   Type
	Int    *IntSpecs
	Float  *FloatSpecs
	Bool   *BoolSpecs
	Enum   *EnumSpecs
	Text   *TextSpecs
	Struct *StructSpecs
	Array  *ArraySpecs
}

// IntSpecs 是 int、long 的取值约束；未设置的项表示不限。
type IntSpecs struct {
	Min, Max, Step *int64
	Unit           string
}

// FloatSpecs 是 float、double 的取值约束；Step 只用于展示，不参与取值校验。
type FloatSpecs struct {
	Min, Max, Step *float64
	Unit           string
}

// BoolSpecs 是 bool 的显示标签。
type BoolSpecs struct {
	FalseLabel, TrueLabel string
}

// EnumSpecs 是 enum 的取值集合。
type EnumSpecs struct {
	Items []EnumItem
}

// EnumItem 是一个枚举项。
type EnumItem struct {
	Value int32
	Label string
}

// TextSpecs 是 text 的约束。
type TextSpecs struct {
	// MaxLength 是最大长度（UTF-8 字节），1～MaxTextLength。
	MaxLength int
}

// StructSpecs 是 struct 的字段列表，字段只能是标量类型。
type StructSpecs struct {
	Fields []Field
}

// ArraySpecs 是 array 的约束；元素不得为 array，为 struct 时字段只能是标量类型。
type ArraySpecs struct {
	MaxSize int
	Item    DataType
}

// Type 是数据类型；取值与 thing_model.proto 的 DataType.Type 一致。
type Type int

// 数据类型。
const (
	TypeInt Type = iota + 1
	TypeLong
	TypeFloat
	TypeDouble
	TypeBool
	TypeEnum
	TypeText
	TypeDate
	TypeStruct
	TypeArray
)

var typeNames = map[Type]string{
	TypeInt: "int", TypeLong: "long", TypeFloat: "float", TypeDouble: "double", TypeBool: "bool",
	TypeEnum: "enum", TypeText: "text", TypeDate: "date", TypeStruct: "struct", TypeArray: "array",
}

// String 返回 TSL JSON 中的类型名，未知类型返回空串。
func (t Type) String() string { return typeNames[t] }

// Numeric 报告该类型是否进入规则数值镜像。日期和枚举也用整数存储，但不参与数值计算。
func (t Type) Numeric() bool {
	return t == TypeInt || t == TypeLong || t == TypeFloat || t == TypeDouble
}

// scalar 表示标量类型（可作为 struct 字段）。
func (t Type) scalar() bool { return t >= TypeInt && t <= TypeDate }

// AccessMode 是属性的读写模式；取值与 thing_model.proto 一致。
type AccessMode int

// 读写模式。
const (
	ReadOnly AccessMode = iota + 1
	ReadWrite
)

var accessModeNames = map[AccessMode]string{ReadOnly: "r", ReadWrite: "rw"}

// String 返回 TSL JSON 中的取值（r、rw），未知取值返回空串。
func (a AccessMode) String() string { return accessModeNames[a] }

// Level 是事件级别；取值与 thing_model.proto 一致。
type Level int

// 事件级别。
const (
	LevelInfo Level = iota + 1
	LevelAlert
	LevelError
)

var levelNames = map[Level]string{LevelInfo: "info", LevelAlert: "alert", LevelError: "error"}

// String 返回 TSL JSON 中的取值（info、alert、error），未知取值返回空串。
func (l Level) String() string { return levelNames[l] }

// CallType 是服务的调用方式；取值与 thing_model.proto 一致。
type CallType int

// 调用方式。
const (
	CallSync CallType = iota + 1
	CallAsync
)

var callTypeNames = map[CallType]string{CallSync: "sync", CallAsync: "async"}

// String 返回 TSL JSON 中的取值（sync、async），未知取值返回空串。
func (c CallType) String() string { return callTypeNames[c] }

// lookupName 按名称反查枚举取值。
func lookupName[K comparable](names map[K]string, s string) (K, bool) {
	for k, v := range names {
		if v == s {
			return k, true
		}
	}
	var zero K
	return zero, false
}
