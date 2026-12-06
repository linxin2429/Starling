-- product：P1 内置品类的标准模板（平台级表的种子数据，PG-56；设计文档第 8.2 节清单中「有（T3）」的品类）。
-- thing_model 为 protocol/tsl 规范输出（Marshal）的字节，thing_model_sha256 为其 SHA-256；每个模板只含该品类的通用要素
-- （属性不超过 20 个）。单测 20261206030100_seed_category_templates_test.go 对每个模板执行 tsl.Parse + Validate、
-- 以空台账与默认扩展阈值执行 Ledger.Plan（要求没有任何问题），并断言 Marshal 结果与种子字节相同、摘要一致。
-- 模板之后可由平台运维经 UpdateCategory 修改，只在创建产品时复制，与已创建的产品无关。
-- +goose Up
-- +goose StatementBegin
UPDATE product_category
SET thing_model        = '{"schema":"starling.tsl/v1","properties":[{"identifier":"temperature","name":"温度","accessMode":"r","dataType":{"type":"double","specs":{"min":-40,"max":125,"step":0.1,"unit":"℃"}}},{"identifier":"humidity","name":"相对湿度","accessMode":"r","dataType":{"type":"double","specs":{"min":0,"max":100,"step":0.1,"unit":"%RH"}}},{"identifier":"batteryLevel","name":"电池电量","accessMode":"r","dataType":{"type":"int","specs":{"min":0,"max":100,"unit":"%"}}},{"identifier":"reportInterval","name":"上报间隔","accessMode":"rw","dataType":{"type":"int","specs":{"min":10,"max":86400,"unit":"s"}}}],"events":[{"identifier":"lowBattery","name":"电量过低","level":"alert","outputs":[{"identifier":"batteryLevel","name":"电池电量","dataType":{"type":"int","specs":{"min":0,"max":100,"unit":"%"}}}]}]}',
    thing_model_sha256 = 'a4228e412852dfe743b1889e9030f1478c03fa44ebaa7b4fa70d08e533a410a4',
    revision           = revision + 1,
    updated_at         = now(),
    updated_by         = 'system:product'
WHERE id = '00000000-0000-7000-8100-000000000002' AND code = 'temp_humidity_sensor';
-- +goose StatementEnd

-- +goose StatementBegin
UPDATE product_category
SET thing_model        = '{"schema":"starling.tsl/v1","properties":[{"identifier":"voltage","name":"电压","accessMode":"r","dataType":{"type":"double","specs":{"min":0,"max":1000,"step":0.1,"unit":"V"}}},{"identifier":"current","name":"电流","accessMode":"r","dataType":{"type":"double","specs":{"min":0,"max":1000,"step":0.01,"unit":"A"}}},{"identifier":"activePower","name":"有功功率","accessMode":"r","dataType":{"type":"double","specs":{"step":0.001,"unit":"kW"}}},{"identifier":"powerFactor","name":"功率因数","accessMode":"r","dataType":{"type":"double","specs":{"min":-1,"max":1,"step":0.001}}},{"identifier":"frequency","name":"频率","accessMode":"r","dataType":{"type":"double","specs":{"min":45,"max":65,"step":0.01,"unit":"Hz"}}},{"identifier":"totalEnergy","name":"累计电量","accessMode":"r","dataType":{"type":"double","specs":{"min":0,"step":0.01,"unit":"kWh"}}},{"identifier":"relayState","name":"继电器","accessMode":"rw","dataType":{"type":"bool","specs":{"falseLabel":"断开","trueLabel":"闭合"}}}],"events":[{"identifier":"overload","name":"过载","level":"alert","outputs":[{"identifier":"activePower","name":"有功功率","dataType":{"type":"double","specs":{"unit":"kW"}}}]},{"identifier":"powerOutage","name":"停电","level":"error"}]}',
    thing_model_sha256 = '11bd9f4e8c8652207c8ea3aa484ca0e79eaa85facb7b5e6336539c1975af9ca5',
    revision           = revision + 1,
    updated_at         = now(),
    updated_by         = 'system:product'
WHERE id = '00000000-0000-7000-8100-000000000004' AND code = 'smart_meter';
-- +goose StatementEnd

-- +goose StatementBegin
UPDATE product_category
SET thing_model        = '{"schema":"starling.tsl/v1","properties":[{"identifier":"running","name":"运行状态","accessMode":"r","dataType":{"type":"bool","specs":{"falseLabel":"停止","trueLabel":"运行"}}},{"identifier":"workMode","name":"运行模式","accessMode":"rw","dataType":{"type":"enum","specs":{"items":[{"value":1,"label":"手动"},{"value":2,"label":"自动"}]}}},{"identifier":"speed","name":"转速","accessMode":"rw","dataType":{"type":"int","specs":{"min":0,"max":3000,"unit":"rpm"}}},{"identifier":"flowRate","name":"流量","accessMode":"r","dataType":{"type":"double","specs":{"min":0,"step":0.01,"unit":"m³/h"}}},{"identifier":"outletPressure","name":"出口压力","accessMode":"r","dataType":{"type":"double","specs":{"min":0,"step":0.001,"unit":"MPa"}}},{"identifier":"motorTemperature","name":"电机温度","accessMode":"r","dataType":{"type":"double","specs":{"min":-40,"max":200,"step":0.1,"unit":"℃"}}},{"identifier":"runningHours","name":"累计运行时长","accessMode":"r","dataType":{"type":"long","specs":{"min":0,"unit":"h"}}}],"events":[{"identifier":"fault","name":"故障","level":"error","outputs":[{"identifier":"faultCode","name":"故障码","dataType":{"type":"int","specs":{"min":0}}}]}],"services":[{"identifier":"start","name":"启动","callType":"async"},{"identifier":"stop","name":"停止","callType":"async"}]}',
    thing_model_sha256 = 'a2ba7b337ef5c77dc1a30a188ca9fa66f08a82e81ca2e648c9d3e8e94133e476',
    revision           = revision + 1,
    updated_at         = now(),
    updated_by         = 'system:product'
WHERE id = '00000000-0000-7000-8100-000000000006' AND code = 'water_pump';
-- +goose StatementEnd

-- +goose StatementBegin
UPDATE product_category
SET thing_model        = '{"schema":"starling.tsl/v1","properties":[{"identifier":"powerSwitch","name":"开关","accessMode":"rw","dataType":{"type":"bool","specs":{"falseLabel":"关","trueLabel":"开"}}},{"identifier":"power","name":"功率","accessMode":"r","dataType":{"type":"double","specs":{"min":0,"max":5000,"step":0.1,"unit":"W"}}},{"identifier":"totalEnergy","name":"累计电量","accessMode":"r","dataType":{"type":"double","specs":{"min":0,"step":0.01,"unit":"kWh"}}},{"identifier":"childLock","name":"童锁","accessMode":"rw","dataType":{"type":"bool","specs":{"falseLabel":"关","trueLabel":"开"}}},{"identifier":"countdown","name":"倒计时关闭","accessMode":"rw","dataType":{"type":"int","specs":{"min":0,"max":86400,"unit":"s"}}}],"events":[{"identifier":"overloadProtection","name":"过载保护","level":"alert","outputs":[{"identifier":"power","name":"功率","dataType":{"type":"double","specs":{"unit":"W"}}}]}]}',
    thing_model_sha256 = '30f9edc6fe46669b0bb1211d5e8f2bf73b45005b4d3a764c2bd543a4ebad538b',
    revision           = revision + 1,
    updated_at         = now(),
    updated_by         = 'system:product'
WHERE id = '00000000-0000-7000-8100-000000000008' AND code = 'smart_plug';
-- +goose StatementEnd

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
UPDATE product_category
SET thing_model = NULL, thing_model_sha256 = NULL, revision = revision + 1, updated_at = now(),
    updated_by = 'system:product'
WHERE id IN (
    '00000000-0000-7000-8100-000000000002', '00000000-0000-7000-8100-000000000004',
    '00000000-0000-7000-8100-000000000006', '00000000-0000-7000-8100-000000000008'
);
